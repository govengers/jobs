package jobs

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/govengers/jobs/internal/recovery"
)

// runnerDependencies is what a queue runner takes from its worker.
type runnerDependencies struct {
	store        Store
	observer     guardedObserver
	propagators  []Propagator
	workerName   string
	drainTimeout time.Duration
	handlerFor   func(kind string) registeredHandler
	// timedWakes arms a timer for the earliest scheduled job after every claim that left
	// slots free; set for a worker with a WakeFeed (J63).
	timedWakes bool
}

// queueRunner consumes one queue: it claims at most its free slots, runs every claimed job's
// handler in its own goroutine, extends the leases of the running jobs and drains on shutdown.
type queueRunner struct {
	runnerDependencies
	queue   string
	options QueueOptions
	group   *errgroup.Group // nil for RunDue, which runs attempts synchronously

	slots    chan struct{} // one element per running job; capacity is the concurrency
	released chan struct{} // signals a freed slot to the poll loop
	woken    chan struct{} // signals a notification of the WakeFeed, coalesced to one
	resynced chan struct{} // signals a (re)connect of the WakeFeed
	// overdue counts the claim cycles in a row that left a due job behind; only the poll loop
	// touches it. It backs the next try off, so a job another transaction keeps locked does not
	// make the queue spin.
	overdue int
	// deadline is the earliest run time of a scheduled job the queue read, kept until a claim
	// that started at or after it succeeded; only the poll loop touches it. A later read that
	// finds the job due already (it became due between the claim and the read) cannot push the
	// claim at its run time back.
	deadline time.Time
	attempts sync.WaitGroup

	mutex sync.Mutex
	// running holds the attempts by their lease, so a stale heartbeat result or the cleanup of
	// an older attempt of the same job never touches a newer one.
	running map[Lease]*runningJob
}

type runningJob struct {
	cancel context.CancelCauseFunc
	// confirmedAt is when the lease was last known to be held: the start of the claim, then the
	// start of every extension that returned it.
	confirmedAt time.Time
}

func newQueueRunner(dependencies runnerDependencies, queue string, options QueueOptions, group *errgroup.Group) *queueRunner {
	return &queueRunner{
		runnerDependencies: dependencies,
		queue:              queue,
		options:            options,
		group:              group,
		slots:              make(chan struct{}, options.Concurrency),
		released:           make(chan struct{}, 1),
		woken:              make(chan struct{}, 1),
		resynced:           make(chan struct{}, 1),
		running:            map[Lease]*runningJob{},
	}
}

// run polls until ctx is cancelled, then drains; the heartbeat runs until the last handler
// returned, so draining jobs keep their leases. The drain and the heartbeat's stop are
// deferred, so a panic while polling still ends them instead of leaving Run waiting.
func (r *queueRunner) run(ctx context.Context) (err error) {
	heartbeatContext, stopHeartbeat := context.WithCancel(context.WithoutCancel(ctx))
	heartbeatStopped := make(chan error, 1)
	r.group.Go(func() error {
		heartbeatError := recovering(func() error { return r.heartbeat(heartbeatContext) })()
		heartbeatStopped <- heartbeatError
		return heartbeatError
	})
	defer func() {
		r.drain()
		stopHeartbeat()
		err = errors.Join(err, <-heartbeatStopped)
	}()
	r.poll(ctx)
	return nil
}

// poll claims whenever something wakes the queue: the timer (the start, a full batch, the
// earliest scheduled job, the PollInterval), a freed slot or the WakeFeed. Every signal is a
// buffer of one, so any number of wakes between two claims costs one claim.
func (r *queueRunner) poll(ctx context.Context) {
	wait := time.NewTimer(0)
	defer wait.Stop()
	timerWake := WakeStart // what the timer stands for when it fires
	for {
		var wake Wake
		select {
		case <-ctx.Done():
			return
		case <-wait.C:
			wake = timerWake
		case <-r.released:
			wake = WakeSlot
		case <-r.woken:
			wake = WakeNotification
		case <-r.resynced:
			wake = WakeResync
		}
		if ctx.Err() != nil {
			return // select picks any ready case: a ready timer must not start a claim after the cancel (J10)
		}
		var delay time.Duration
		delay, timerWake = r.nextWait(ctx, r.claimAndStart(ctx, wake))
		wait.Reset(delay)
	}
}

// claimed is what one claim cycle found.
type claimed int

const (
	claimedNothingFree claimed = iota // every slot was busy, nothing was claimed
	claimedFailed                     // the claim failed
	claimedSome                       // fewer jobs than free slots: the queue has no more runnable now
	claimedFull                       // every free slot filled: more jobs may be waiting
)

// nextWait is how long the queue waits after a claim cycle unless another wake comes first,
// and what the timer stands for then.
func (r *queueRunner) nextWait(ctx context.Context, cycle claimed) (time.Duration, Wake) {
	switch cycle {
	case claimedFull:
		r.overdue = 0 // jobs flow again: a later due row starts its backoff over
		return 0, WakeBacklog
	case claimedFailed:
		r.overdue = 0 // the failed claim has its own retry
		if r.timedWakes {
			return min(r.options.PollInterval, failedClaimRetry), WakePoll
		}
	case claimedSome:
		if r.timedWakes {
			return r.timerWait(ctx)
		}
	case claimedNothingFree: // a freed slot wakes the queue
	}
	return r.options.PollInterval, WakePoll
}

// timerWait arms the timer after a claim that left slots free, for the earliest of three
// deadlines: the PollInterval; the run time of the earliest scheduled job, kept until a claim at
// or after it succeeded (r.deadline); and, when a job is due already (the claim ran an instant
// before its run time, or another transaction holds its row), another try after overdueRetry,
// doubling with every such cycle in a row up to failedClaimRetry. Neither the overdue retry nor a
// later read pushes a scheduled job's deadline back.
func (r *queueRunner) timerWait(ctx context.Context) (time.Duration, Wake) {
	delay, wake := r.options.PollInterval, WakePoll
	next := r.readNextRun(ctx)
	if next.Scheduled && next.Until < delay { // a later one is read again at the poll
		if at := time.Now().Add(max(next.Until, 0)); r.deadline.IsZero() || at.Before(r.deadline) {
			r.deadline = at
		}
	}
	if !r.deadline.IsZero() {
		if until := max(time.Until(r.deadline), 0); until < delay {
			delay, wake = until, WakeTimer
		}
	}
	if !next.Due {
		r.overdue = 0
		return delay, wake
	}
	retry := min(overdueRetry<<min(r.overdue, maximumOverdueDoublings), failedClaimRetry)
	r.overdue++
	if retry < delay {
		return retry, WakeTimer
	}
	return delay, wake
}

// readNextRun reads the queue's next run; a failed read reports nothing, which leaves the
// queue on its PollInterval.
func (r *queueRunner) readNextRun(ctx context.Context) NextRun {
	operationContext, cancel := detached(ctx)
	defer cancel()
	started := time.Now()
	next, err := r.store.NextRun(operationContext, r.queue)
	count := 0
	if err == nil && (next.Due || next.Scheduled) {
		count = 1
	}
	r.observer.operationFinished(&Operation{
		Name: OperationNextRun, Queue: r.queue, Count: count, Duration: time.Since(started), Err: err,
	})
	if err != nil {
		return NextRun{}
	}
	return next
}

// claimAndStart claims up to the free slots and starts the claimed jobs.
func (r *queueRunner) claimAndStart(ctx context.Context, wake Wake) claimed {
	free := r.freeSlots()
	if free == 0 {
		return claimedNothingFree
	}
	claimStarted := time.Now()
	claims, err := r.claimFor(ctx, free, wake)
	if err != nil {
		return claimedFailed
	}
	if !r.deadline.IsZero() && !claimStarted.Before(r.deadline) {
		r.deadline = time.Time{} // the claim at the run time happened: the next read decides
	}
	for _, claim := range claims {
		r.start(ctx, claim, claimStarted)
	}
	if len(claims) == free {
		return claimedFull
	}
	return claimedSome
}

// freeSlots is how many more jobs this runner may run now. Only the poll loop takes slots, so
// the number cannot shrink before the claimed jobs start.
func (r *queueRunner) freeSlots() int {
	return cap(r.slots) - len(r.slots)
}

// claim claims for RunDue, which no wake drives.
func (r *queueRunner) claim(ctx context.Context, limit int) ([]*Claim, error) {
	return r.claimFor(ctx, limit, "")
}

func (r *queueRunner) claimFor(ctx context.Context, limit int, wake Wake) ([]*Claim, error) {
	operationContext, cancel := detached(ctx)
	defer cancel()
	started := time.Now()
	claims, err := r.store.Claim(operationContext, &ClaimRequest{
		Queue: r.queue, Limit: limit, LeaseDuration: r.options.LeaseDuration, Worker: r.workerName,
	})
	r.observer.operationFinished(&Operation{
		Name: OperationClaim, Queue: r.queue, Count: len(claims), Duration: time.Since(started), Err: err, Wake: wake,
	})
	return claims, err
}

// start runs the claim's attempt on a context of its own: shutdown does not cancel it, only a
// lost lease, a cancellation or the end of the drain does.
func (r *queueRunner) start(ctx context.Context, claim *Claim, claimStarted time.Time) {
	r.slots <- struct{}{} // never blocks: the claim asked for at most the free slots
	attemptContext, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	r.mutex.Lock()
	r.running[claim.Lease] = &runningJob{cancel: cancel, confirmedAt: claimStarted}
	r.mutex.Unlock()
	r.attempts.Add(1)
	r.group.Go(recovering(func() error {
		defer r.attempts.Done()
		defer r.freeSlot()
		defer cancel(nil)
		// A failed write is in the Outcome and the Operation the observer receives; the
		// rescuer returns the job once its lease expires.
		_ = r.attempt(attemptContext, claim)
		return nil
	}))
}

// attempt runs one claimed job to its stored outcome and returns the finish write's error.
func (r *queueRunner) attempt(ctx context.Context, claim *Claim) error {
	registered := r.handlerFor(claim.Kind)
	started := time.Now()
	attemptContext, reports := withResultReports(ctx)
	attemptContext, output := withAttemptOutput(attemptContext, r.progressWriter(ctx, claim.Lease), r.options.ProgressInterval)
	handlerError := r.invoke(attemptContext, registered.handler, claim)
	duration := time.Since(started)
	progress, handlerResult := output.close()
	finish, decided := decideRecovering(claim, handlerError, context.Cause(ctx), registered.backoff)
	if finish != nil {
		finish.Progress = progress
		if finish.Status == StatusCompleted {
			finish.Result = handlerResult
		}
	}
	result, writeError := r.writeFinish(ctx, finish, decided)
	r.forget(claim)
	reports.report(result, writeError)
	r.observer.attemptFinished(&Outcome{Claim: claim, Result: result, Duration: duration, Err: errors.Join(handlerError, writeError)})
	return writeError
}

// invoke runs the handler with the propagated values restored; a panic is a failed attempt.
func (r *queueRunner) invoke(ctx context.Context, handler Handler, claim *Claim) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = recovery.Error("job "+claim.Lease.JobID.String(), recovered)
		}
	}()
	for _, propagator := range r.propagators {
		ctx = propagator.Extract(ctx, claim.Headers) //nolint:fatcontext // one layer per propagator, bounded by the options
	}
	return handler(ctx, claim)
}

// writeFinish applies the finish and returns the result as stored, with the write's error. A
// nil finish (a lost lease) writes nothing.
func (r *queueRunner) writeFinish(ctx context.Context, finish *Finish, decided Result) (Result, error) {
	if finish == nil {
		return decided, nil
	}
	operationContext, cancel := detached(ctx)
	defer cancel()
	started := time.Now()
	stored, err := r.store.Finish(operationContext, finish)
	written := 0
	if stored != "" {
		written = 1
	}
	r.observer.operationFinished(&Operation{
		Name: OperationFinish, Queue: r.queue, Count: written, Duration: time.Since(started), Err: err,
	})
	return storedResult(decided, stored, err), err
}

// progressWriter writes the attempt's progress reports in the background (J54). A failed or
// fenced write only reaches the Observer: progress is information, the attempt goes on. A
// panic of the store is a failed write, since it runs on a goroutine of a timer.
func (r *queueRunner) progressWriter(ctx context.Context, lease Lease) progressWriter {
	return func(progress Progress) {
		operationContext, cancel := detached(ctx)
		defer cancel()
		started := time.Now()
		written, err := r.writeProgress(operationContext, lease, progress)
		count := 0
		if written {
			count = 1
		}
		r.observer.operationFinished(&Operation{
			Name: OperationProgress, Queue: r.queue, Count: count, Duration: time.Since(started), Err: err,
		})
	}
}

func (r *queueRunner) writeProgress(ctx context.Context, lease Lease, progress Progress) (written bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			written, err = false, recovery.Error("writing the progress of job "+lease.JobID.String(), recovered)
		}
	}()
	return r.store.WriteProgress(ctx, lease, progress)
}

// forget ends the heartbeat of this attempt, and only of this attempt.
func (r *queueRunner) forget(claim *Claim) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	delete(r.running, claim.Lease)
}

func (r *queueRunner) freeSlot() {
	<-r.slots
	signal(r.released)
}

// heartbeat extends the leases of the running jobs every Lease/3 and cancels the handlers of
// jobs whose lease is lost, whose cancellation was requested or whose lease could not be
// confirmed for longer than the lease.
func (r *queueRunner) heartbeat(ctx context.Context) error {
	ticker := time.NewTicker(r.heartbeatInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.extendLeases(ctx)
		}
	}
}

func (r *queueRunner) heartbeatInterval() time.Duration {
	return r.options.LeaseDuration / heartbeatsPerLease
}

func (r *queueRunner) extendLeases(ctx context.Context) {
	leases := r.heldLeases()
	if len(leases) == 0 {
		return
	}
	// One interval at most: a hanging database must not delay the self-fence below.
	operationContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.heartbeatInterval())
	defer cancel()
	started := time.Now()
	held, err := r.store.ExtendLeases(operationContext, leases, r.options.LeaseDuration)
	r.observer.operationFinished(&Operation{
		Name: OperationExtendLeases, Queue: r.queue, Count: len(held), Duration: time.Since(started), Err: err,
	})
	if err != nil {
		r.cancelUnconfirmed(time.Now())
		return
	}
	r.reconcile(leases, held, started)
}

// heldLeases is the snapshot of the running attempts' leases.
func (r *queueRunner) heldLeases() []Lease {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	leases := make([]Lease, 0, len(r.running))
	for lease := range r.running {
		leases = append(leases, lease)
	}
	return leases
}

// reconcile applies an extension's result: a lease it did not return is lost, a returned one is
// confirmed as of confirmedAt and may carry a cancellation request.
func (r *queueRunner) reconcile(leases []Lease, held []HeldLease, confirmedAt time.Time) {
	heldByLease := make(map[Lease]HeldLease, len(held))
	for _, lease := range held {
		heldByLease[lease.Lease] = lease
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for _, lease := range leases {
		job, stillRunning := r.running[lease]
		if !stillRunning {
			continue // finished while the heartbeat ran
		}
		status, isHeld := heldByLease[lease]
		switch {
		case !isHeld:
			job.cancel(ErrLeaseLost)
		case status.CancelRequested:
			job.confirmedAt = confirmedAt
			job.cancel(ErrCancelled)
		default:
			job.confirmedAt = confirmedAt
		}
	}
}

// cancelUnconfirmed self-fences after failed extensions: an attempt whose lease was not
// confirmed for longer than the lease may already run on another replica, so its handler is
// cancelled with ErrLeaseLost and its result discarded.
func (r *queueRunner) cancelUnconfirmed(now time.Time) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for _, job := range r.running {
		if now.Sub(job.confirmedAt) > r.options.LeaseDuration {
			job.cancel(ErrLeaseLost)
		}
	}
}

// drain waits for the running handlers up to the drain timeout, then cancels them so their
// jobs are released, and waits until they returned.
func (r *queueRunner) drain() {
	finished := make(chan struct{})
	r.group.Go(recovering(func() error {
		r.attempts.Wait()
		close(finished)
		return nil
	}))
	timeout := time.NewTimer(r.drainTimeout)
	defer timeout.Stop()
	select {
	case <-finished:
		return
	case <-timeout.C:
	}
	r.mutex.Lock()
	for _, job := range r.running {
		job.cancel(errShutdown)
	}
	r.mutex.Unlock()
	<-finished
}
