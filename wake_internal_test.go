package jobs

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// idleStore is a Store with no jobs: claims find nothing, the maintenance does nothing. A test
// may hold every claim at gate and give the next runs: nextRun hands out one read each (a
// positive duration a scheduled job, zero or less a due one); without them a held due row
// (due) and a scheduled job at deadline answer every read.
type idleStore struct {
	mutex    sync.Mutex
	gate     chan struct{} // when set, every claim waits until it is closed
	nextRun  []time.Duration
	due      bool
	deadline time.Time
	failing  bool          // claims fail
	reads    int           // NextRun calls
	takes    time.Duration // how long a claim takes
}

func (s *idleStore) Claim(context.Context, *ClaimRequest) ([]*Claim, error) {
	s.mutex.Lock()
	gate, failing := s.gate, s.failing
	s.mutex.Unlock()
	if gate != nil {
		<-gate
	}
	time.Sleep(s.takes) // the bubble's clock
	if failing {
		return nil, errors.New("connection refused")
	}
	return nil, nil
}

func (s *idleStore) NextRun(context.Context, string) (NextRun, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.reads++
	if len(s.nextRun) > 0 {
		until := s.nextRun[0]
		s.nextRun = s.nextRun[1:]
		if until <= 0 {
			return NextRun{Due: true}, nil
		}
		return NextRun{Scheduled: true, Until: until}, nil
	}
	next := NextRun{Due: s.due}
	if until := time.Until(s.deadline); until > 0 {
		next.Scheduled, next.Until = true, until
	}
	return next, nil
}

func (s *idleStore) hold() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.gate = make(chan struct{})
}

func (s *idleStore) release() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	close(s.gate)
	s.gate = nil
}

func (s *idleStore) ExtendLeases(context.Context, []Lease, time.Duration) ([]HeldLease, error) {
	return nil, nil
}
func (s *idleStore) Finish(context.Context, *Finish) (Status, error)              { return "", nil }
func (s *idleStore) WriteProgress(context.Context, Lease, Progress) (bool, error) { return false, nil }
func (s *idleStore) Rescue(context.Context, int) (int, error)                     { return 0, nil }
func (s *idleStore) Sweep(context.Context, *SweepRequest) (int, error)            { return 0, nil }
func (s *idleStore) EnqueueDueSchedule(context.Context, Schedule) (bool, error)   { return false, nil }

// handFeed is a WakeFeed the test drives: Run hands its receiver over and waits for the end,
// or returns stopWith at once when it is set.
type handFeed struct {
	receivers chan *WakeReceiver
	stopWith  error
}

func (f *handFeed) Run(ctx context.Context, receiver *WakeReceiver) error {
	if f.stopWith != nil {
		return f.stopWith
	}
	f.receivers <- receiver
	<-ctx.Done()
	return ctx.Err()
}

// claimRecorder records the claims and listen operations with the bubble's time since start.
type claimRecorder struct {
	mutex   sync.Mutex
	started time.Time
	claims  []recordedClaim
	listens []error
}

type recordedClaim struct {
	queue string
	wake  Wake
	at    time.Duration
}

func (r *claimRecorder) AttemptFinished(*Outcome) {}

func (r *claimRecorder) OperationFinished(operation *Operation) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if operation.Name == OperationClaim {
		r.claims = append(r.claims, recordedClaim{queue: operation.Queue, wake: operation.Wake, at: time.Since(r.started)})
	}
	if operation.Name == OperationListen {
		r.listens = append(r.listens, operation.Err)
	}
}

func (r *claimRecorder) wakes(queue string) []Wake {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	var wakes []Wake
	for _, claim := range r.claims {
		if claim.queue == queue {
			wakes = append(wakes, claim.wake)
		}
	}
	return wakes
}

func (r *claimRecorder) times(queue string) []time.Duration {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	var times []time.Duration
	for _, claim := range r.claims {
		if claim.queue == queue {
			times = append(times, claim.at)
		}
	}
	return times
}

// runInBubble starts a worker on store inside the synctest bubble and stops it when the test
// function returns.
func runInBubble(t *testing.T, store Store, feed WakeFeed, queues map[string]QueueOptions) *claimRecorder {
	t.Helper()
	recorder := &claimRecorder{started: time.Now()}
	worker, err := NewWorker(&WorkerOptions{Store: store, Name: "bubble", Queues: queues, WakeFeed: feed, Observer: recorder})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	returned := make(chan error, 1)
	go func() { returned <- worker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-returned)
	})
	return recorder
}

// J63: any number of wakes between two claims costs one claim: a burst of a thousand
// notifications that arrive while a claim runs wakes the queue once more, not a thousand times.
func TestABurstOfWakesCostsOneClaimPerCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		receiver := <-feed.receivers
		synctest.Wait()
		require.Equal(t, []Wake{WakeStart}, recorder.wakes("mail"))

		store.hold()
		receiver.Wake("mail")
		synctest.Wait() // the claim of the first wake waits at the gate
		for range 999 {
			receiver.Wake("mail")
		}
		store.release()
		synctest.Wait()

		require.Equal(t, []Wake{WakeStart, WakeNotification, WakeNotification}, recorder.wakes("mail"))
	})
}

// J63: a resync claims every queue once and counts as a successful listen; an empty queue name
// wakes every queue, the name of a queue the worker does not consume none.
func TestResyncAndWakesReachTheRightQueues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, &idleStore{}, feed, map[string]QueueOptions{"mail": {}, "reports": {}})
		receiver := <-feed.receivers
		synctest.Wait()

		receiver.Resync()
		synctest.Wait()
		receiver.Wake("mail")
		receiver.Wake("billing")
		synctest.Wait()
		receiver.Wake("")
		synctest.Wait()
		receiver.Failed(errors.New("connection reset"))

		require.Equal(t, []Wake{WakeStart, WakeResync, WakeNotification, WakeNotification}, recorder.wakes("mail"))
		require.Equal(t, []Wake{WakeStart, WakeResync, WakeNotification}, recorder.wakes("reports"))
		require.Len(t, recorder.listens, 2)
		require.NoError(t, recorder.listens[0], "a resync is a successful listen")
		require.EqualError(t, recorder.listens[1], "connection reset")
	})
}

// J63: with a WakeFeed a queue arms a timer for the earliest scheduled job it read after a
// claim, and otherwise waits DefaultWakePollInterval, the safety net.
func TestTheTimerStartsAScheduledJobAndThePollIsTheSafetyNet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{nextRun: []time.Duration{5 * time.Second}}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		<-feed.receivers

		time.Sleep(5*time.Second + DefaultWakePollInterval + time.Second)
		synctest.Wait()

		require.Equal(t, []Wake{WakeStart, WakeTimer, WakePoll}, recorder.wakes("mail"))
		require.Equal(t, []time.Duration{0, 5 * time.Second, 5*time.Second + DefaultWakePollInterval}, recorder.times("mail"))
	})
}

// J63: a timer is only armed when it is earlier than the poll; a scheduled job further away
// than the PollInterval is read again at the next poll.
func TestAScheduledJobBeyondThePollIntervalWaitsForThePoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{nextRun: []time.Duration{time.Hour}}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {PollInterval: time.Minute}})
		<-feed.receivers

		time.Sleep(time.Minute + time.Second)
		synctest.Wait()

		require.Equal(t, []time.Duration{0, time.Minute}, recorder.times("mail"))
	})
}

// J63, compatibility (LIB-001): without a WakeFeed nothing changes; the queue polls every
// DefaultPollInterval and never reads the next run time.
func TestWithoutAWakeFeedTheQueuePollsEverySecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{nextRun: []time.Duration{100 * time.Millisecond}}
		recorder := runInBubble(t, store, nil, map[string]QueueOptions{"mail": {}})

		time.Sleep(3*DefaultPollInterval + time.Millisecond)
		synctest.Wait()

		require.Equal(t, []Wake{WakeStart, WakePoll, WakePoll, WakePoll}, recorder.wakes("mail"))
		require.Equal(t, []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}, recorder.times("mail"))
		require.Zero(t, store.reads)
	})
}

// J63: a feed that stops is reported as a failed listen, and the queues keep polling at
// their safety interval.
func TestAStoppedWakeFeedLeavesTheQueuesPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		feed := &handFeed{stopWith: errors.New("listener gone")}
		recorder := runInBubble(t, &idleStore{}, feed, map[string]QueueOptions{"mail": {}})

		time.Sleep(DefaultWakePollInterval + time.Second)
		synctest.Wait()

		require.Equal(t, []Wake{WakeStart, WakePoll}, recorder.wakes("mail"))
		require.Len(t, recorder.listens, 1)
		require.ErrorContains(t, recorder.listens[0], "listener gone")
	})
}

// J63: after a failed claim a worker with a WakeFeed tries again within a second, not after
// its long safety interval.
func TestAFailedClaimIsRetriedWithinASecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{failing: true}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		<-feed.receivers

		time.Sleep(2*failedClaimRetry + time.Millisecond)
		synctest.Wait()

		require.Equal(t, []time.Duration{0, failedClaimRetry, 2 * failedClaimRetry}, recorder.times("mail"))
	})
}

// Review round 1, finding 2: a wake just before the timer's deadline claims an instant too
// early and finds nothing; the job is due when the next run is read, so the queue claims again
// at once instead of waiting for the safety poll.
func TestAWakeJustBeforeTheDeadlineDoesNotLoseTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &idleStore{nextRun: []time.Duration{5 * time.Second, 0}}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		receiver := <-feed.receivers

		time.Sleep(5*time.Second - time.Millisecond)
		receiver.Wake("mail")
		time.Sleep(time.Second)
		synctest.Wait()

		require.Equal(t, []Wake{WakeStart, WakeNotification, WakeTimer}, recorder.wakes("mail"))
		require.Equal(t, []time.Duration{0, 5*time.Second - time.Millisecond, 5 * time.Second}, recorder.times("mail"), "the armed deadline stays")
	})
}

// Review round 1, finding 2: a due job the claims cannot take (another transaction holds its
// row) is tried again with a doubling wait up to a second, not in a tight loop.
func TestADueJobThatStaysLockedBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		due := make([]time.Duration, 0, 12)
		for range 12 {
			due = append(due, -time.Second)
		}
		store := &idleStore{nextRun: due}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		<-feed.receivers

		time.Sleep(5 * time.Second)
		synctest.Wait()

		times := recorder.times("mail")
		gaps := make([]time.Duration, 0, len(times))
		for index := 1; index < len(times); index++ {
			gaps = append(gaps, times[index]-times[index-1])
		}
		milliseconds := func(values ...int) []time.Duration {
			durations := make([]time.Duration, 0, len(values))
			for _, value := range values {
				durations = append(durations, time.Duration(value)*time.Millisecond)
			}
			return durations
		}
		require.Equal(t, milliseconds(10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000), gaps)
	})
}

// Review round 2: a row another transaction holds keeps the queue overdue, and its growing
// retry must not push back the deadline of a job scheduled beside it: the scheduled job is
// claimed at its run time.
func TestAHeldDueRowDoesNotPushBackTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		store := &idleStore{due: true, deadline: started.Add(700 * time.Millisecond)}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		<-feed.receivers

		time.Sleep(time.Second)
		synctest.Wait()

		require.Contains(t, recorder.times("mail"), 700*time.Millisecond, "the scheduled job's deadline")
		require.Equal(t, []time.Duration{0, 10, 30, 70, 150, 310, 630, 700}, milliseconds(recorder.times("mail")[:8]))
	})
}

// Review round 3: with the overdue retry at its 1 s ceiling, a claim that starts a hair before a
// scheduled job's run time finds nothing, and the read after it, a hair after the run time,
// reports the job due, no longer scheduled. The armed deadline stays: the queue claims again at
// once, not after the overdue retry's second.
func TestTheArmedDeadlineSurvivesAReadThatFindsTheJobDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		deadline := started.Add(10 * time.Second)
		store := &idleStore{due: true, deadline: deadline, takes: 2 * time.Millisecond}
		feed := &handFeed{receivers: make(chan *WakeReceiver, 1)}
		recorder := runInBubble(t, store, feed, map[string]QueueOptions{"mail": {}})
		receiver := <-feed.receivers

		time.Sleep(time.Until(deadline) - time.Millisecond)
		synctest.Wait()
		times := recorder.times("mail")
		require.Equal(t, time.Second+store.takes, times[len(times)-1]-times[len(times)-2], "the overdue retry is at its ceiling")
		receiver.Wake("mail") // claims at the deadline minus a hair, reads at the deadline plus a hair
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		wakes, times := recorder.wakes("mail"), recorder.times("mail")
		// the recorder notes a claim when it ended, store.takes after it started
		claimAt := deadline.Sub(started) - time.Millisecond + store.takes
		require.Equal(t, claimAt, times[len(times)-2])
		require.Equal(t, WakeNotification, wakes[len(wakes)-2])
		require.Equal(t, claimAt+store.takes, times[len(times)-1], "the next claim follows at once")
		require.Equal(t, WakeTimer, wakes[len(wakes)-1])
	})
}

// milliseconds truncates durations to whole milliseconds, as numbers of them.
func milliseconds(durations []time.Duration) []time.Duration {
	truncated := make([]time.Duration, 0, len(durations))
	for _, duration := range durations {
		truncated = append(truncated, duration/time.Millisecond)
	}
	return truncated
}

func TestThePollIntervalDefaultsToTheSafetyIntervalWithAWakeFeed(t *testing.T) {
	withFeed, err := queuesWithDefaults(map[string]QueueOptions{"mail": {}, "reports": {PollInterval: time.Minute}}, true)
	require.NoError(t, err)
	without, err := queuesWithDefaults(map[string]QueueOptions{"mail": {}}, false)
	require.NoError(t, err)

	require.Equal(t, DefaultWakePollInterval, withFeed["mail"].PollInterval)
	require.Equal(t, time.Minute, withFeed["reports"].PollInterval, "an explicit interval stays")
	require.Equal(t, DefaultPollInterval, without["mail"].PollInterval)
}
