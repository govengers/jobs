package jobs_test

import (
	"context"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/jobs"
	"github.com/govengers/jobs/internal/postgrestest"
	"github.com/govengers/jobs/postgresadapter"
)

// longSafetyInterval keeps the safety poll out of a test: a job that starts was woken by
// something else.
const longSafetyInterval = time.Hour

// newWakeHarness is the harness with a store that notifies (Options.Notify).
func newWakeHarness(t *testing.T) *testHarness {
	t.Helper()
	harness := newHarness(t)
	store, err := postgresadapter.New(&postgresadapter.Options{Pool: harness.pool, Propagators: []jobs.Propagator{tenantPropagator{}}, Notify: true})
	require.NoError(t, err)
	harness.store = store
	return harness
}

// listener returns a Listener on the harness's database.
func listener(tb testing.TB, pool *pgxpool.Pool) *postgresadapter.Listener {
	tb.Helper()
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: pool.Config().ConnString(), RetryInterval: 10 * time.Millisecond})
	require.NoError(tb, err)
	return listener
}

// wokenQueues returns the queue options of the wake tests: the safety poll out of the way.
func wokenQueues(names ...string) map[string]jobs.QueueOptions {
	queues := map[string]jobs.QueueOptions{}
	for _, name := range names {
		queues[name] = jobs.QueueOptions{Concurrency: 2, LeaseDuration: testLease, PollInterval: longSafetyInterval}
	}
	return queues
}

// claimsOf returns the claims of queue the observer saw.
func (o *recordingObserver) claimsOf(queue string) []jobs.Operation {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	var claims []jobs.Operation
	for _, claim := range o.claims {
		if claim.Queue == queue {
			claims = append(claims, claim)
		}
	}
	return claims
}

// wakesThatFound returns the wakes of the claims of queue that claimed jobs.
func (o *recordingObserver) wakesThatFound(queue string) []jobs.Wake {
	var wakes []jobs.Wake
	for _, claim := range o.claimsOf(queue) {
		if claim.Count > 0 {
			wakes = append(wakes, claim.Wake)
		}
	}
	return wakes
}

// awaitWake waits until queue claimed after wake: for a resync, the listener listens and every
// notification from now on reaches the worker.
func (harness *testHarness) awaitWake(queue string, wake jobs.Wake) {
	harness.t.Helper()
	require.Eventually(harness.t, func() bool {
		return slices.ContainsFunc(harness.observer.claimsOf(queue), func(claim jobs.Operation) bool { return claim.Wake == wake })
	}, waitFor, pollEvery, "queue %s never claimed after a %s", queue, wake)
}

func signalStart(started chan<- time.Time) func(context.Context, *jobs.Job[mailPayload]) error {
	return func(context.Context, *jobs.Job[mailPayload]) error {
		started <- time.Now()
		return nil
	}
}

func receive[T any](t *testing.T, values <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(waitFor):
		t.Fatalf("no %s within %s", what, waitFor)
		var zero T
		return zero
	}
}

// J63: a job enqueued into an idle queue starts on its notification, long before the old poll
// interval, while the safety poll is an hour away.
func TestAJobEnqueuedIntoAnIdleQueueStartsOnItsNotification(t *testing.T) {
	harness := newWakeHarness(t)
	worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail"), WakeFeed: listener(t, harness.pool)})
	started := make(chan time.Time, 1)
	require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
	harness.run(worker)
	harness.awaitWake("mail", jobs.WakeResync)

	enqueued := time.Now()
	harness.enqueue(context.Background(), mailKind(nil).New(mailPayload{Recipient: "ada@example.com"}, nil))
	latency := receive(t, started, "start").Sub(enqueued)

	// No timing bound on a real database (a stalled runner breaks it): with the poll an hour away
	// only the notification can have started the job. BenchmarkEnqueueToStart measures latency.
	require.Equal(t, []jobs.Wake{jobs.WakeNotification}, harness.observer.wakesThatFound("mail"))
	t.Logf("enqueue to start: %s", latency)
}

// J63: the notification is sent at commit, so a rolled-back enqueue wakes nobody. A committed
// enqueue of another queue after the rollback proves the notifications up to it arrived.
func TestARolledBackEnqueueWakesNobody(t *testing.T) {
	harness := newWakeHarness(t)
	worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail", "reports"), WakeFeed: listener(t, harness.pool)})
	reportKind := jobs.NewKind[mailPayload]("report.render", &jobs.KindOptions{Queue: "reports"})
	started := make(chan time.Time, 1)
	require.NoError(t, jobs.Handle(worker, reportKind, signalStart(started)))
	require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
	harness.run(worker)
	harness.awaitWake("mail", jobs.WakeResync)
	harness.awaitWake("reports", jobs.WakeResync)

	ctx := context.Background()
	transaction, err := harness.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = harness.store.Enqueue(ctx, transaction, mailKind(nil).New(mailPayload{Recipient: "rolled-back"}, nil))
	require.NoError(t, err)
	require.NoError(t, transaction.Rollback(ctx))
	harness.enqueue(ctx, reportKind.New(mailPayload{Recipient: "committed"}, nil))
	receive(t, started, "start of the committed job")

	for _, claim := range harness.observer.claimsOf("mail") {
		require.NotEqual(t, jobs.WakeNotification, claim.Wake, "the rolled-back enqueue woke the queue")
	}
	require.Equal(t, []jobs.Wake{jobs.WakeNotification}, harness.observer.wakesThatFound("reports"))
}

// J63: when the listener's connection is killed, the listener reconnects, and the resync after
// the new LISTEN claims the job enqueued while nobody listened (its notification was lost).
func TestAKilledListenerReconnectsAndTheResyncClaimsWhatArrivedMeanwhile(t *testing.T) {
	harness := newWakeHarness(t)
	connections := make(chan *pgx.Conn, 1)
	reconnecting := make(chan struct{}, 1)
	mayReconnect := make(chan struct{})
	var connects atomic.Int32
	connect := func(ctx context.Context) (*pgx.Conn, error) {
		if connects.Add(1) > 1 {
			select {
			case reconnecting <- struct{}{}:
			default:
			}
			select {
			case <-mayReconnect:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		connection, err := pgx.ConnectConfig(ctx, harness.pool.Config().ConnConfig.Copy())
		if err == nil && connects.Load() == 1 {
			connections <- connection
		}
		return connection, err
	}
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{Connect: connect, RetryInterval: 10 * time.Millisecond})
	require.NoError(t, err)
	worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail"), WakeFeed: feed})
	started := make(chan time.Time, 1)
	require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
	harness.run(worker)
	first := receive(t, connections, "listener connection")
	harness.awaitWake("mail", jobs.WakeResync)

	_, err = harness.pool.Exec(context.Background(), "SELECT pg_terminate_backend($1)", first.PgConn().PID())
	require.NoError(t, err)
	receive(t, reconnecting, "reconnect")
	harness.enqueue(context.Background(), mailKind(nil).New(mailPayload{Recipient: "while-down"}, nil))
	close(mayReconnect)
	receive(t, started, "start of the job enqueued while the listener was down")

	require.Equal(t, []jobs.Wake{jobs.WakeResync}, harness.observer.wakesThatFound("mail"))
	require.Positive(t, harness.observer.failed(jobs.OperationListen), "the lost connection is reported")
}

// J63: a job scheduled for later starts after its run time and long before the safety poll,
// through the timer the queue armed (or, on a runner stalled past the run time, the claim of
// its notification). The exact timing is pinned on the virtual clock in wake_internal_test.go.
func TestAScheduledJobStartsAtItsTimeByTheTimer(t *testing.T) {
	harness := newWakeHarness(t)
	worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail"), WakeFeed: listener(t, harness.pool)})
	started := make(chan time.Time, 1)
	require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
	harness.run(worker)
	harness.awaitWake("mail", jobs.WakeResync)

	id := harness.enqueue(context.Background(), mailKind(nil).New(mailPayload{Recipient: "later"}, &jobs.EnqueueOptions{RunAt: time.Now().Add(150 * time.Millisecond)}))
	receive(t, started, "start of the scheduled job")

	record := harness.eventuallyStatus(id, jobs.StatusCompleted)
	require.NotNil(t, record.StartedAt)
	require.False(t, record.StartedAt.Before(record.RunAt), "started %s before its run time %s", record.StartedAt, record.RunAt)
	found := harness.observer.wakesThatFound("mail")
	require.Len(t, found, 1)
	require.Contains(t, []jobs.Wake{jobs.WakeTimer, jobs.WakeNotification}, found[0])
}

// Review round 2: a due job whose row another transaction holds keeps the queue retrying, and
// the scheduled job beside it still starts, after its run time, while the held one stays. The
// exact deadline is pinned on the virtual clock (TestAHeldDueRowDoesNotPushBackTheTimer).
func TestAHeldDueRowDoesNotDelayAScheduledJob(t *testing.T) {
	harness := newWakeHarness(t)
	ctx := context.Background()
	held := harness.enqueue(ctx, mailKind(nil).New(mailPayload{Recipient: "held"}, nil))
	holder, err := harness.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = holder.Exec(ctx, "SELECT id FROM govengers_jobs WHERE id = $1 FOR UPDATE", held)
	require.NoError(t, err)
	worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail"), WakeFeed: listener(t, harness.pool)})
	started := make(chan time.Time, 2)
	require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
	stop := harness.run(worker)
	t.Cleanup(func() { stop(); _ = holder.Rollback(ctx) }) // runs before the harness closes the pool
	harness.awaitWake("mail", jobs.WakeResync)

	id := harness.enqueue(ctx, mailKind(nil).New(mailPayload{Recipient: "scheduled"}, &jobs.EnqueueOptions{RunAt: time.Now().Add(300 * time.Millisecond)}))
	receive(t, started, "start of the scheduled job")

	record := harness.eventuallyStatus(id, jobs.StatusCompleted)
	require.NotNil(t, record.StartedAt)
	late := record.StartedAt.Sub(record.RunAt)
	require.GreaterOrEqual(t, late, time.Duration(0))
	t.Logf("started %s after its run time", late)
	require.Equal(t, jobs.StatusPending, harness.record(held).Status, "the held job stays where it is")
}

// J63: every worker is woken by every notification; SKIP LOCKED still gives each job to one.
func TestTwoWokenWorkersRunEachJobOnce(t *testing.T) {
	harness := newWakeHarness(t)
	var mutex sync.Mutex
	runs := map[uuid.UUID]int{}
	handler := func(_ context.Context, job *jobs.Job[mailPayload]) error {
		mutex.Lock()
		defer mutex.Unlock()
		runs[job.ID]++
		return nil
	}
	for range 2 {
		worker := harness.worker(&jobs.WorkerOptions{Queues: wokenQueues("mail"), WakeFeed: listener(t, harness.pool), Observer: harness.observer})
		require.NoError(t, jobs.Handle(worker, mailKind(nil), handler))
		harness.run(worker)
	}
	require.Eventually(t, func() bool {
		resyncs := 0
		for _, claim := range harness.observer.claimsOf("mail") {
			if claim.Wake == jobs.WakeResync {
				resyncs++
			}
		}
		return resyncs >= 2
	}, waitFor, pollEvery)

	ids := make([]uuid.UUID, 0, 20)
	for index := range 20 {
		ids = append(ids, harness.enqueue(context.Background(), mailKind(nil).New(mailPayload{Recipient: string(rune('a' + index))}, nil)))
	}
	for _, id := range ids {
		harness.eventuallyStatus(id, jobs.StatusCompleted)
	}

	mutex.Lock()
	defer mutex.Unlock()
	for _, id := range ids {
		require.Equal(t, 1, runs[id], "job %s", id)
	}
}

// J63: without the wake the safety poll still serves: a worker without a WakeFeed, and a
// worker whose WakeFeed hears nothing because the store does not notify.
func TestWithoutTheWakeThePollServes(t *testing.T) {
	for name, setup := range map[string]func(harness *testHarness) *jobs.WorkerOptions{
		"no wake feed": func(harness *testHarness) *jobs.WorkerOptions {
			return &jobs.WorkerOptions{Queues: map[string]jobs.QueueOptions{"mail": {LeaseDuration: testLease, PollInterval: 50 * time.Millisecond}}}
		},
		"a store without Notify": func(harness *testHarness) *jobs.WorkerOptions {
			silent, err := postgresadapter.New(&postgresadapter.Options{Pool: harness.pool})
			require.NoError(harness.t, err)
			harness.store = silent
			return &jobs.WorkerOptions{Queues: map[string]jobs.QueueOptions{"mail": {LeaseDuration: testLease, PollInterval: 50 * time.Millisecond}}, WakeFeed: listener(harness.t, harness.pool)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newWakeHarness(t)
			options := setup(harness)
			worker := harness.worker(options)
			started := make(chan time.Time, 1)
			require.NoError(t, jobs.Handle(worker, mailKind(nil), signalStart(started)))
			harness.run(worker)
			harness.awaitWake("mail", jobs.WakePoll)
			if options.WakeFeed != nil {
				harness.awaitWake("mail", jobs.WakeResync)
			}

			harness.enqueue(context.Background(), mailKind(nil).New(mailPayload{Recipient: "polled"}, nil))
			receive(t, started, "start")

			require.Equal(t, []jobs.Wake{jobs.WakePoll}, harness.observer.wakesThatFound("mail"))
		})
	}
}

// BenchmarkEnqueueToStart measures how long a job enqueued into an idle queue waits for its
// handler: polling every DefaultPollInterval, and woken by its notification. Run it with a
// fixed count, e.g. go test -run '^$' -bench EnqueueToStart -benchtime 40x; p50-ms is the median.
func BenchmarkEnqueueToStart(b *testing.B) {
	for _, woken := range []bool{false, true} {
		name := "poll"
		if woken {
			name = "notify"
		}
		b.Run(name, func(b *testing.B) {
			pool := postgrestest.New(b)
			store, err := postgresadapter.New(&postgresadapter.Options{Pool: pool, Notify: woken})
			require.NoError(b, err)
			observer := &recordingObserver{}
			options := &jobs.WorkerOptions{Store: store, Queues: map[string]jobs.QueueOptions{"mail": {}}, Observer: observer}
			if woken {
				options.WakeFeed = listener(b, pool)
			}
			worker, err := jobs.NewWorker(options)
			require.NoError(b, err)
			started := make(chan time.Time, 1)
			require.NoError(b, jobs.Handle(worker, mailKind(nil), signalStart(started)))
			ctx, cancel := context.WithCancel(context.Background())
			returned := make(chan error, 1)
			go func() { returned <- worker.Run(ctx) }()
			defer func() {
				cancel()
				require.NoError(b, <-returned)
			}()
			first := jobs.WakeStart // the claims before the first sample have passed
			if woken {
				first = jobs.WakeResync
			}
			require.Eventually(b, func() bool {
				return slices.ContainsFunc(observer.claimsOf("mail"), func(claim jobs.Operation) bool { return claim.Wake == first })
			}, waitFor, pollEvery)
			latencies := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for range b.N {
				claims := len(observer.claimsOf("mail"))
				enqueued := time.Now()
				_, err := store.Enqueue(ctx, pool, mailKind(nil).New(mailPayload{}, nil))
				require.NoError(b, err)
				latencies = append(latencies, (<-started).Sub(enqueued))
				b.StopTimer()
				// idle again: the claim after the job's slot was freed found nothing, so the
				// next job is enqueued into an idle queue, not picked up by that claim
				require.Eventually(b, func() bool {
					return slices.ContainsFunc(observer.claimsOf("mail")[claims:], func(claim jobs.Operation) bool { return claim.Count == 0 })
				}, waitFor, time.Millisecond)
				// an enqueue comes at any moment of the poll interval, not right after a claim
				<-time.After(rand.N(jobs.DefaultPollInterval)) //nolint:gosec // a random phase, it guards nothing
				b.StartTimer()
			}
			b.StopTimer()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			b.ReportMetric(float64(latencies[len(latencies)/2].Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(latencies[len(latencies)*9/10].Microseconds())/1000, "p90-ms")
		})
	}
}
