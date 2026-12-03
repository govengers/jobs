package postgresadapter_test

import (
	"context"
	"errors"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/jobs"
	"github.com/govengers/jobs/postgresadapter"
)

const sentinel = "sentinel"

// wakes is a connection that listens on the wake channel, as a Listener does.
type wakes struct {
	t          *testing.T
	pool       *pgxpool.Pool
	connection *pgx.Conn
}

func listenForWakes(t *testing.T, pool *pgxpool.Pool) *wakes {
	t.Helper()
	ctx := context.Background()
	connection, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	_, err = connection.Exec(ctx, "LISTEN "+postgresadapter.WakeChannel)
	require.NoError(t, err)
	return &wakes{t: t, pool: pool, connection: connection}
}

// until returns the payloads that arrived before a sentinel the test sends now: notifications
// arrive in commit order, so the sentinel proves nothing else is on its way.
func (w *wakes) until() []string {
	w.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := w.pool.Exec(ctx, "SELECT pg_notify($1, $2)", postgresadapter.WakeChannel, sentinel)
	require.NoError(w.t, err)
	payloads := []string{}
	for {
		notification, err := w.connection.WaitForNotification(ctx)
		require.NoError(w.t, err)
		if notification.Payload == sentinel {
			return payloads
		}
		payloads = append(payloads, notification.Payload)
	}
}

func newNotifyingStore(t *testing.T, pool *pgxpool.Pool) *postgresadapter.Store {
	t.Helper()
	store, err := postgresadapter.New(&postgresadapter.Options{Pool: pool, Notify: true})
	require.NoError(t, err)
	return store
}

// J63: the notification of an enqueue is part of the caller's transaction: delivered at
// commit, once per queue however many jobs the transaction enqueued, never after a rollback.
func TestNotifyWakesTheQueueWhenTheEnqueueCommits(t *testing.T) {
	_, pool := newStore(t)
	store := newNotifyingStore(t, pool)
	listener := listenForWakes(t, pool)
	ctx := context.Background()

	transaction, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = store.Enqueue(ctx, transaction, mailKind.New(mailPayload{}, nil), mailKind.New(mailPayload{}, nil), mailKind.New(mailPayload{}, nil))
	require.NoError(t, err)
	require.Empty(t, listener.until(), "nothing before the commit")
	require.NoError(t, transaction.Commit(ctx))
	require.Equal(t, []string{"mail"}, listener.until(), "one notification for the transaction's jobs of one queue")

	transaction, err = pool.Begin(ctx)
	require.NoError(t, err)
	_, err = store.Enqueue(ctx, transaction, mailKind.New(mailPayload{}, nil))
	require.NoError(t, err)
	require.NoError(t, transaction.Rollback(ctx))
	require.Empty(t, listener.until(), "a rolled-back enqueue wakes nobody")
}

// J63: every write of the store that makes a job pending notifies its queue, a scheduled one
// too (the worker reads its run time for its timer); nothing else does.
func TestEveryWriteThatMakesAJobPendingNotifies(t *testing.T) {
	_, pool := newStore(t)
	store := newNotifyingStore(t, pool)
	listener := listenForWakes(t, pool)
	ctx := context.Background()

	enqueue(t, store, pool, &jobs.EnqueueOptions{RunAt: time.Now().Add(time.Hour)})
	require.Equal(t, []string{"mail"}, listener.until(), "a scheduled enqueue")

	enqueue(t, store, pool, &jobs.EnqueueOptions{UniqueKey: "digest"})
	require.Equal(t, []string{"mail"}, listener.until())
	enqueue(t, store, pool, &jobs.EnqueueOptions{UniqueKey: "digest"})
	require.Empty(t, listener.until(), "a coalesced enqueue inserts nothing")

	claim := claimOne(t, store, lease)
	require.Empty(t, listener.until(), "a claim")
	_, err := store.Finish(ctx, &jobs.Finish{Lease: claim.Lease, Status: jobs.StatusPending})
	require.NoError(t, err)
	require.Equal(t, []string{"mail"}, listener.until(), "a retry, a snooze or a release")

	claim = claimOne(t, store, lease)
	_, err = store.Finish(ctx, &jobs.Finish{Lease: claim.Lease, Status: jobs.StatusDead})
	require.NoError(t, err)
	require.Empty(t, listener.until(), "a dead job")

	require.NoError(t, store.Retry(ctx, claim.Lease.JobID))
	require.Equal(t, []string{"mail"}, listener.until(), "an admin retry")

	claimOne(t, store, time.Microsecond)
	rescued, err := store.Rescue(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, rescued)
	require.Equal(t, []string{"mail"}, listener.until(), "a rescue")

	require.NoError(t, store.Cancel(ctx, claim.Lease.JobID))
	require.Empty(t, listener.until(), "a cancel")
}

// J63: Options.Notify is off by default, and a store without it sends nothing.
func TestAStoreWithoutNotifySendsNothing(t *testing.T) {
	store, pool := newStore(t)
	listener := listenForWakes(t, pool)
	ctx := context.Background()

	enqueue(t, store, pool, nil)
	claim := claimOne(t, store, lease)
	_, err := store.Finish(ctx, &jobs.Finish{Lease: claim.Lease, Status: jobs.StatusDead})
	require.NoError(t, err)
	require.NoError(t, store.Retry(ctx, claim.Lease.JobID))
	claimOne(t, store, time.Microsecond)
	_, err = store.Rescue(ctx, 10)
	require.NoError(t, err)

	require.Empty(t, listener.until())
}

// J63: a queue name too long for a payload wakes every queue instead of failing the enqueue.
func TestALongQueueNameWakesEveryQueue(t *testing.T) {
	_, pool := newStore(t)
	store := newNotifyingStore(t, pool)
	listener := listenForWakes(t, pool)
	long := jobs.NewKind[mailPayload]("mail.long", &jobs.KindOptions{Queue: strings.Repeat("q", 9000)})

	_, err := store.Enqueue(context.Background(), pool, long.New(mailPayload{}, nil))

	require.NoError(t, err)
	require.Equal(t, []string{""}, listener.until())
}

// J63: the notification works for tables in another schema; the channel is the database's.
func TestNotifyWorksInTheSchemaOfTheSearchPath(t *testing.T) {
	pool := poolInSchema(t)
	store := newNotifyingStore(t, pool)
	listener := listenForWakes(t, pool)

	enqueue(t, store, pool, nil)

	require.Equal(t, []string{"mail"}, listener.until())
}

func TestNextRunReportsDueAndTheEarliestFutureRunApart(t *testing.T) {
	store, pool := newStore(t)
	ctx := context.Background()

	next, err := store.NextRun(ctx, "mail")
	require.NoError(t, err)
	require.Equal(t, jobs.NextRun{}, next)

	enqueue(t, store, pool, &jobs.EnqueueOptions{RunAt: time.Now().Add(2 * time.Hour)})
	enqueue(t, store, pool, &jobs.EnqueueOptions{RunAt: time.Now().Add(time.Hour)})
	next, err = store.NextRun(ctx, "mail")
	require.NoError(t, err)
	require.False(t, next.Due)
	require.True(t, next.Scheduled)
	require.InDelta(t, time.Hour.Seconds(), next.Until.Seconds(), 5)

	// A due job (review round 1, finding 2) is reported beside the future run, not instead of it
	// (review round 2).
	enqueue(t, store, pool, nil)
	next, err = store.NextRun(ctx, "mail")
	require.NoError(t, err)
	require.True(t, next.Due)
	require.True(t, next.Scheduled)
	require.InDelta(t, time.Hour.Seconds(), next.Until.Seconds(), 5)

	next, err = store.NextRun(ctx, "reports")
	require.NoError(t, err)
	require.Equal(t, jobs.NextRun{}, next, "another queue")
}

// Review round 1, finding 3: a run time beyond a Duration's 292 years saturates instead of
// overflowing into a negative delay, which would make the queue claim without pause.
func TestNextRunSaturatesARunTimeCenturiesAway(t *testing.T) {
	store, pool := newStore(t)
	enqueue(t, store, pool, &jobs.EnqueueOptions{RunAt: time.Now().AddDate(400, 0, 0)})

	next, err := store.NextRun(context.Background(), "mail")

	require.NoError(t, err)
	require.True(t, next.Scheduled)
	require.Equal(t, time.Duration(math.MaxInt64), next.Until)
}

// Review round 2: the exact boundaries of the saturation.
func TestSaturatedMicrosecondsBoundaries(t *testing.T) {
	const limit = math.MaxInt64 / int64(time.Microsecond)
	for name, test := range map[string]struct {
		microseconds int64
		want         time.Duration
	}{
		"zero":               {0, 0},
		"the largest exact":  {limit, time.Duration(limit) * time.Microsecond},
		"one above":          {limit + 1, math.MaxInt64},
		"the largest int64":  {math.MaxInt64, math.MaxInt64},
		"the smallest exact": {-limit, time.Duration(-limit) * time.Microsecond},
		"one below":          {-limit - 1, math.MinInt64},
		"the smallest int64": {math.MinInt64, math.MinInt64},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, test.want, postgresadapter.SaturatedMicroseconds(test.microseconds))
		})
	}
}

// Review round 1, finding 1: a DSN that does not parse is refused without quoting it: pgx's
// error can carry the password.
func TestAnUnparseableDSNIsRefusedWithoutItsPassword(t *testing.T) {
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: "host=localhost password = 'secret' port=invalid"})

	require.Nil(t, listener)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), "invalid")
}

func TestNewListenerValidatesOptions(t *testing.T) {
	connect := func(context.Context) (*pgx.Conn, error) { return nil, errors.New("unused") }
	for name, options := range map[string]*postgresadapter.ListenerOptions{
		"nil":             nil,
		"neither":         {},
		"both":            {DSN: "postgres://localhost/jobs", Connect: connect},
		"negative retry":  {Connect: connect, RetryInterval: -time.Second},
		"negative ping":   {Connect: connect, PingInterval: -time.Second},
		"unparseable DSN": {DSN: "postgres://%zz"},
	} {
		t.Run(name, func(t *testing.T) {
			listener, err := postgresadapter.NewListener(options)

			require.Error(t, err)
			require.Nil(t, listener)
		})
	}
}

func TestListenerRunNeedsACompleteReceiver(t *testing.T) {
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: "postgres://localhost/jobs"})
	require.NoError(t, err)

	require.Error(t, listener.Run(context.Background(), nil))
	require.Error(t, listener.Run(context.Background(), &jobs.WakeReceiver{Wake: func(string) {}}))
}

// feedEvents records what a Listener delivers.
type feedEvents struct {
	mutex   sync.Mutex
	wakes   []string
	resyncs int
	errors  []error
	changed chan struct{}
}

func (e *feedEvents) receiver() *jobs.WakeReceiver {
	record := func(change func()) {
		e.mutex.Lock()
		change()
		e.mutex.Unlock()
		select {
		case e.changed <- struct{}{}:
		default:
		}
	}
	return &jobs.WakeReceiver{
		Wake:   func(queue string) { record(func() { e.wakes = append(e.wakes, queue) }) },
		Resync: func() { record(func() { e.resyncs++ }) },
		Failed: func(err error) { record(func() { e.errors = append(e.errors, err) }) },
	}
}

func (e *feedEvents) await(t *testing.T, done func(e *feedEvents) bool) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		e.mutex.Lock()
		finished := done(e)
		e.mutex.Unlock()
		if finished {
			return
		}
		select {
		case <-e.changed:
		case <-deadline:
			t.Fatal("the listener never got there")
		}
	}
}

// J63: the Listener resyncs on its first LISTEN, delivers the queue of every notification, and
// after its connection was killed reports the failure, reconnects and resyncs again.
func TestTheListenerWakesReconnectsAndResyncs(t *testing.T) {
	store, pool := newStore(t)
	notifying := newNotifyingStore(t, pool)
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: pool.Config().ConnString(), RetryInterval: 10 * time.Millisecond})
	require.NoError(t, err)
	events := &feedEvents{changed: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- listener.Run(ctx, events.receiver()) }()
	defer func() {
		cancel()
		require.ErrorIs(t, <-returned, context.Canceled)
	}()
	events.await(t, func(e *feedEvents) bool { return e.resyncs == 1 })

	enqueue(t, notifying, pool, nil)
	enqueue(t, store, pool, nil) // no notification
	events.await(t, func(e *feedEvents) bool { return len(e.wakes) == 1 })
	_, err = pool.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query = $1", "LISTEN "+postgresadapter.WakeChannel)
	require.NoError(t, err)
	events.await(t, func(e *feedEvents) bool { return e.resyncs == 2 })

	events.mutex.Lock()
	defer events.mutex.Unlock()
	require.Equal(t, []string{"mail"}, events.wakes)
	require.NotEmpty(t, events.errors, "the lost connection is reported")
}

// J63: a connection that cannot be opened is reported and tried again.
func TestTheListenerRetriesAFailedConnect(t *testing.T) {
	_, pool := newStore(t)
	attempts := 0
	connect := func(ctx context.Context) (*pgx.Conn, error) {
		attempts++ // Run's goroutine only
		if attempts == 1 {
			return nil, errors.New("connection refused")
		}
		return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	}
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{Connect: connect, RetryInterval: time.Millisecond})
	require.NoError(t, err)
	events := &feedEvents{changed: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- listener.Run(ctx, events.receiver()) }()

	events.await(t, func(e *feedEvents) bool { return e.resyncs == 1 })
	cancel()

	require.ErrorIs(t, <-returned, context.Canceled)
	require.Len(t, events.errors, 1)
	require.ErrorContains(t, events.errors[0], "connection refused")
}

// stallingConn passes everything through until stall; then it lets allowed more writes pass and
// blocks every later one until a deadline in the past is set, the way pgx aborts an operation
// whose context ended: a server that stopped reading.
type stallingConn struct {
	net.Conn
	mutex    sync.Mutex
	stalled  bool
	allowed  int
	released chan struct{}
	blocked  chan struct{} // closed when a write blocks
}

func (c *stallingConn) stall(allowed int) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.stalled, c.allowed = true, allowed
}

func (c *stallingConn) Write(bytes []byte) (int, error) {
	c.mutex.Lock()
	block := c.stalled && c.allowed == 0
	if c.stalled && c.allowed > 0 {
		c.allowed--
	}
	c.mutex.Unlock()
	if !block {
		return c.Conn.Write(bytes)
	}
	select {
	case <-c.blocked:
	default:
		close(c.blocked)
	}
	<-c.released
	return 0, os.ErrDeadlineExceeded
}

func (c *stallingConn) SetDeadline(deadline time.Time) error {
	if !deadline.IsZero() && deadline.Before(time.Now()) {
		select {
		case <-c.released:
		default:
			close(c.released)
		}
	}
	return c.Conn.SetDeadline(deadline)
}

// Review round 2: when LISTEN fails, the connection is closed within the close timeout even
// when the server no longer reads, so the listener goes on to its next connect (and a shutdown
// is not held up).
func TestTheCloseAfterAFailedListenIsBounded(t *testing.T) {
	_, pool := newStore(t)
	stalling := make(chan *stallingConn, 1)
	connect := func(ctx context.Context) (*pgx.Conn, error) {
		configuration := pool.Config().ConnConfig.Copy()
		configuration.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			connection, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			wrapped := &stallingConn{Conn: connection, released: make(chan struct{}), blocked: make(chan struct{})}
			stalling <- wrapped
			return wrapped, nil
		}
		connection, err := pgx.ConnectConfig(ctx, configuration)
		if err != nil {
			return nil, err
		}
		// An aborted transaction makes LISTEN fail on a healthy connection; after its one write
		// the server stops reading.
		_, _ = connection.Exec(ctx, "BEGIN")
		_, _ = connection.Exec(ctx, "SELECT 1 / 0")
		(<-stalling).stall(1)
		return connection, nil
	}
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{Connect: connect, RetryInterval: time.Hour})
	require.NoError(t, err)
	postgresadapter.SetCloseTimeout(listener, 50*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failures := make(chan error, 1)
	returned := make(chan error, 1)
	go func() {
		returned <- listener.Run(ctx, &jobs.WakeReceiver{
			Wake:   func(string) {},
			Resync: func() {},
			Failed: func(err error) { failures <- err; cancel() },
		})
	}()

	select {
	case err := <-failures:
		require.ErrorContains(t, err, "listen on "+postgresadapter.WakeChannel)
	case <-time.After(10 * time.Second):
		t.Fatal("the close after the failed LISTEN did not end")
	}
	require.ErrorIs(t, <-returned, context.Canceled)
}

// Review round 3: the next-run read runs after every claim that left slots free, on every
// replica, so both its probes must be index-only scans of the claim index whatever the table
// holds: a history of finished jobs, a future backlog and a due backlog, with fresh statistics
// and with statistics that still show the due backlog after it was claimed.
func TestTheNextRunReadNeverScansTheTable(t *testing.T) {
	_, pool := newStore(t)
	ctx := context.Background()
	load := `
INSERT INTO govengers_jobs (queue, kind, payload, status, run_at, maximum_attempts, finished_at)
SELECT 'mail', 'mail.send', '{}', $1, now() + $2::bigint * interval '1 second', 1, CASE WHEN $1 = 'completed' THEN now() END
FROM generate_series(1, $3::integer)`
	// The shape is the smallest that turned the former EXISTS probe into a sequential scan.
	for _, rows := range []struct {
		status  string
		seconds int64
		count   int
	}{{"completed", -3600, 20000}, {"pending", 3600, 2000}, {"pending", -60, 2000}} {
		_, err := pool.Exec(ctx, load, rows.status, rows.seconds, rows.count)
		require.NoError(t, err)
	}
	// The store sends the statement with the queue as a parameter, which PostgreSQL plans for
	// the value (custom) or, after a few executions of a prepared statement, once (generic).
	requireIndexOnly := func(when string) {
		t.Helper()
		connection, err := pool.Acquire(ctx)
		require.NoError(t, err)
		defer connection.Release()
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			_, err := connection.Exec(ctx, "SET plan_cache_mode = "+mode)
			require.NoError(t, err)
			rows, err := connection.Query(ctx, "EXPLAIN "+postgresadapter.SelectNextRun, "mail")
			require.NoError(t, err)
			lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			text := strings.Join(lines, "\n")
			require.NotContains(t, text, "Seq Scan", "%s, %s:\n%s", when, mode, text)
			require.Contains(t, text, "Index Only Scan", "%s, %s:\n%s", when, mode, text)
		}
		_, err = connection.Exec(ctx, "RESET plan_cache_mode")
		require.NoError(t, err)
	}

	_, err := pool.Exec(ctx, "ANALYZE govengers_jobs")
	require.NoError(t, err)
	requireIndexOnly("fresh statistics")

	_, err = pool.Exec(ctx, "UPDATE govengers_jobs SET status = 'completed', finished_at = now() WHERE status = 'pending' AND run_at <= now()")
	require.NoError(t, err)
	requireIndexOnly("statistics that still show the claimed backlog")
}
