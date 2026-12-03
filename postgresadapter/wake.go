package postgresadapter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/govengers/jobs"
)

// WakeChannel is the PostgreSQL notification channel of the wake on enqueue (J63): a Store with
// Options.Notify sends the queue's name on it, a Listener listens on it. The payload is the
// queue, or empty for a queue name longer than 1000 bytes (PostgreSQL caps a payload at 8000),
// which wakes every queue. Several installations in one database (tables in several schemas)
// share the channel; a notification of another installation's queue of the same name costs an
// empty claim, nothing else.
const WakeChannel = "govengers_jobs"

// maximumWakeQueueBytes keeps a payload far below PostgreSQL's 8000 bytes.
const maximumWakeQueueBytes = 1000

// wakeCondition is a condition that is always true and, when the boolean parameter notify is
// true and the row of alias (with columns queue and status) is pending, sends the queue on
// WakeChannel. It goes into the WHERE of the statement that returns the written rows, so the
// notification is part of that statement and of its transaction. CASE fixes the order: the
// notification is evaluated only when notify is true and the job pending.
func wakeCondition(notify, alias string) string {
	return `CASE WHEN ` + notify + `::boolean AND ` + alias + `.status = 'pending' THEN pg_notify('` + WakeChannel + `',
    CASE WHEN octet_length(` + alias + `.queue) <= ` + fmt.Sprint(maximumWakeQueueBytes) + ` THEN ` + alias + `.queue ELSE '' END)::text = ''
    ELSE true END`
}

// selectNextRun reads whether a pending job of a queue is due (its earliest run time has come)
// and the microseconds until its earliest future run, NULL without one. Both are min(run_at)
// over the claim index (queue, run_at) WHERE status = 'pending': the planner reads the first
// entry of an index range, an index-only scan whatever the table holds and whatever its
// statistics say. An EXISTS over run_at <= now() was not: with statistics that show a due
// backlog the planner scans the table (pinned by TestTheNextRunReadNeverScansTheTable).
const selectNextRun = `
SELECT
    COALESCE((SELECT min(run_at) FROM govengers_jobs WHERE queue = $1 AND status = 'pending') <= now(), false),
    (SELECT (EXTRACT(EPOCH FROM min(run_at) - now()) * 1000000)::bigint
     FROM govengers_jobs WHERE queue = $1 AND status = 'pending' AND run_at > now())`

// NextRun implements jobs.Store.
func (s *Store) NextRun(ctx context.Context, queue string) (jobs.NextRun, error) {
	var due bool
	var microseconds *int64
	if err := s.pool.QueryRow(ctx, selectNextRun, queue).Scan(&due, &microseconds); err != nil {
		return jobs.NextRun{}, wrapDriverError(err, "read the next run of queue %s", queue)
	}
	next := jobs.NextRun{Due: due}
	if microseconds != nil {
		next.Scheduled, next.Until = true, saturatedMicroseconds(*microseconds)
	}
	return next, nil
}

// saturatedMicroseconds converts to a Duration, which holds about 292 years: a run time further
// away becomes the longest Duration instead of overflowing into a negative one.
func saturatedMicroseconds(microseconds int64) time.Duration {
	const limit = math.MaxInt64 / int64(time.Microsecond)
	switch {
	case microseconds > limit:
		return math.MaxInt64
	case microseconds < -limit:
		return math.MinInt64
	default:
		return time.Duration(microseconds) * time.Microsecond
	}
}

// ListenerOptions configures a Listener. Exactly one of DSN and Connect is required: DSN is
// parsed by pgx.ParseConfig, Connect opens the connection itself (a pool's configuration, a
// token-based login). The connection must be a session of its own: LISTEN does not work through
// PgBouncer in transaction or statement mode, so point it at PostgreSQL or at a session-mode
// pool, while the enqueuing side may use any pool. RetryInterval is the first delay after a
// failed or lost connection (default 1 s), doubling up to 32 times it, with up to 20 % jitter.
// PingInterval (default 30 s) is how long the connection may stay silent before a ping proves it
// alive; it also bounds a connect and a ping. No value may be negative.
type ListenerOptions struct {
	DSN           string
	Connect       func(ctx context.Context) (*pgx.Conn, error)
	RetryInterval time.Duration
	PingInterval  time.Duration
}

const (
	defaultRetryInterval = time.Second
	defaultPingInterval  = 30 * time.Second
	// maximumRetryDoublings caps a reconnect delay at RetryInterval << 5.
	maximumRetryDoublings = 5
	closeTimeout          = time.Second
)

// Listener is the jobs.WakeFeed on PostgreSQL (J63): one dedicated connection per worker
// process that LISTENs on WakeChannel, wakes the queue each notification names, reconnects with
// backoff and resyncs after every successful LISTEN, the first one included. Give it to
// jobs.WorkerOptions.WakeFeed; the worker runs it. Run it once at a time.
type Listener struct {
	options      ListenerOptions
	closeTimeout time.Duration
}

// NewListener validates and copies options; it opens no connection.
func NewListener(options *ListenerOptions) (*Listener, error) {
	if options == nil {
		return nil, errors.New("postgresadapter: NewListener needs options")
	}
	resolved := *options
	switch {
	case (resolved.DSN == "") == (resolved.Connect == nil):
		return nil, errors.New("postgresadapter: ListenerOptions needs exactly one of DSN and Connect")
	case resolved.RetryInterval < 0 || resolved.PingInterval < 0:
		return nil, errors.New("postgresadapter: ListenerOptions intervals must not be negative")
	}
	if resolved.DSN != "" {
		configuration, err := pgx.ParseConfig(resolved.DSN)
		if err != nil {
			// pgx's parse error can quote the DSN, password included: say only that it failed
			return nil, errors.New("postgresadapter: ListenerOptions.DSN is not a valid connection string")
		}
		resolved.DSN = ""
		resolved.Connect = func(ctx context.Context) (*pgx.Conn, error) { return pgx.ConnectConfig(ctx, configuration) }
	}
	resolved.RetryInterval = orDefault(resolved.RetryInterval, defaultRetryInterval)
	resolved.PingInterval = orDefault(resolved.PingInterval, defaultPingInterval)
	return &Listener{options: resolved, closeTimeout: closeTimeout}, nil
}

// Run implements jobs.WakeFeed: it listens until ctx ends and returns ctx's error then. A lost
// or refused connection goes to receiver.Failed and is opened again after a backoff that starts
// over once a LISTEN succeeded.
func (l *Listener) Run(ctx context.Context, receiver *jobs.WakeReceiver) error {
	if receiver == nil || receiver.Wake == nil || receiver.Resync == nil || receiver.Failed == nil {
		return errors.New("postgresadapter: Listener.Run needs a receiver with Wake, Resync and Failed")
	}
	failures := 0
	for {
		listened, err := l.listen(ctx, receiver)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if listened {
			failures = 0
		}
		receiver.Failed(err)
		retry := time.NewTimer(l.backoff(failures))
		select {
		case <-ctx.Done():
			retry.Stop()
			return ctx.Err()
		case <-retry.C:
		}
		failures++
	}
}

// listen runs one connection until it fails; listened reports whether its LISTEN succeeded.
func (l *Listener) listen(ctx context.Context, receiver *jobs.WakeReceiver) (listened bool, err error) {
	connection, err := l.connect(ctx)
	if err != nil {
		return false, err
	}
	defer l.close(ctx, connection) // the connection failed or ctx ended
	receiver.Resync()
	for {
		notification, err := l.wait(ctx, connection)
		if err != nil {
			return true, err
		}
		receiver.Wake(notification.Payload)
	}
}

// connect opens the connection and LISTENs on WakeChannel within PingInterval.
func (l *Listener) connect(ctx context.Context) (*pgx.Conn, error) {
	connecting, cancel := context.WithTimeout(ctx, l.options.PingInterval)
	defer cancel()
	connection, err := l.options.Connect(connecting)
	if err != nil {
		return nil, fmt.Errorf("postgresadapter: connect the wake listener: %v", err) //nolint:errorlint // LIB-010
	}
	if _, err := connection.Exec(connecting, "LISTEN "+WakeChannel); err != nil {
		l.close(ctx, connection)                                                      // LISTEN failed; that error is the one to report
		return nil, fmt.Errorf("postgresadapter: listen on %s: %v", WakeChannel, err) //nolint:errorlint // LIB-010
	}
	return connection, nil
}

// close closes connection within the close timeout, also after ctx ended: a server that stopped
// reading must not hold up the reconnect or the shutdown. Its error adds nothing to the one that
// led here.
func (l *Listener) close(ctx context.Context, connection *pgx.Conn) {
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.closeTimeout)
	defer cancel()
	_ = connection.Close(closing)
}

// wait returns the next notification; a connection silent for PingInterval must answer a
// ping within PingInterval.
func (l *Listener) wait(ctx context.Context, connection *pgx.Conn) (*pgconn.Notification, error) {
	for {
		waiting, cancel := context.WithTimeout(ctx, l.options.PingInterval)
		notification, err := connection.WaitForNotification(waiting)
		cancel()
		switch {
		case err == nil:
			return notification, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case !pgconn.Timeout(err):
			return nil, fmt.Errorf("postgresadapter: the wake listener's connection: %v", err) //nolint:errorlint // LIB-010
		}
		pinging, cancel := context.WithTimeout(ctx, l.options.PingInterval)
		err = connection.Ping(pinging)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("postgresadapter: ping the wake listener's connection: %v", err) //nolint:errorlint // LIB-010
		}
	}
}

// backoff is the delay before the attempt after failures failed ones.
func (l *Listener) backoff(failures int) time.Duration {
	delay := l.options.RetryInterval << min(failures, maximumRetryDoublings)
	return delay + rand.N(delay/5+1) //nolint:gosec // jitter spreads reconnects, it guards nothing
}

func orDefault(value, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return value
}
