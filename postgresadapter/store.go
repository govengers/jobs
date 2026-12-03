package postgresadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/jobs"
)

// uniqueKeyRetries bounds Enqueue's retries when the pending job holding a unique key is
// claimed between the insert and the lookup of its ID.
const uniqueKeyRetries = 3

// Store is the jobs.Store on PostgreSQL. It is safe for concurrent use.
type Store struct {
	pool        *pgxpool.Pool
	propagators []jobs.Propagator
	notify      bool
}

// Options configures a Store.
type Options struct {
	Pool *pgxpool.Pool // required; its search_path must reach the tables of MigrationV1
	// Propagators write values of the enqueuing context into every job's headers; the worker's
	// Propagators restore them.
	Propagators []jobs.Propagator
	// Notify sends a notification on WakeChannel, carrying the queue's name, with every write
	// that makes a job pending: Enqueue (and so every schedule), a retry, a snooze, a release, a
	// rescue and Retry. It is sent by the write's own statement, in the caller's transaction,
	// and delivered when it commits, so a rolled-back enqueue wakes nobody; the notifications of
	// one transaction for one queue are delivered once. Turn it on for every store that writes
	// jobs of the queues a worker with a Listener consumes (J63).
	//
	// Costs. PostgreSQL holds one cluster-wide notification lock from the start of a notifying
	// commit through its WAL flush, so the notifying commits of every database of the cluster
	// (livewire's triggers included) run one after the other: about one per flush latency,
	// several hundred to a thousand per second on disks that flush in 1 to 2 ms, however many
	// connections enqueue. PostgreSQL also refuses PREPARE TRANSACTION after a notification:
	// keep Notify off where enqueues run in two-phase commits.
	//
	// Notifications wait in PostgreSQL's notification queue (8 GB by default) until every
	// session listening on any channel of the database cluster has read them, the listeners of
	// other applications and databases included. Any listener that stops reading, typically a
	// session that LISTENs and then idles inside an open transaction, pins the queue; once it is full, every notifying commit fails, so the enqueuing
	// transaction of the caller aborts with an error (SQLSTATE 54000 "too many notifications in
	// the NOTIFY queue"). Watch SELECT pg_notification_queue_usage() (the fraction in use;
	// PostgreSQL also logs a warning from half full on, naming the blocking process) and end the
	// blocking session with pg_terminate_backend(pid); the queue drains at once. Listener reads
	// continuously and never opens a transaction, so it does not block the queue itself.
	Notify bool
}

// New returns a Store on options.Pool.
func New(options *Options) (*Store, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("postgresadapter: Options.Pool is required")
	}
	for index, propagator := range options.Propagators {
		if propagator == nil {
			return nil, fmt.Errorf("postgresadapter: Options.Propagators[%d] is nil", index)
		}
	}
	return &Store{pool: options.Pool, propagators: append([]jobs.Propagator(nil), options.Propagators...), notify: options.Notify}, nil
}

// Executor runs the statements of Enqueue, CancelOn and RetryOn: a pgx.Tx, a *pgxpool.Pool, a
// *pgx.Conn or the handle of a govengers/livewire unit of work. It is the one method they need,
// so any wrapper of those types satisfies it.
type Executor interface {
	QueryRow(ctx context.Context, statement string, arguments ...any) pgx.Row
}

// insertJob inserts a job and, when $8 is true, notifies its queue (wakeCondition). A job whose
// unique key a pending job holds inserts nothing and sends nothing: that job is pending already.
var insertJob = `
WITH inserted AS (
    INSERT INTO govengers_jobs (queue, kind, payload, headers, run_at, maximum_attempts, unique_key)
    VALUES ($1, $2, $3, $4, COALESCE($5, now()), $6, NULLIF($7, ''))
    ON CONFLICT (queue, unique_key) WHERE unique_key IS NOT NULL AND status = 'pending' DO NOTHING
    RETURNING id, queue, status
)
SELECT id FROM inserted WHERE ` + wakeCondition("$8", "inserted")

const selectPendingUniqueJob = `
SELECT id FROM govengers_jobs WHERE queue = $1 AND unique_key = $2 AND status = 'pending'`

// Enqueue inserts the jobs with executor, usually the caller's transaction, so they commit or
// roll back with the caller's change. It returns their IDs in order; a job whose unique key is
// held by a pending job gets that job's ID instead of a new row.
//
// Propagators, kinds and payloads are checked before the first insert, so a value a propagator
// cannot carry, jobs.ErrInvalidKind or a payload that does not encode inserts nothing. A database error after some inserts returns the IDs
// inserted so far with the error: on a transaction they roll back with it, on the pool or a
// connection they stay. Pass a transaction for all or nothing.
//
// A UniqueKey needs READ COMMITTED, PostgreSQL's default. Under REPEATABLE READ or SERIALIZABLE
// a pending job with the same key that committed after the transaction's snapshot makes the
// insert fail with ErrSerializationFailure; retry the whole transaction then.
func (s *Store) Enqueue(ctx context.Context, executor Executor, preparedJobs ...*jobs.PreparedJob) ([]uuid.UUID, error) {
	headers := map[string]string{}
	for _, propagator := range s.propagators {
		if err := propagator.Inject(ctx, headers); err != nil {
			return nil, fmt.Errorf("enqueue: carry the context into the job headers: %w", err)
		}
	}
	payloads, err := encodePayloads(preparedJobs)
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, len(preparedJobs))
	for index, job := range preparedJobs {
		id, err := s.insert(ctx, executor, job, payloads[index], headers)
		if err != nil {
			return ids, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func encodePayloads(preparedJobs []*jobs.PreparedJob) ([]json.RawMessage, error) {
	payloads := make([]json.RawMessage, len(preparedJobs))
	for index, job := range preparedJobs {
		payload, err := job.EncodePayload()
		if err != nil {
			return nil, err
		}
		payloads[index] = payload
	}
	return payloads, nil
}

func (s *Store) insert(ctx context.Context, executor Executor, job *jobs.PreparedJob, payload json.RawMessage, headers map[string]string) (uuid.UUID, error) {
	var runAt *time.Time
	if !job.RunAt().IsZero() {
		runAt = new(job.RunAt())
	}
	for range uniqueKeyRetries {
		var id uuid.UUID
		err := executor.QueryRow(ctx, insertJob, job.Queue(), job.Kind(), payload, headers, runAt, job.MaximumAttempts(), job.UniqueKey(), s.notify).Scan(&id)
		if isSerializationFailure(err) {
			return uuid.Nil, fmt.Errorf("enqueue %s with unique key %q: %w", job.Kind(), job.UniqueKey(), ErrSerializationFailure)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return id, wrapDriverError(err, "enqueue %s", job.Kind())
		}
		err = executor.QueryRow(ctx, selectPendingUniqueJob, job.Queue(), job.UniqueKey()).Scan(&id)
		if !errors.Is(err, pgx.ErrNoRows) {
			return id, wrapDriverError(err, "find pending %s with unique key %q", job.Kind(), job.UniqueKey())
		}
	}
	return uuid.Nil, fmt.Errorf("enqueue %s: unique key %q kept changing hands", job.Kind(), job.UniqueKey())
}

// serializationFailure is SQLSTATE 40001.
const serializationFailure = "40001"

// ErrSerializationFailure is returned by Enqueue when PostgreSQL could not serialize the insert
// with a concurrent one (a UniqueKey under REPEATABLE READ or SERIALIZABLE); retry the
// transaction.
var ErrSerializationFailure = errors.New("postgresadapter: could not serialize the enqueue with a concurrent one")

func isSerializationFailure(err error) bool {
	var postgresError *pgconn.PgError
	return errors.As(err, &postgresError) && postgresError.Code == serializationFailure
}

// wrapDriverError adds context to a driver error without making the driver's error types part
// of the API (LIB-010); nil stays nil.
func wrapDriverError(err error, format string, arguments ...any) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %v", fmt.Sprintf(format, arguments...), err) //nolint:errorlint // LIB-010: pgx errors are not part of the API
}
