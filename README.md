# jobs

[![CI](https://github.com/govengers/jobs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/govengers/jobs/actions/workflows/ci.yml)
[![unit tests](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/govengers/jobs/badges/unit-tests.json)](https://github.com/govengers/jobs/actions/workflows/ci.yml)
[![e2e tests](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/govengers/jobs/badges/e2e-tests.json)](test/e2e)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/govengers/jobs/badges/coverage.json)](https://github.com/govengers/jobs/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/govengers/jobs.svg)](https://pkg.go.dev/github.com/govengers/jobs)
[![License](https://img.shields.io/github/license/govengers/jobs)](LICENSE)

Durable PostgreSQL work queue for govengers services. Module `github.com/govengers/jobs`, Go 1.26, PostgreSQL 18, Apache 2.0.

- **Enqueue inside your transaction.** The job commits or rolls back with the change that caused it: no lost mail after a commit, no mail for a rolled-back sign-up.
- **Many replicas, one table.** Workers claim with `FOR UPDATE SKIP LOCKED` under a lease, extend it with a heartbeat, and fence every write with the lease token, so a worker that lost its lease cannot overwrite a newer attempt.
- **Failures are handled.** Retries back off exponentially, `jobs.Permanent` ends a job at once, `jobs.Snooze` waits without spending an attempt, a crashed worker's jobs come back through the rescuer, SIGTERM drains and hands unfinished jobs to another replica.
- **Recurring jobs once per period,** across every replica, without a leader or a cron library.
- **Progress and results for people.** A handler reports progress (throttled, fenced by the lease) and leaves a small JSON result; a stable job view, live in a govengers/livewire application with cancel and retry.
- **Plugs into the govengers stack:** wide events (wide-event-logger), the acting identity (auth), Prometheus metrics, OpenTelemetry traces, livewire's transaction.

Delivery is at least once: handlers must be idempotent.

```sh
go get github.com/govengers/jobs
```

## Usage

```go
// The contract, shared by the code that enqueues and the handler.
type RenderPayload struct {
    RenderID uuid.UUID `json:"renderId"`
}

var RenderKind = jobs.NewKind[RenderPayload]("generation.render", &jobs.KindOptions{Queue: "generation", MaximumAttempts: 5})

// main: one store, one worker per process.
jobStore, err := postgresadapter.New(&postgresadapter.Options{Pool: pool})
worker, err := jobs.NewWorker(&jobs.WorkerOptions{
    Store:  jobStore,
    Queues: map[string]jobs.QueueOptions{"generation": {Concurrency: 3}},
})
err = jobs.Handle(worker, RenderKind, renderJobController.Render)
group.Go(recovering(func() error { return worker.Run(ctx) })) // CON-001's recovering; Run drains on cancel

// repository: in the transaction of the domain change.
_, err = jobStore.Enqueue(ctx, transaction, RenderKind.New(RenderPayload{RenderID: render.ID}, nil))

// job controller: translate the job, call the service (ARC-001).
func (c *RenderJobController) Render(ctx context.Context, job *jobs.Job[RenderPayload]) error {
    return c.renderService.Render(ctx, job.Payload.RenderID)
}
```

A handler returns:

| Return | Effect |
|--------|--------|
| `nil` | completed |
| `jobs.Permanent(err)` | dead at once; a retry cannot fix it |
| `jobs.Snooze(delay)` | pending again after `delay`, the attempt does not count |
| any other error, a panic | retried after the kind's backoff, dead after `MaximumAttempts` |

A long job reports how far it got and what it produced:

```go
_ = jobs.ReportProgress(ctx, jobs.Progress{Fraction: 0.4, Message: "page 4 of 10"}) // never blocks
if err := jobs.SetResult(ctx, RenderResult{FileID: file.ID}); err != nil { // kept once completed
    return jobs.Permanent(err) // deterministic: a retry would fail again
}
return nil
```

`SetResult`'s errors (too large, not storable, not encodable) are deterministic: returned from the handler they fail the attempt, and every retry repeats the work. Drop the error for an optional result, or wrap it with `jobs.Permanent`.

The tables come from `postgresadapter.MigrationV1` and `MigrationV2`, which you run from your goose migrations. Nothing runs DDL at startup.

### Wake on enqueue

By default an idle queue polls every second. To start a job within milliseconds of its commit, let the store notify and the worker listen (PostgreSQL LISTEN/NOTIFY, no schema change):

```go
jobStore, err := postgresadapter.New(&postgresadapter.Options{Pool: pool, Notify: true}) // every store that enqueues
listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: directDSN}) // a session, not PgBouncer in transaction mode
worker, err := jobs.NewWorker(&jobs.WorkerOptions{Store: jobStore, Queues: queues, WakeFeed: listener})
```

The notification is sent at commit, so a rolled-back enqueue wakes nobody. A job scheduled for later starts on a timer the worker arms for the earliest run it knows of. The poll stays as the safety net, every 30 s with a `WakeFeed`; after a lost connection the listener reconnects and every queue claims once. `<ns>_jobs_claimed_total{wake}` shows whether notifications or the safety poll find the jobs. Details in [Worker](docs/wiki/Worker.md#wake-on-enqueue).

## Packages

| Import `github.com/govengers/jobs/...` | Holds | Depends on |
|---|---|---|
| (root) `jobs` | `Kind`, `Worker`, `Handle`, outcomes, `Schedule`, `Store`, `Observer`, `Propagator` | uuid, x/sync |
| `postgresadapter` | the `Store`: `Enqueue`, admin `Get`/`List`/`Cancel`/`Retry`, the job `View`, `QueueDepths`, `MigrationV1`, `MigrationV2`, `LivewireTriggerSQL`; the wake `Listener` | pgx/v5 |
| `livewireadapter` | the live, read-only `jobs` resource and the `cancelJob`/`retryJob` mutations for a livewire registry, authorization from the application | govengers/livewire |
| `wideeventadapter` | one wide event per attempt (LOG-001) | wide-event-logger |
| `authadapter` | carries the `auth.Identity` from the enqueuing request to the handler | govengers/auth |
| `prometheusadapter` | attempt and store metrics, scrape-time queue depth | client_golang |
| `oteladapter` | W3C trace context from the enqueuing request into the job, one span per attempt, `trace.id` on the attempt's wide event | OpenTelemetry API |
| `jobstest` | `Drain`: run every due job synchronously in a test | |

## A complete service

[examples/signup](examples/signup) is a small, tested service: `POST /api/users` creates a user and enqueues the welcome mail in the same transaction, a job controller sends it through the service, and the tests drive it over HTTP and drain the worker on embedded-postgres.

## Guarantees and limits

- At least once. A handler may run again after a lost lease or a crash; make its effects idempotent (an idempotency key for external calls, check-then-act in a transaction for internal ones).
- No ordering across jobs. Workers on several replicas run jobs concurrently; carry a version or timestamp in what you write if order matters.
- Jobs stay inside one service and its database. Another service is reached through its API, called from a job with an idempotency key.
- Without the wake on enqueue an idle queue polls every second; with it a job starts within milliseconds of its commit. Either way it is built for business work, not for thousands of jobs per second: a notifying commit holds PostgreSQL's cluster-wide notification lock through its WAL flush, so notifying commits run one after the other (several hundred to a thousand per second).

## Documentation

- [docs/wiki](docs/wiki/Home.md): kinds and enqueue, the worker, schedules, the store, progress and results, observability, testing, migration from a hand-rolled queue, gotchas.
- [docs/design.md](docs/design.md): the binding design with every decision (J1 onwards).
- [pkg.go.dev](https://pkg.go.dev/github.com/govengers/jobs): the API.

The repository follows [govengers/standards](https://github.com/govengers/standards), profile `library`. `just check` runs lint, unit tests, the end-to-end suite (two worker processes on one database) and govulncheck.

## License

Apache 2.0, see [LICENSE](LICENSE).
