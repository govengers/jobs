# Worker

```go
worker, err := jobs.NewWorker(&jobs.WorkerOptions{
    Store:  jobStore,
    Queues: map[string]jobs.QueueOptions{
        "mail":       {Concurrency: 4},
        "generation": {Concurrency: 2, LeaseDuration: time.Minute},
    },
    Middleware:  []jobs.Middleware{wideEvents},          // first is outermost
    Propagators: []jobs.Propagator{authadapter.Identity()},
    Observer:    jobMetrics,                            // prometheusadapter.New
    Schedules:   []jobs.Schedule{nightlyReport},
})
err = jobs.Handle(worker, model.WelcomeMailKind, mailJobController.SendWelcomeMail)
group.Go(recovering(func() error { return worker.Run(ctx) })) // CON-001
```

Register every handler before `Run`. While `Run` runs, `Run`, `RunDue` and `Handle` fail; after it returned the worker may run again.

## Queue options

| Option | Default | Meaning |
|--------|---------|---------|
| `Concurrency` | 1 | jobs of this queue running at once in this process |
| `LeaseDuration` | 30 s | how long a claim holds a job without a heartbeat (minimum 30 ms) |
| `PollInterval` | 1 s, 30 s with a `WakeFeed` | how long an idle queue waits before it looks again; a full batch polls again at once. With a `WakeFeed` it is only the safety net ([Wake on enqueue](#wake-on-enqueue)) |
| `ProgressInterval` | 1 s | the shortest time between two progress writes of one attempt ([Progress-and-Results](Progress-and-Results.md)) |

The worker claims only as many jobs as it has free slots, so no claimed job waits in memory while its lease runs out.

## Wake on enqueue

Without more wiring an idle queue polls every `PollInterval` (1 s), so a job enqueued into an idle queue waits up to a second. With the wake on enqueue it starts within milliseconds of its commit (J63):

```go
// every store that enqueues jobs of the woken queues, in the API and in the worker processes
jobStore, err := postgresadapter.New(&postgresadapter.Options{Pool: pool, Notify: true})

// every worker process: one dedicated connection that LISTENs
listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{DSN: configuration.DatabaseDirectURL})
worker, err := jobs.NewWorker(&jobs.WorkerOptions{Store: jobStore, Queues: queues, WakeFeed: listener})
```

- **Enqueue side.** With `Notify`, every write of the store that leaves a job pending (an enqueue, a schedule, a retry, a snooze, a release, a rescue, an admin `Retry`) sends `pg_notify('govengers_jobs', <queue>)` in its own statement. It runs in your transaction and is delivered at commit: a rolled-back enqueue wakes nobody, and a transaction that enqueues a thousand jobs of one queue sends one notification. It needs no schema and works through PgBouncer in transaction mode and on livewire's transaction.
- **Worker side.** The `Listener` holds one session per process, LISTENs on `govengers_jobs` and wakes the named queue. Wakes are coalesced: any number of them between two claims costs one claim, so a burst of enqueues does not turn into a burst of claims. LISTEN needs a session of its own: give the listener a DSN that reaches PostgreSQL directly (or a session-mode pool), not PgBouncer in transaction mode. `ListenerOptions.Connect` takes a function instead, for a token-based login.
- **Scheduled jobs.** A job with a later `RunAt`, a snooze and a retry with a backoff need no notification at their time: after every claim that left slots free the worker reads the earliest future run of the queue and arms a timer for it, re-armed on every wake. Such a job starts at its time when a worker read it before (its enqueue's notification makes every worker read) and has a free slot, otherwise when a slot frees, at the latest one `PollInterval` later.
- **Safety net.** The poll stays, every 30 s by default with a `WakeFeed` (set `PollInterval` to change it). It serves what no notification reports: a store without `Notify`, raw SQL, a replica of an older version during the rollout. After every (re)connect the listener resyncs: every queue claims once, which picks up what was enqueued while it was down. A failed claim is retried after at most 1 s.
- **Cost.** A notification wakes the queue on every replica that consumes it. Each replica claims, and a claim that leaves slots free reads the next run time too: up to two round trips per replica and wake, where polling costs one claim per replica and `PollInterval`. Wakes that arrive during a claim are coalesced, and a queue whose slots are all busy does not claim at all. With N replicas and R spread-out enqueues per second that is up to 2·N·R round trips per second against N. Poll instead (no `WakeFeed`, no `Notify`) when a queue receives many jobs a second on many replicas and a pickup within a second is good enough, or when the cluster's notifying commits approach the ceiling of the notification lock ([Postgres-Store](Postgres-Store.md)).
- **Observability.** Every claim reports why it ran (`Operation.Wake`: `start`, `notification`, `resync`, `timer`, `poll`, `slot`, `backlog`); see [Observability](Observability.md#metrics).

Without a `WakeFeed` nothing changes: the queues poll every second, as in every earlier version.

## Outcomes

| Handler returns | Job |
|-----------------|-----|
| `nil` | completed |
| `jobs.Permanent(err)` | dead at once |
| `jobs.Snooze(delay)` | pending after `delay`; the attempt does not count |
| other error, panic | pending after the kind's backoff; dead once the attempts are used up |

A handler is a job controller: it translates the job and calls a service method, the same method an HTTP controller calls (ARC-001, ARC-003). Map domain errors that no retry fixes (not found, invalid) to `jobs.Permanent` there; `jobs.Permanent(nil)` is nil, so a handler returning it completes.

A bug on the handler's side is a failed attempt, never an error of `Run`: a panicking handler, a panicking `Backoff` (the attempt is retried with `DefaultBackoff`) or a panicking Observer (its report is dropped). A panic of the worker's own goroutines or of the `Store` ends `Run` with the error. A propagator's `Inject` runs inside the store's enqueue, so on the schedule path a panicking `Inject` ends `Run` like a store panic, while a panicking `Extract` on the attempt path is a failed attempt; a schedule's `Next` is the one exception the store contains, its panic fails that schedule's check.

## Leases, heartbeat and fencing

A claim sets a fresh lease token and `lease_until`. While the handler runs, the worker extends the leases of its running jobs every LeaseDuration/3, so a job may take ten seconds or ten minutes on the same queue. When the extension finds a job no longer leased, the handler's context is cancelled with cause `jobs.ErrLeaseLost` and its result is discarded. Every write after the claim matches the token, so a worker that lost its lease cannot overwrite a newer attempt. When the extensions fail (a database outage, a network partition) the worker cannot know whether another replica already rescued the job, so an attempt whose lease could not be confirmed for longer than the lease is cancelled with `jobs.ErrLeaseLost` as well. `context.Cause(ctx)` tells a handler why its context ended: `jobs.ErrLeaseLost`, `jobs.ErrCancelled`, or the end of the drain.

## Shutdown

When `Run`'s context is cancelled the worker stops claiming; no claim starts after the cancel. Running handlers keep a context of their own for up to `DrainTimeout` (default 20 s; it runs in parallel to the HTTP drain inside the pod's grace period), and the heartbeat keeps their leases. Then their contexts are cancelled with the drain's cause.

The job is released when its handler returns: an error after the cancel releases it (pending, runnable now, attempt given back), so another replica takes it at once; `nil` completes it; a `jobs.Snooze` takes precedence and returns it to pending after the snooze's delay. A handler that ignores its context keeps the job, and its lease, until it returns or the process is killed; then the rescuer returns the job once the lease expires. `Run` returns after the last handler returned. Pass `ctx` to every call a handler makes.

## Rescuer and retention

Every worker process returns jobs whose lease expired (a crash, an OOM kill, a lost node) to pending every `RescueInterval` (30 s), or to dead when their attempts are used up. The lost attempt counts, so a job that kills its worker every time ends dead. Every worker deletes completed and cancelled jobs after `RetainCompleted` (7 d) and dead jobs after `RetainDead` (30 d), checked every `SweepInterval` (1 h). The table's row locks keep workers from doing the same work twice; there is no leader.

## Unknown kinds

A claimed job without a handler fails with "no handler for kind": it is retried with the default backoff and dies at its last attempt. That covers a producer rolled out before its worker; a kind nobody handles any more ends dead, visible in the admin list.

## Split deployments

Heavy queues can run on their own pods without a second artifact (P10): one image, two Deployments, the configuration decides the consumed queues.

```go
// JOB_QUEUES=generation on the GPU Deployment, JOB_QUEUES=mail on the API Deployment
queues := map[string]jobs.QueueOptions{}
for _, name := range strings.Split(configuration.JobQueues, ",") {
    queues[name] = queueOptions[name]
}
```

All pods use the service's database. Handlers may be registered everywhere; a worker only claims the queues it consumes.

## Running jobs without Run

`worker.RunDue(ctx)` claims and runs every runnable job synchronously until none is left and returns the number of attempts. It is for tests ([Testing](Testing.md)) and one-off commands. It fails while `Run` runs, when a claim or a finish write fails, and when one job ran `jobs.MaximumRunsPerJob` (100) times in one call, which is what a handler that snoozes without a delay does.
