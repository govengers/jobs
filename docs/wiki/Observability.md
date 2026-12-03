# Observability

The library never logs (LIB-003). Four adapters connect it to the govengers stack.

## Wide events

```go
wideEvents, err := wideeventadapter.NewMiddleware(&wideeventadapter.Options{Emitter: emitter})
worker, err := jobs.NewWorker(&jobs.WorkerOptions{..., Middleware: []jobs.Middleware{wideEvents}})
```

Every attempt emits one event named `job.<queue>` (LOG-001) with `job.id`, `job.queue`, `job.kind`, `job.attempt`, `job.maximum_attempts`, the outcome and the error. The event is in the handler's context: services and repositories add to it with `wideevent.FromContext(ctx)` exactly as in a request. A snooze is a success with `job.snoozed`; a permanent failure sets `job.permanent`; a cancelled context records `job.cancel_cause`. A handler panic is recorded and returned as the attempt's error. Put the middleware first, so its event covers the other middleware.

In a worker the event is emitted once the outcome is stored, with `job.result` (the result the metrics count) and `job.finish_error` when the write failed: an attempt whose outcome was not stored (`fenced`, `finish_failed`, `lease_lost`) is a failure even when its handler succeeded. Your own middleware can do the same with `jobs.OnResult(ctx, func(result jobs.Result, writeError error))`.

## Metrics

```go
jobMetrics, err := prometheusadapter.New(&prometheusadapter.Options{
    Registerer:  registry,          // main's own registry (MET-002)
    Namespace:   "billing",         // the service name
    DepthSource: jobStore,          // optional: queue depth at scrape time
    Queues:      []string{"mail"},  // reported with zeros when empty
})
worker, err := jobs.NewWorker(&jobs.WorkerOptions{..., Observer: jobMetrics})
```

| Metric | Labels |
|--------|--------|
| `<ns>_jobs_attempts_total` | queue, kind, result (`completed`, `retried`, `snoozed`, `dead`, `cancelled`, `released`, `lease_lost`, `fenced`, `finish_failed`) |
| `<ns>_jobs_attempt_duration_seconds` | queue, kind |
| `<ns>_jobs_operations_total` | operation (`claim`, `extend_leases`, `finish`, `progress`, `rescue`, `sweep`, `schedules`, `listen`, `next_run`), outcome |
| `<ns>_jobs_wakes_total` | queue, wake (`start`, `notification`, `resync`, `timer`, `poll`, `slot`, `backlog`): claims of a running worker by what woke the queue |
| `<ns>_jobs_claimed_total` | queue, wake: the jobs those claims found |
| `<ns>_jobs_operation_duration_seconds` | operation |
| `<ns>_jobs_pending`, `_scheduled`, `_running`, `_oldest_pending_age_seconds` | queue |
| `<ns>_jobs_depth_errors_total` | |

The result is what the store wrote, not what the handler asked for: a cancel request that arrived after the last heartbeat turns a retry into `cancelled`, a lease that expired first gives `fenced`, a failed write `finish_failed` (the job stays running until the rescuer returns it). `jobs.Outcome.Err` joins the handler's error with the write's error.

The depth gauges are read from the table at scrape time. They describe the shared table, not the scraped pod, so every replica reports the same value: **aggregate them with `max`, never `sum`**.

```promql
max by (queue) (billing_jobs_oldest_pending_age_seconds) > 300          # a queue is stuck
sum by (queue) (rate(billing_jobs_attempts_total{result="dead"}[15m])) > 0  # jobs are dying
```

A failed depth query skips the gauges and counts `depth_errors_total`; the rest of the scrape still works.

With the [wake on enqueue](Worker.md#wake-on-enqueue) the notifications should find the work and the safety poll only confirm an empty queue. `listen` counts the listener's (re)connects (success) and lost or refused connections (failure).

```promql
sum by (queue) (rate(billing_jobs_claimed_total{wake="poll"}[1h])) > 0        # jobs that no notification announced
sum(rate(billing_jobs_operations_total{operation="listen",outcome="failure"}[15m])) > 0  # the listener loses its connection
```

## Tracing

```go
jobSpans, err := oteladapter.NewMiddleware(&oteladapter.Options{TracerProvider: provider.TracerProvider()}) // govengers/telemetry/tracing
store, err := postgresadapter.New(&postgresadapter.Options{..., Propagators: []jobs.Propagator{oteladapter.NewPropagator()}})
worker, err := jobs.NewWorker(&jobs.WorkerOptions{
    ...,
    Middleware:  []jobs.Middleware{jobEvents, jobSpans}, // the wide event first, the span inside it
    Propagators: []jobs.Propagator{oteladapter.NewPropagator()},
})
```

The propagator writes `traceparent` and `tracestate` into the job's headers at enqueue and restores them before the handler runs; a job enqueued outside a trace starts its own. The middleware opens one span per attempt named `job.<queue>`, kind consumer, with `messaging.system` (`govengers_jobs`), `messaging.operation.type` (`process`), `messaging.destination.name` (the queue), `messaging.message.id` (the job ID), `job.kind`, `job.attempt` and `job.maximum_attempts`. A failure records the error and sets the status to error, with `job.permanent`; a snooze sets `job.snoozed` and is no error. In a worker the span ends when the outcome is stored, with `job.result`; an outcome that was not stored (`fenced`, `finish_failed`, `lease_lost`) is an error.

It writes `trace.id` and `trace.span_id` onto the attempt's wide event, the same fields `telemetry/tracing.RecordTraceID` writes on a request's event, so put it after `wideeventadapter`. The package depends on the OpenTelemetry API only; a service that does not import it does not need OpenTelemetry (`go mod why -m go.opentelemetry.io/otel` says so).

## Identity

`authadapter.Identity()` stores the JSON snapshot of `auth.IdentityFrom(ctx)` in the job's `auth.identity` header and restores it with `auth.WithIdentity` before the handler runs. A job a user started runs and audits as that user. The snapshot is taken at enqueue time: a role revoked afterwards still applies to the job, so a handler that must honor revocations checks the user again. Configure it on the store and on the worker.

## Your own Observer

`jobs.Observer` has two methods, `AttemptFinished(*jobs.Outcome)` and `OperationFinished(*jobs.Operation)`, called from several goroutines. Implement it to feed another metrics system, or wrap `prometheusadapter.Metrics` to add your own reactions. The interface may gain methods in minor versions, so an implementation outside this module should expect that.
