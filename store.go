package jobs

import (
	"context"
	"time"
)

// Store persists jobs for the Worker; postgresadapter.Store implements it. Every write after
// a claim is fenced by the claim's Lease. All times are the database's. The interface may gain
// methods in minor versions, so an implementation outside this module should expect that.
type Store interface {
	// Claim leases up to request.Limit runnable jobs of request.Queue, oldest run time first.
	// Claiming releases a job's unique key.
	Claim(ctx context.Context, request *ClaimRequest) ([]*Claim, error)
	// ExtendLeases extends the given leases by duration and returns those still held.
	ExtendLeases(ctx context.Context, leases []Lease, duration time.Duration) ([]HeldLease, error)
	// Finish applies finish if its lease is still held and returns the status the job now has:
	// a pending result of a job whose cancellation was requested is stored as cancelled. An
	// empty status means the lease was no longer held and nothing was written.
	Finish(ctx context.Context, finish *Finish) (Status, error)
	// WriteProgress stores progress on the job of lease if the lease is still held, and reports
	// whether it did (J54). The message is valid UTF-8 without NUL (ReportProgress ensures it).
	WriteProgress(ctx context.Context, lease Lease, progress Progress) (bool, error)
	// Rescue returns up to limit running jobs whose lease expired to pending, or to dead when
	// their attempts are used up; the lost attempt counts. It returns how many it moved.
	Rescue(ctx context.Context, limit int) (int, error)
	// Sweep deletes up to request.Limit finished jobs older than their retention and returns
	// how many it deleted.
	Sweep(ctx context.Context, request *SweepRequest) (int, error)
	// EnqueueDueSchedule registers the schedule unless it has a row and, when it is due and no
	// other worker holds its row, enqueues its job and advances it, in one transaction. It
	// reports whether it enqueued. A row another worker holds is skipped, never waited for;
	// errors name the schedule. It calls the schedule's Next once and returns a panic of Next as
	// the schedule's error.
	EnqueueDueSchedule(ctx context.Context, schedule Schedule) (bool, error)
	// NextRun reports, in the database's time, whether a pending job of queue is due already
	// and how long until the earliest pending job whose run time is still in the future. A
	// worker with a WakeFeed arms its timer with it after a claim that left slots free (J63).
	NextRun(ctx context.Context, queue string) (NextRun, error)
}

// NextRun is what Store.NextRun reports about the pending jobs of a queue.
type NextRun struct {
	// Due is true when a pending job's run time has come: the claim before ran an instant
	// before it, or another transaction holds its row.
	Due bool
	// Scheduled is true when a pending job has a run time in the future, Until from now.
	Scheduled bool
	Until     time.Duration
}

// ClaimRequest asks the store for runnable jobs of one queue.
type ClaimRequest struct {
	Queue         string
	Limit         int
	LeaseDuration time.Duration
	Worker        string // recorded with the job for diagnostics
}

// HeldLease is a lease ExtendLeases extended.
type HeldLease struct {
	Lease Lease
	// CancelRequested means the job was cancelled while it runs; the worker cancels the handler.
	CancelRequested bool
}

// SweepRequest asks the store to delete finished jobs.
type SweepRequest struct {
	RetainCompleted time.Duration // completed and cancelled jobs are kept this long after they finished
	RetainDead      time.Duration // dead jobs are kept this long after they died
	Limit           int
}

// QueueDepth is the backlog of one queue at one moment, read at scrape time for metrics
// (postgresadapter.Store.QueueDepths). It describes the shared table, not one worker.
type QueueDepth struct {
	Queue            string
	Pending          int           // runnable now
	Scheduled        int           // pending with a run time in the future: retries, snoozes, RunAt
	Running          int           // leased by any worker
	OldestPendingAge time.Duration // how long the oldest runnable job has waited; zero without one
}
