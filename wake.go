package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DefaultWakePollInterval is the PollInterval of a queue whose worker has a WakeFeed: with
// notifications and the timer for the next run time doing the work, the poll is only the safety
// net for what a notification cannot report (J63).
const DefaultWakePollInterval = 30 * time.Second

// failedClaimRetry bounds the wait after a failed claim of a worker with a WakeFeed, so its long
// safety interval does not hold back the jobs that were already pending when the claim failed.
const failedClaimRetry = time.Second

// overdueRetry is the first wait after a claim cycle that left a due job behind; it doubles with
// every such cycle in a row (maximumOverdueDoublings times at most), bounded by failedClaimRetry.
const (
	overdueRetry            = 10 * time.Millisecond
	maximumOverdueDoublings = 7
)

// WakeFeed tells a worker that a queue may have new work before its PollInterval elapsed.
// A notification wakes the queue on every replica that consumes it: each claims, and a claim
// that leaves slots free reads the next run time too. A wake costs up to two round trips per
// replica (wakes during a claim are coalesced into one), where polling costs one claim per queue,
// replica and PollInterval. With N replicas and R spread-out enqueues per second that is up to
// 2·N·R round trips per second against N: a queue that receives many jobs a second on many
// replicas, and can wait for its pickup, is cheaper to poll (J63).
//
// postgresadapter.Listener implements it on PostgreSQL LISTEN/NOTIFY (J63). Run delivers to
// receiver until ctx is cancelled and then returns ctx's error; any other return is reported to
// the Observer as a failed OperationListen and leaves the queues on their PollInterval. A feed
// must call receiver.Resync after every (re)connect, the first one included: what was enqueued
// while it was not listening reached no Wake.
type WakeFeed interface {
	Run(ctx context.Context, receiver *WakeReceiver) error
}

// WakeReceiver is what a WakeFeed calls. Its functions are safe for concurrent use and return at
// once: a wake only marks the queue, and the queue's runner claims once for every wake that
// arrived since its last claim, so a burst of notifications costs one claim per cycle.
type WakeReceiver struct {
	// Wake marks queue as having a job that became pending; an empty queue wakes every queue,
	// a queue the worker does not consume is ignored.
	Wake func(queue string)
	// Resync reports a (re)connect: every queue claims once.
	Resync func()
	// Failed reports a failure of the feed's connection; it reaches the Observer as a failed
	// OperationListen.
	Failed func(err error)
}

// Wake says why a queue runner of Run looked for jobs; it is the Wake of an OperationClaim.
type Wake string

// The wakes of a queue runner.
const (
	WakeStart        Wake = "start"        // Run started
	WakeNotification Wake = "notification" // the WakeFeed reported a job of the queue
	WakeResync       Wake = "resync"       // the WakeFeed (re)connected
	WakeTimer        Wake = "timer"        // the run time of the earliest scheduled job came
	WakePoll         Wake = "poll"         // the PollInterval elapsed, the safety net
	WakeSlot         Wake = "slot"         // a running job of this worker finished
	WakeBacklog      Wake = "backlog"      // the last claim filled every free slot, more may wait
)

// runWakeFeed runs the feed and turns its calls into signals for the queue runners. A feed that
// stops before ctx is cancelled is reported, and the queues go on polling.
func (w *Worker) runWakeFeed(ctx context.Context, runners map[string]*queueRunner) error {
	receiver := &WakeReceiver{
		Wake: func(queue string) {
			if queue == "" {
				for _, runner := range runners {
					signal(runner.woken)
				}
				return
			}
			if runner, ok := runners[queue]; ok {
				signal(runner.woken)
			}
		},
		Resync: func() {
			w.observer.operationFinished(&Operation{Name: OperationListen})
			for _, runner := range runners {
				signal(runner.resynced)
			}
		},
		Failed: func(err error) {
			w.observer.operationFinished(&Operation{Name: OperationListen, Err: err})
		},
	}
	err := w.wakeFeed.Run(ctx, receiver)
	if ctx.Err() == nil {
		if err == nil {
			err = errors.New("returned without an error")
		}
		w.observer.operationFinished(&Operation{Name: OperationListen, Err: fmt.Errorf("jobs: the wake feed stopped, the queues poll: %w", err)})
	}
	return nil
}

// signal marks a buffered channel of one element; a mark already there absorbs this one.
func signal(marks chan struct{}) {
	select {
	case marks <- struct{}{}:
	default:
	}
}
