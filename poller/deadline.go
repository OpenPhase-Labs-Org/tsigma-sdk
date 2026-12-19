package poller

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// ErrBusy marks a collect skipped because something it shares with other
// collects, such as a capped number of connections to one host, stayed
// busy. A Collect whose error wraps ErrBusy is not a failure of its signal:
// the client logs it and sends the core no CollectFailure, so it counts
// toward none of the signal's errors or backoff. The mark is unchanged and
// the next collect starts on schedule.
var ErrBusy = errors.New("poller: busy")

// PauseDeadline stops the poll timeout of the collect ctx belongs to until
// the returned resume is called, so time spent waiting for a shared
// resource, such as a connection slot for a host, is not counted against
// the controller. Pauses nest: the deadline runs again when every resume
// has been called. resume may be called more than once; only the first
// call counts. Outside a collect, PauseDeadline does nothing.
func PauseDeadline(ctx context.Context) (resume func()) {
	d, ok := ctx.Value(deadlineKey{}).(*pausableDeadline)
	if !ok {
		return func() {}
	}
	d.pause()
	var once sync.Once
	return func() { once.Do(d.resume) }
}

type deadlineKey struct{}

// pausableDeadline cancels a collect's context with cause
// context.DeadlineExceeded once it has run for its timeout, not counting
// the time it was paused. It is timed on the injected clock.
type pausableDeadline struct {
	clk    clock.Clock
	cancel context.CancelCauseFunc

	mu        sync.Mutex
	remaining time.Duration
	started   time.Time
	timer     clock.Timer
	// disarmed is closed when the running timer is stopped, releasing its
	// watcher.
	disarmed chan struct{}
	paused   int
	done     bool
}

// startDeadline arms a deadline of timeout on clk that cancels with cancel.
func startDeadline(clk clock.Clock, timeout time.Duration, cancel context.CancelCauseFunc) *pausableDeadline {
	d := &pausableDeadline{clk: clk, cancel: cancel, remaining: timeout}
	d.mu.Lock()
	d.arm()
	d.mu.Unlock()
	return d
}

// arm starts a timer for what remains. The caller holds d.mu.
func (d *pausableDeadline) arm() {
	d.started = d.clk.Now()
	t, disarmed := d.clk.NewTimer(d.remaining), make(chan struct{})
	d.timer, d.disarmed = t, disarmed
	go func() {
		select {
		case <-t.C():
		case <-disarmed:
			return
		}
		d.mu.Lock()
		fire := !d.done && d.timer == t
		if fire {
			d.done = true
		}
		d.mu.Unlock()
		if fire {
			d.cancel(context.DeadlineExceeded)
		}
	}()
}

// disarm stops the running timer, if any, and releases its watcher. The
// caller holds d.mu.
func (d *pausableDeadline) disarm() {
	if d.timer == nil {
		return
	}
	d.timer.Stop()
	close(d.disarmed)
	d.timer, d.disarmed = nil, nil
}

func (d *pausableDeadline) pause() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.paused++
	if d.paused > 1 || d.done || d.timer == nil {
		return
	}
	d.remaining -= d.clk.Now().Sub(d.started)
	d.disarm()
}

func (d *pausableDeadline) resume() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.paused--
	if d.paused > 0 || d.done {
		return
	}
	if d.remaining <= 0 {
		d.done = true
		d.cancel(context.DeadlineExceeded)
		return
	}
	d.arm()
}

// stop ends the deadline when Collect returns first.
func (d *pausableDeadline) stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done = true
	d.disarm()
}
