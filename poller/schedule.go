package poller

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// signalState is one assigned signal. Its fields are guarded by Client.mu.
type signalState struct {
	// a is the assignment the next collect gets: the core's, or a copy of
	// it carrying the mark of the last successful collect.
	a *methodv1.Endpoint
	// fromCore is the last assignment the core sent for the signal.
	fromCore *methodv1.Endpoint
	// stop is closed when the signal is removed from the assignment.
	stop chan struct{}
	// collecting is true from the start of a collect until it returns.
	collecting bool
	// firesAt is when the armed timer of the signal fires.
	firesAt time.Time
	// rearm asks the signal's loop to re-arm its timer because its poll
	// interval shrank below the time left before it fires.
	rearm chan struct{}
}

// applyFull replaces the assignment with controllers. A signal already
// held keeps its schedule and takes the new assignment at its next collect,
// except that a poll interval shorter than the time left before that
// collect brings it forward (see upsertAllLocked).
func (c *Client) applyFull(ctx context.Context, controllers []*methodv1.Endpoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keep := make(map[string]bool, len(controllers))
	for _, a := range controllers {
		keep[a.GetDeviceId()] = true
	}
	for id := range c.signals {
		if !keep[id] {
			c.removeLocked(id)
		}
	}
	c.upsertAllLocked(ctx, controllers)
}

// applyChange applies an AssignmentChange.
func (c *Client) applyChange(ctx context.Context, upserted []*methodv1.Endpoint, removed []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.upsertAllLocked(ctx, upserted)
	for _, id := range removed {
		c.removeLocked(id)
	}
}

// upsertAllLocked updates the held signals in as and adds the new ones.
// A held signal whose new poll interval is shorter than the time left
// before its next collect has that collect brought forward to one new
// interval from now; a longer interval takes effect after the collect
// already armed, which is never dropped. The first collects of the new
// signals that share a poll interval are spread evenly across it: index i
// of n starts at i*interval/n, in the order as lists them, so the first of
// each interval starts at once.
// c.mu must be held.
func (c *Client) upsertAllLocked(ctx context.Context, as []*methodv1.Endpoint) {
	var added []*methodv1.Endpoint
	total := map[time.Duration]int{}
	for _, a := range as {
		if s, ok := c.signals[a.GetDeviceId()]; ok {
			s.a = a
			s.fromCore = a
			if s.rearm != nil && pollInterval(a) < s.firesAt.Sub(c.clock.Now()) {
				select {
				case s.rearm <- struct{}{}:
				default: // a re-arm is already pending; it reads s.a then
				}
			}
			continue
		}
		// Placeholder until it is started below, so a signal listed twice
		// is added once.
		c.signals[a.GetDeviceId()] = &signalState{a: a, fromCore: a}
		added = append(added, a)
		total[pollInterval(a)]++
	}
	index := map[time.Duration]int{}
	for _, a := range added {
		d := pollInterval(a)
		offset := d * time.Duration(index[d]) / time.Duration(total[d])
		index[d]++
		c.startLocked(ctx, c.signals[a.GetDeviceId()], offset)
	}
}

// startLocked starts the collect loop of s with its first collect offset
// after now. The first timer is armed, and an offset-zero collect started,
// before it returns, so the schedule does not depend on when the loop
// goroutine runs. c.mu must be held.
func (c *Client) startLocked(ctx context.Context, s *signalState, offset time.Duration) {
	s.stop = make(chan struct{})
	s.rearm = make(chan struct{}, 1)
	var timer clock.Timer
	if offset > 0 {
		timer = c.clock.NewTimer(offset)
		s.firesAt = c.clock.Now().Add(offset)
	} else {
		timer = c.fireLocked(ctx, s)
	}
	c.wg.Add(1)
	go c.signalLoop(ctx, s, timer)
}

// removeLocked stops collecting signal id. c.mu must be held.
func (c *Client) removeLocked(id string) {
	s, ok := c.signals[id]
	if !ok {
		return
	}
	close(s.stop)
	delete(c.signals, id)
}

// signalLoop collects s each time timer fires, re-arming it every poll
// interval, until the signal is removed or ctx ends.
func (c *Client) signalLoop(ctx context.Context, s *signalState, timer clock.Timer) {
	defer c.wg.Done()
	for {
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.stop:
			timer.Stop()
			return
		case <-s.rearm:
			c.mu.Lock()
			timer = c.rearmLocked(s, timer)
			c.mu.Unlock()
			continue
		case <-timer.C():
		}
		c.mu.Lock()
		timer = c.fireLocked(ctx, s)
		c.mu.Unlock()
	}
}

// rearmLocked replaces timer, the armed timer of s, with one firing a poll
// interval from now when that is sooner. It re-checks under c.mu, so a
// fire that came first, and armed the new interval itself, is left alone.
// c.mu must be held.
func (c *Client) rearmLocked(s *signalState, timer clock.Timer) clock.Timer {
	now := c.clock.Now()
	d := pollInterval(s.a)
	if d >= s.firesAt.Sub(now) {
		return timer
	}
	timer.Stop()
	s.firesAt = now.Add(d)
	return c.clock.NewTimer(d)
}

// fireLocked arms the timer for the next poll interval of s and starts a
// collect, unless the previous one is still running, in which case the
// interval is counted as skipped. The timer is armed before the collect
// starts. c.mu must be held.
func (c *Client) fireLocked(ctx context.Context, s *signalState) clock.Timer {
	a := s.a
	timer := c.clock.NewTimer(pollInterval(a))
	s.firesAt = c.clock.Now().Add(pollInterval(a))
	if s.collecting {
		c.skipped++
	} else {
		s.collecting = true
		c.wg.Add(1)
		go c.collect(ctx, s, a)
	}
	return timer
}

// pollInterval is the poll interval of a, or DefaultPollInterval when it
// carries no positive one.
func pollInterval(a *methodv1.Endpoint) time.Duration {
	if d := a.GetPollInterval().AsDuration(); d > 0 {
		return d
	}
	return DefaultPollInterval
}

// pollTimeout is the collect deadline of a: its poll_timeout, or
// DefaultPollTimeout when it carries no positive one.
func pollTimeout(a *methodv1.Endpoint) time.Duration {
	if d := a.GetPollTimeout().AsDuration(); d > 0 {
		return d
	}
	return DefaultPollTimeout
}

// collect runs one Collect on a worker slot and reports its mark, or a
// CollectFailure when it fails or its deadline passes.
func (c *Client) collect(ctx context.Context, s *signalState, a *methodv1.Endpoint) {
	defer c.wg.Done()

	select {
	case c.workers <- struct{}{}:
	case <-ctx.Done():
		c.doneCollecting(s)
		return
	}
	mark, err := c.collectWithDeadline(ctx, a)
	<-c.workers
	// Clear the flag before logging or reporting, so a fire that follows
	// the return of Collect starts the next collect rather than counting
	// the interval as skipped.
	c.doneCollecting(s)

	if err != nil {
		// A shutdown is not a failure of the signal.
		if ctx.Err() != nil {
			return
		}
		// Nor is a collect skipped while a shared resource stayed busy.
		if errors.Is(err, ErrBusy) {
			slog.Info("client: collect skipped", "signal_id", a.GetDeviceId(), "reason", err.Error())
			return
		}
		reason := err.Error()
		slog.Warn("client: collect failed", "signal_id", a.GetDeviceId(), "reason", reason)
		c.reportFailure(&methodv1.CollectFailure{
			DeviceId: a.GetDeviceId(),
			At:       timestamppb.New(c.clock.Now()),
			Reason:   reason,
		})
		return
	}
	if mark == nil {
		return
	}
	mark = capMark(mark, c.clock.Now())
	c.keepMark(ctx, s, a, mark)
	c.report(&methodv1.MarkReport{DeviceId: a.GetDeviceId(), Mark: mark})
}

// collectWithDeadline runs Collect under a deadline of pollTimeout(a),
// timed on the injected clock (decision 18): when the timer fires first
// the Collect's context is cancelled with cause context.DeadlineExceeded.
// Time the Collect spends paused (PauseDeadline) does not count.
// A failed Collect whose deadline fired returns that cause, whatever error
// the collector gave; a successful one keeps its mark, so collected data
// is never withheld. The timer is stopped when Collect returns first.
func (c *Client) collectWithDeadline(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	// Settings change only between collections.
	c.applying.RLock()
	defer c.applying.RUnlock()
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	d := startDeadline(c.clock, pollTimeout(a), cancel)
	cctx = context.WithValue(cctx, deadlineKey{}, d)

	mark, err := c.collector.Collect(cctx, a)
	d.stop()
	if err != nil {
		if cause := context.Cause(cctx); errors.Is(cause, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, cause
		}
	}
	return mark, err
}

// keepMark makes a copy of a carrying mark the assignment of the next
// collect of s, unless an assignment from the core replaced a while it was
// collected (the core's assignment wins) or ctx has ended. a itself is
// never changed.
func (c *Client) keepMark(ctx context.Context, s *signalState, a *methodv1.Endpoint, mark *methodv1.HighWaterMark) {
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.a != a {
		return
	}
	kept := proto.Clone(a).(*methodv1.Endpoint)
	kept.HighWaterMark = proto.Clone(mark).(*methodv1.HighWaterMark)
	s.a = kept
}

// capMark returns mark with a last event time after now replaced by now,
// so a controller clock running ahead cannot move the next collect past real
// time and skip the events logged once its clock is corrected (Python TSIGMA
// WATCHDOG 2.2; the core caps the marks it stores the same way). A mark
// needing no cap is returned as is; one that does is copied.
func capMark(mark *methodv1.HighWaterMark, now time.Time) *methodv1.HighWaterMark {
	ts := mark.GetLastEventTimestamp()
	if ts == nil || !ts.AsTime().After(now) {
		return mark
	}
	capped := proto.Clone(mark).(*methodv1.HighWaterMark)
	capped.LastEventTimestamp = timestamppb.New(now)
	return capped
}

// rejectMark resets signal id to the last assignment the core sent for
// it, so its next collect polls from the core's mark.
func (c *Client) rejectMark(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.signals[id]; ok {
		s.a = s.fromCore
	}
}

// doneCollecting marks s as no longer collecting.
func (c *Client) doneCollecting(s *signalState) {
	c.mu.Lock()
	s.collecting = false
	c.mu.Unlock()
}

// collectNow starts one collect of signal id outside its schedule
// (Contract ADR-0029), unless one is already running, which answers the
// request. An id the client does not collect is ignored. The schedule is
// unchanged.
func (c *Client) collectNow(ctx context.Context, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.signals[id]
	if !ok {
		slog.Debug("client: collect now for a signal not assigned", "signal_id", id)
		return
	}
	if s.collecting {
		return
	}
	s.collecting = true
	c.wg.Add(1)
	go c.collect(ctx, s, s.a)
}
