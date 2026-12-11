// Package clocktest provides a deterministic fake of clock.Clock for tests.
//
// The fake starts at a fixed instant (Epoch) and moves only when Advance is
// called. Timers created through it fire exactly when the fake time reaches
// their deadline, never early, and never from a background goroutine.
package clocktest

import (
	"sync"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// Epoch is the fixed instant every Fake starts at.
var Epoch = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

var _ clock.Clock = (*Fake)(nil)

// Fake is a manually advanced clock.Clock. It is safe for concurrent use.
type Fake struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

// NewFake returns a Fake whose current time is Epoch.
func NewFake() *Fake {
	return &Fake{now: Epoch}
}

// Now returns the fake current time.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// NewTimer returns a timer that fires when the fake time reaches Now()+d.
// A timer with d <= 0 fires immediately.
func (f *Fake) NewTimer(d time.Duration) clock.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := &fakeTimer{
		fake:     f,
		deadline: f.now.Add(d),
		c:        make(chan time.Time, 1),
	}
	if d <= 0 {
		t.c <- f.now
		return t
	}
	f.timers = append(f.timers, t)
	return t
}

// Advance moves the fake time forward by d and fires every pending timer
// whose deadline is at or before the new time. It never blocks.
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
	kept := f.timers[:0]
	for _, t := range f.timers {
		if !f.now.Before(t.deadline) {
			t.c <- t.deadline
			continue
		}
		kept = append(kept, t)
	}
	for i := len(kept); i < len(f.timers); i++ {
		f.timers[i] = nil
	}
	f.timers = kept
}

// PendingTimers reports how many timers are armed and not yet fired or
// stopped. Tests use it to wait until code under test has armed a timer
// before calling Advance.
func (f *Fake) PendingTimers() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.timers)
}

type fakeTimer struct {
	fake     *Fake
	deadline time.Time
	c        chan time.Time
}

// C returns the channel the fire time is delivered on. It is buffered with
// size 1, so firing never blocks.
func (t *fakeTimer) C() <-chan time.Time {
	return t.c
}

// Stop removes the timer and reports whether it was still pending.
func (t *fakeTimer) Stop() bool {
	f := t.fake
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, p := range f.timers {
		if p == t {
			f.timers = append(f.timers[:i], f.timers[i+1:]...)
			return true
		}
	}
	return false
}
