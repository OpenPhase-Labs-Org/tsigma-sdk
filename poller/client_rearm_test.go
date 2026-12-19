package poller

import (
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

// rmStart assigns s1 polled every interval and returns once its first
// collect, which starts at once, has run.
func rmStart(t *testing.T, interval time.Duration) (*fakeCore, *fakeCollector, *clocktest.Fake, *testRun) {
	t.Helper()
	core, coll, clk, run := failureStart(t)
	core.sendFull(t, testAssignment("s1", interval))
	waitForAssignment(t, run.client, "s1")
	waitFor(t, "the first collect", func() bool { return coll.callCount("s1") == 1 })
	return core, coll, clk, run
}

// rmChange sends s1's new interval and waits until the client holds it.
func rmChange(t *testing.T, core *fakeCore, run *testRun, interval time.Duration) {
	t.Helper()
	core.sendChange(t, []*methodv1.Endpoint{testAssignment("s1", interval)})
	waitFor(t, "the new interval applied", func() bool {
		run.client.mu.Lock()
		defer run.client.mu.Unlock()
		s, ok := run.client.signals["s1"]
		return ok && pollInterval(s.a) == interval
	})
}

// rmNextCollect advances the clock by skip, failing if s1's collect number
// n started meanwhile, then in steps of a second until it starts, and
// returns the clock time it started at.
func rmNextCollect(t *testing.T, clk *clocktest.Fake, coll *fakeCollector, n int, skip time.Duration) time.Time {
	t.Helper()
	if skip > 0 {
		clk.Advance(skip)
		settle()
		if coll.callCount("s1") >= n {
			t.Fatalf("collect %d started within %v", n, skip)
		}
	}
	advanceUntil(t, clk, time.Second, "collect", func() bool { return coll.callCount("s1") >= n })
	return clk.Now()
}

// A shorter interval brings the next collect forward to one new interval
// from the change, instead of waiting for the timer armed at the old one.
func TestShorterIntervalFiresBeforeTheOldTimer(t *testing.T) {
	core, coll, clk, run := rmStart(t, 300*time.Second)
	start := clk.Now()
	clk.Advance(10 * time.Second)
	rmChange(t, core, run, 60*time.Second)
	at := rmNextCollect(t, clk, coll, 2, 0)
	if got := at.Sub(start); got < 70*time.Second || got > 71*time.Second {
		t.Fatalf("second collect %v after the first, want 70s (10s + the new 60s), not the old 300s", got)
	}
	at3 := rmNextCollect(t, clk, coll, 3, 0)
	if got := at3.Sub(at); got < 60*time.Second || got > 61*time.Second {
		t.Fatalf("third collect %v after the second, want the new 60s", got)
	}
}

// A shorter interval that is still longer than the time left keeps the
// collect already armed.
func TestShorterIntervalKeepsASoonerCollect(t *testing.T) {
	core, coll, clk, run := rmStart(t, 300*time.Second)
	start := clk.Now()
	clk.Advance(280 * time.Second)
	rmChange(t, core, run, 60*time.Second)
	at := rmNextCollect(t, clk, coll, 2, 0)
	if got := at.Sub(start); got < 300*time.Second || got > 301*time.Second {
		t.Fatalf("second collect %v after the first, want the armed 300s (20s were left, under the new 60s)", got)
	}
}

// A longer interval never drops the collect already armed: it runs at the
// old interval, and the one after it waits the new one.
func TestLongerIntervalKeepsThePendingCollect(t *testing.T) {
	core, coll, clk, run := rmStart(t, 60*time.Second)
	start := clk.Now()
	clk.Advance(10 * time.Second)
	rmChange(t, core, run, 600*time.Second)
	at := rmNextCollect(t, clk, coll, 2, 0)
	if got := at.Sub(start); got < 60*time.Second || got > 61*time.Second {
		t.Fatalf("second collect %v after the first, want the pending 60s", got)
	}
	at3 := rmNextCollect(t, clk, coll, 3, 590*time.Second)
	if got := at3.Sub(at); got < 600*time.Second || got > 601*time.Second {
		t.Fatalf("third collect %v after the second, want the new 600s", got)
	}
}
