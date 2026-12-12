package poller

// ASSUMPTIONS:
// - The first connection attempt is made at once when Run starts. Every later attempt waits a backoff that starts at MinBackoff (also after a stream that had received a FullAssignment drops), doubles after each attempt that ends without a FullAssignment, caps at MaxBackoff, and goes back to MinBackoff once a FullAssignment arrives.
// - Zero MinBackoff and MaxBackoff mean the defaults, 1s and 30s.
// - Each assigned signal is collected at once when it is assigned (by FullAssignment or by an AssignmentChange upsert) and then every poll_interval, timed by Options.Clock.
// - Collect is called with a context that ends when Run's context ends.
// - A failed Collect produces no MarkReport, and the signal is collected again at its next interval.
// - Run returns nil, or an error wrapping context.Canceled, when its context is cancelled.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

var errTestCollect = errors.New("client test: collect failed")

func TestClientTokenAndHello(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "first Hello", func() bool { return core.helloCount() == 1 })

	auths := core.authorizations()
	want := "Bearer " + testToken
	if len(auths) == 0 || auths[0] != want {
		t.Fatalf("authorization metadata = %q, want first to be %q", auths, want)
	}
	if n := core.notHelloCount(); n != 0 {
		t.Fatalf("%d stream(s) began with something other than Hello", n)
	}
	if held := core.helloList()[0].GetHeldMarks(); len(held) != 0 {
		t.Fatalf("first Hello carried %d held mark(s), want none", len(held))
	}
}

func TestClientTracksAssignment(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", time.Hour), testAssignment("s2", time.Hour))
	waitForAssignment(t, run.client, "s1", "s2")

	core.sendChange(t, []*methodv1.Endpoint{testAssignment("s3", time.Hour)}, "s1")
	waitForAssignment(t, run.client, "s2", "s3")
}

func TestClientReportsMark(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", time.Hour))

	waitFor(t, "a MarkReport", func() bool { return len(core.markReports()) >= 1 })
	r := core.markReports()[0]
	if r.GetDeviceId() != "s1" {
		t.Fatalf("MarkReport signal = %q, want %q", r.GetDeviceId(), "s1")
	}
	if got := r.GetMark().GetLastFilename(); got != "s1-1" {
		t.Fatalf("MarkReport mark last_filename = %q, want %q (the collector's mark, unchanged)", got, "s1-1")
	}
	if n := coll.callCount("s1"); n != 1 {
		t.Fatalf("collector called %d time(s) for s1, want 1", n)
	}
}

func TestClientNoReportOnFailure(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	coll.setErr("s1", errTestCollect)
	startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", 10*time.Second))
	// The failure is reported after the collect is marked done, so the next interval collects again.
	waitFor(t, "the failing collect's CollectFailure", func() bool { return len(core.pollFailures()) == 1 })

	coll.setErr("s1", nil)
	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "a MarkReport", func() bool { return len(core.markReports()) >= 1 })

	// One sender sends reports in order, so a report from the failed first call would come first.
	if got := core.markReports()[0].GetMark().GetLastFilename(); got != "s1-2" {
		t.Fatalf("first MarkReport mark = %q, want %q (the failed collect must not be reported)", got, "s1-2")
	}
}

func TestClientHoldsMarksOffline(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", 10*time.Second))
	waitFor(t, "first MarkReport", func() bool { return len(core.markReports()) == 1 })

	core.setRefuse(true)
	core.drop(t)

	// Both the poll timer and the backoff timer are armed; t=10s fires both. The reconnect is refused.
	advanceWhenPending(t, clk, 2, 10*time.Second)
	waitFor(t, "second collect while disconnected", func() bool { return coll.returnedCount("s1") == 2 })

	if got := sortedAssignment(run.client); len(got) != 1 || got[0] != "s1" {
		t.Fatalf("assignment while disconnected = %v, want [s1]", got)
	}
	if n := len(core.markReports()); n != 1 {
		t.Fatalf("core received %d MarkReport(s), want 1 (the core was unreachable)", n)
	}

	core.setRefuse(false)
	advanceUntil(t, clk, 500*time.Millisecond, "reconnect Hello", func() bool { return core.helloCount() == 2 })

	held := marksFor(core.helloList()[1].GetHeldMarks(), "s1")
	if len(held) != 1 {
		t.Fatalf("reconnect Hello held %d mark(s) for s1, want 1", len(held))
	}
	if got := held[0].GetMark().GetLastFilename(); got != "s1-2" {
		t.Fatalf("held mark = %q, want %q", got, "s1-2")
	}
}

func TestClientClearsHeldMarks(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))

	coll.block()
	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", time.Hour))
	waitFor(t, "collect in flight", func() bool { return coll.inFlightCount() == 1 })

	core.setRefuse(true)
	core.drop(t)
	advanceUntil(t, clk, time.Second, "a refused reconnect", func() bool { return core.attemptCount() >= 2 })

	// The collect finishes while the core is unreachable, so its mark is held.
	coll.unblock()
	waitFor(t, "the collect to return", func() bool { return coll.returnedCount("s1") == 1 })

	core.setRefuse(false)
	advanceUntil(t, clk, time.Second, "second Hello", func() bool { return core.helloCount() == 2 })
	assertHeldMark(t, core.helloList()[1], "s1", "s1-1")

	// The stream drops before any FullAssignment, so the marks are still held.
	core.drop(t)
	advanceUntil(t, clk, time.Second, "third Hello", func() bool { return core.helloCount() == 3 })
	assertHeldMark(t, core.helloList()[2], "s1", "s1-1")

	// Now a FullAssignment arrives, so the held marks are cleared.
	coll.block()
	core.sendFull(t, testAssignment("s1", time.Hour), testAssignment("s2", time.Hour))
	waitForAssignment(t, run.client, "s1", "s2")
	core.drop(t)
	advanceUntil(t, clk, time.Second, "fourth Hello", func() bool { return core.helloCount() == 4 })
	if held := core.helloList()[3].GetHeldMarks(); len(held) != 0 {
		t.Fatalf("Hello after a FullAssignment held %d mark(s), want none", len(held))
	}
}

func assertHeldMark(t *testing.T, hello *methodv1.Hello, id, lastFilename string) {
	t.Helper()
	held := marksFor(hello.GetHeldMarks(), id)
	if len(held) != 1 {
		t.Fatalf("Hello held %d mark(s) for %s, want 1", len(held), id)
	}
	if got := held[0].GetMark().GetLastFilename(); got != lastFilename {
		t.Fatalf("held mark for %s = %q, want %q", id, got, lastFilename)
	}
}

func TestClientBackoff(t *testing.T) {
	tests := []struct {
		name  string
		min   time.Duration
		max   time.Duration
		waits []time.Duration
	}{
		{
			name: "defaults start at 1s and cap at 30s",
			waits: []time.Duration{
				1 * time.Second,
				2 * time.Second,
				4 * time.Second,
				8 * time.Second,
				16 * time.Second,
				30 * time.Second,
				30 * time.Second,
			},
		},
		{
			name: "options override the defaults",
			min:  100 * time.Millisecond,
			max:  400 * time.Millisecond,
			waits: []time.Duration{
				100 * time.Millisecond,
				200 * time.Millisecond,
				400 * time.Millisecond,
				400 * time.Millisecond,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			core := newFakeCore(t)
			coll := newFakeCollector()
			clk := clocktest.NewFake()
			core.setRefuse(true)
			opts := testClientOptions(core, coll, clk)
			opts.MinBackoff = tc.min
			opts.MaxBackoff = tc.max
			startTestClient(t, opts)

			waitFor(t, "first attempt at once", func() bool { return core.attemptCount() == 1 })
			for i, w := range tc.waits {
				attempt := i + 1
				next := attempt + 1
				early := w - time.Millisecond

				advanceWhenPending(t, clk, 1, early)
				settle()
				if got := core.attemptCount(); got != attempt {
					t.Fatalf("after %v of a %v backoff: %d attempt(s), want %d (reconnected early)", early, w, got, attempt)
				}
				clk.Advance(time.Millisecond)
				waitFor(t, fmt.Sprintf("attempt %d after %v", next, w), func() bool {
					return core.attemptCount() == next
				})
			}
		})
	}
}

func TestClientBackoffResets(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	core.setRefuse(true)
	startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "attempt 1", func() bool { return core.attemptCount() == 1 })
	advanceWhenPending(t, clk, 1, time.Second)
	waitFor(t, "attempt 2", func() bool { return core.attemptCount() == 2 })
	advanceWhenPending(t, clk, 1, 2*time.Second)
	waitFor(t, "attempt 3", func() bool { return core.attemptCount() == 3 })

	core.setRefuse(false)
	advanceWhenPending(t, clk, 1, 4*time.Second)
	waitFor(t, "Hello on attempt 4", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", time.Hour))
	waitFor(t, "MarkReport after FullAssignment", func() bool { return len(core.markReports()) == 1 })
	waitFor(t, "poll timer armed", func() bool { return clk.PendingTimers() >= 1 })

	core.drop(t)
	early := time.Second - time.Millisecond
	advanceWhenPending(t, clk, 2, early)
	settle()
	if got := core.attemptCount(); got != 4 {
		t.Fatalf("after %v: %d attempt(s), want 4 (backoff should be back to 1s, not earlier)", early, got)
	}
	clk.Advance(time.Millisecond)
	waitFor(t, "reconnect after 1s", func() bool { return core.attemptCount() == 5 })
}

func TestClientRemoveAndAdd(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))

	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", 10*time.Second))
	waitFor(t, "s1 collected", func() bool { return coll.callCount("s1") == 1 })

	// Added: collected at once, with no clock advance.
	core.sendChange(t, []*methodv1.Endpoint{testAssignment("s2", 10*time.Second)})
	waitFor(t, "s2 collected at once", func() bool { return coll.callCount("s2") == 1 })

	// Removed: no longer collected.
	core.sendChange(t, nil, "s1")
	waitForAssignment(t, run.client, "s2")
	advanceUntil(t, clk, 10*time.Second, "s2 collected again", func() bool { return coll.callCount("s2") >= 2 })
	settle()
	if n := coll.callCount("s1"); n != 1 {
		t.Fatalf("removed signal s1 collected %d time(s), want 1", n)
	}
}

func TestClientShutdown(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))

	coll.block()
	waitFor(t, "Hello", func() bool { return core.helloCount() == 1 })
	core.sendFull(t, testAssignment("s1", 10*time.Second))
	waitFor(t, "collect in flight", func() bool { return coll.inFlightCount() == 1 })

	if err := run.stop(t); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want nil or context.Canceled", err)
	}
	waitFor(t, "stream closed", func() bool { return !core.hasSession() })
	if n := coll.inFlightCount(); n != 0 {
		t.Fatalf("%d collect(s) still in flight after Run returned, want 0", n)
	}
	if n := coll.maxInFlightCount(); n != 1 {
		t.Fatalf("max collects in flight = %d, want 1", n)
	}

	clk.Advance(time.Hour)
	settle()
	if n := coll.callCount("s1"); n != 1 {
		t.Fatalf("collector called %d time(s) after shutdown, want 1", n)
	}
}
