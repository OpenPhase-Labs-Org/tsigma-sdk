package poller

// ASSUMPTIONS:
// - fakeCore.mu is a sync.Mutex (or RWMutex) guarding fakeCore.failures, as the brief states.
// - The client connects and sends Hello on start, so hasSession() turns true without any send.
// - After drop(t) with setRefuse(true), hasSession() reports false until a later stream sends Hello.
// - The client keeps its assignment and keeps polling while the stream is down.
// - A collect released by unblock() returns nil when no error was set for the signal.
// - (*testRun).stop returns nil on a clean shutdown.
// - The fake clock fires a timer once Advance moves the clock to or past its deadline.
// - The deadline timer is created before Collect is called, so it is pending once inFlightCount is 1.

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
)

// pollFailures returns a copy of every PollFailure the fake core received, in arrival order.
func (c *fakeCore) pollFailures() []*methodv1.CollectFailure {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.failures)
}

// failureFor returns the failures in fs for one signal, in order.
func failureFor(fs []*methodv1.CollectFailure, id string) []*methodv1.CollectFailure {
	var out []*methodv1.CollectFailure
	for _, f := range fs {
		if f.GetDeviceId() == id {
			out = append(out, f)
		}
	}
	return out
}

// failureAssignment builds a test assignment and, when fields is non-nil, sets its config Struct.
func failureAssignment(t *testing.T, id string, interval time.Duration, fields map[string]any) *methodv1.Endpoint {
	t.Helper()
	a := testAssignment(id, interval)
	if fields != nil {
		cfg, err := structpb.NewStruct(fields)
		if err != nil {
			t.Fatalf("structpb.NewStruct(%v): %v", fields, err)
		}
		a.Config = cfg
	}
	return a
}

// failureStart starts a client against a fresh fake core and waits for its session.
func failureStart(t *testing.T) (*fakeCore, *fakeCollector, *clocktest.Fake, *testRun) {
	t.Helper()
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	run := startTestClient(t, testClientOptions(core, coll, clk))
	t.Cleanup(func() {
		coll.unblock()
		if err := run.stop(t); err != nil {
			t.Errorf("stop: unexpected error %v", err)
		}
	})
	waitFor(t, "client session", core.hasSession)
	return core, coll, clk, run
}

// pollTimeoutAssignment is testAssignment(id, interval) with PollTimeout set to pt (nil leaves it
// unset).
func pollTimeoutAssignment(id string, interval time.Duration, pt *durationpb.Duration) *methodv1.Endpoint {
	a := testAssignment(id, interval)
	a.PollTimeout = pt
	return a
}

// failureCheckDeadline assigns s1 with the given poll timeout (nil leaves it unset), blocks its
// collect, and checks that no failure arrives within quiet of the collect starting, and that a
// deadline failure arrives no later than limit after it.
func failureCheckDeadline(t *testing.T, pollTimeout *durationpb.Duration, quiet, limit time.Duration) {
	t.Helper()
	core, coll, clk, run := failureStart(t)
	coll.block()
	core.sendFull(t, pollTimeoutAssignment("s1", time.Minute, pollTimeout))
	waitForAssignment(t, run.client, "s1")

	advanceUntil(t, clk, time.Second, "s1 collect in flight", func() bool { return coll.inFlightCount() == 1 })
	start := clk.Now()

	clk.Advance(quiet)
	settle()
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Fatalf("after %v of a blocked collect: got %d poll failures %v, want none before the deadline", quiet, len(fs), fs)
	}
	if n := coll.inFlightCount(); n != 1 {
		t.Fatalf("after %v of a blocked collect: inFlightCount = %d, want 1 (collect cancelled before its deadline)", quiet, n)
	}

	advanceUntil(t, clk, time.Second, "deadline poll failure", func() bool { return len(core.pollFailures()) > 0 })
	if elapsed := clk.Now().Sub(start); elapsed > limit {
		t.Fatalf("deadline failure arrived %v after the collect started, want at most %v", elapsed, limit)
	}

	fs := failureFor(core.pollFailures(), "s1")
	if len(fs) == 0 {
		t.Fatalf("poll failures %v: none for s1", core.pollFailures())
	}
	f := fs[0]
	if got, want := f.GetReason(), context.DeadlineExceeded.Error(); got != want {
		t.Errorf("deadline failure reason = %q, want %q", got, want)
	}
	if f.GetAt() == nil {
		t.Errorf("deadline failure has no at timestamp")
	}
	if n := len(marksFor(core.markReports(), "s1")); n != 0 {
		t.Errorf("got %d MarkReports for s1 after a timed-out collect, want 0", n)
	}
}

// A failed Collect sends a PollFailure carrying the signal, the method, the clock time and the
// error text, and sends no MarkReport.
func TestClientReportsFailure(t *testing.T) {
	core, coll, clk, run := failureStart(t)
	coll.setErr("s1", errTestCollect)
	core.sendFull(t, testAssignment("s1", 20*time.Second))
	waitForAssignment(t, run.client, "s1")

	before := clk.Now()
	advanceUntil(t, clk, time.Second, "s1 collect returned", func() bool { return coll.returnedCount("s1") >= 1 })
	waitFor(t, "s1 poll failure", func() bool { return len(core.pollFailures()) >= 1 })
	settle()

	fs := core.pollFailures()
	if len(fs) != 1 {
		t.Fatalf("got %d poll failures %v, want exactly 1 for one failed collect", len(fs), fs)
	}
	f := fs[0]
	if got := f.GetDeviceId(); got != "s1" {
		t.Errorf("failure signal_id = %q, want %q", got, "s1")
	}
	if got, want := f.GetReason(), errTestCollect.Error(); got != want {
		t.Errorf("failure reason = %q, want the collect error text %q", got, want)
	}
	if f.GetAt() == nil {
		t.Fatalf("failure has no at timestamp")
	}
	at := f.GetAt().AsTime()
	if at.Before(before) || at.After(clk.Now()) {
		t.Errorf("failure at = %v, want the clock time of the failure, within [%v, %v]", at, before, clk.Now())
	}
	if n := len(marksFor(core.markReports(), "s1")); n != 0 {
		t.Errorf("got %d MarkReports for s1 after a failed collect, want 0", n)
	}
}

// The client's own default poll timeout is 10 s.
func TestClientDefaultPollTimeout(t *testing.T) {
	if DefaultPollTimeout != 10*time.Second {
		t.Fatalf("DefaultPollTimeout = %v, want %v", DefaultPollTimeout, 10*time.Second)
	}
}

// With no config the collect is cancelled at DefaultPollTimeout and reported as a deadline.
func TestClientTimeoutDefault(t *testing.T) {
	failureCheckDeadline(t, nil, DefaultPollTimeout-2*time.Second, DefaultPollTimeout+2*time.Second)
}

// The endpoint's poll_timeout overrides the default, both shorter and longer.
func TestClientTimeoutOverride(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration
	}{
		{name: "shorter", timeout: 5 * time.Second},
		{name: "longer", timeout: 20 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failureCheckDeadline(t, durationpb.New(tc.timeout), tc.timeout-2*time.Second, tc.timeout+2*time.Second)
		})
	}
}

// An unset, zero or negative poll_timeout falls back to DefaultPollTimeout.
func TestClientTimeoutFallback(t *testing.T) {
	cases := []struct {
		name  string
		value *durationpb.Duration
	}{
		{name: "unset", value: nil},
		{name: "zero", value: durationpb.New(0)},
		{name: "negative", value: durationpb.New(-5 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failureCheckDeadline(t, tc.value, DefaultPollTimeout-2*time.Second, DefaultPollTimeout+2*time.Second)
		})
	}
}

// When Collect returns before the deadline the deadline timer is stopped, and passing the
// deadline later reports nothing.
func TestClientDeadlineStopped(t *testing.T) {
	core, coll, clk, run := failureStart(t)
	coll.block()
	core.sendFull(t, testAssignment("s1", time.Minute))
	waitForAssignment(t, run.client, "s1")

	advanceUntil(t, clk, time.Second, "s1 collect in flight", func() bool { return coll.inFlightCount() == 1 })
	settle()
	pendingInFlight := clk.PendingTimers()

	coll.unblock()
	waitFor(t, "s1 collect returned", func() bool { return coll.returnedCount("s1") >= 1 })
	settle()
	if got := clk.PendingTimers(); got >= pendingInFlight {
		t.Errorf("PendingTimers after the collect returned = %d, want fewer than %d (deadline timer not stopped)", got, pendingInFlight)
	}

	clk.Advance(DefaultPollTimeout + time.Second)
	settle()
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Errorf("got %d poll failures %v after a successful collect passed its deadline, want none", len(fs), fs)
	}
}

// A failed signal is still polled at its next interval, and that failure is reported too.
func TestClientFailureRepolls(t *testing.T) {
	core, coll, clk, run := failureStart(t)
	coll.setErr("s1", errTestCollect)
	core.sendFull(t, testAssignment("s1", 20*time.Second))
	waitForAssignment(t, run.client, "s1")

	advanceUntil(t, clk, time.Second, "first s1 collect", func() bool { return coll.callCount("s1") >= 1 })
	waitFor(t, "first poll failure", func() bool { return len(core.pollFailures()) >= 1 })

	advanceUntil(t, clk, time.Second, "second s1 collect", func() bool { return coll.callCount("s1") >= 2 })
	waitFor(t, "second poll failure", func() bool { return len(failureFor(core.pollFailures(), "s1")) >= 2 })

	for i, f := range failureFor(core.pollFailures(), "s1") {
		if got, want := f.GetReason(), errTestCollect.Error(); got != want {
			t.Errorf("failure %d reason = %q, want %q", i, got, want)
		}
	}
}

// While the stream is down only the latest failure per signal is held, and it is sent once the
// next FullAssignment arrives, not before.
func TestClientHoldsFailureOffline(t *testing.T) {
	core, coll, clk, run := failureStart(t)
	core.sendFull(t, testAssignment("s1", 20*time.Second))
	waitForAssignment(t, run.client, "s1")

	// The first collect runs on assignment and succeeds; its mark is real.
	waitFor(t, "first MarkReport", func() bool { return len(marksFor(core.markReports(), "s1")) == 1 })
	marksBefore := 1

	errLater := errors.New("later collect failure")
	coll.setErr("s1", errTestCollect)
	core.setRefuse(true)
	core.drop(t)
	waitFor(t, "session ended", func() bool { return !core.hasSession() })

	advanceUntil(t, clk, time.Second, "first offline failure", func() bool { return coll.returnedCount("s1") >= 1 })
	coll.setErr("s1", errLater)
	advanceUntil(t, clk, time.Second, "second offline failure", func() bool { return coll.returnedCount("s1") >= 2 })
	settle()
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Fatalf("got %d poll failures %v while the stream was refused, want none", len(fs), fs)
	}

	core.setRefuse(false)
	advanceUntil(t, clk, time.Second, "client reconnected", core.hasSession)
	settle()
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Fatalf("got %d poll failures %v before the FullAssignment, want none until it arrives", len(fs), fs)
	}

	core.sendFull(t, testAssignment("s1", 20*time.Second))
	waitFor(t, "held poll failure", func() bool { return len(failureFor(core.pollFailures(), "s1")) >= 1 })
	settle()

	fs := failureFor(core.pollFailures(), "s1")
	if got, want := fs[0].GetReason(), errLater.Error(); got != want {
		t.Errorf("first failure after reconnect reason = %q, want the latest held %q", got, want)
	}
	for i, f := range fs {
		if f.GetReason() == errTestCollect.Error() {
			t.Errorf("failure %d has the superseded reason %q, want only the latest failure held", i, f.GetReason())
		}
	}
	if n := len(marksFor(core.markReports(), "s1")); n != marksBefore {
		t.Errorf("got %d MarkReports for s1, want %d: the failed collects reported a mark", n, marksBefore)
	}
}
