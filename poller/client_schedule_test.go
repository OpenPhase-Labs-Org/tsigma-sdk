package poller

// ASSUMPTIONS:
// - testAssignment(id string, interval time.Duration) returns a *methodv1.Endpoint, and
//   fakeCore.sendFull(t, assignments...) sends them as one FullAssignment in the order given.
// - The spread index of a signal is its position among the new signals of the same poll interval, in
//   the order the FullAssignment lists them; index i of n first collects at i*interval/n.
// - An interval group's first signal (index 0) is collected at once, with no clock advance.
// - testClientOptions takes the *clocktest.Fake the test advances; startTestClient runs Client.Run and
//   testRun.stop(t) cancels it and waits for Run to return.
// - Skipped() returns an integer count, compared here against untyped constants.
// - fakeCollector.callCount counts Collect calls that started; a collect waiting for a worker slot has
//   not called Collect yet. returnedCount counts calls that returned, with a mark or an error.
// - fakeCollector.block() makes every Collect started after it wait until unblock(); unblock() is called
//   once per test.
// - marksFor(reports, id) returns a slice or map whose len is the number of marks reported for id.

import (
	"testing"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"google.golang.org/protobuf/types/known/durationpb"
)

// startScheduleTest starts a fake core, a client with the given worker count (0 keeps the default) and
// waits until the client holds a session on the core.
func startScheduleTest(t *testing.T, workers int) (*fakeCore, *fakeCollector, *clocktest.Fake, *testRun) {
	t.Helper()
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()
	opts := testClientOptions(core, coll, clk)
	if workers > 0 {
		opts.Workers = workers
	}
	run := startTestClient(t, opts)
	waitFor(t, "client session on the core", core.hasSession)
	return core, coll, clk, run
}

func TestScheduleInterval(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 0)

	core.sendFull(t, testAssignment("s1", 10*time.Second), testAssignment("s2", 30*time.Second))
	waitForAssignment(t, run.client, "s1", "s2")

	waitFor(t, "first collect of s1 and s2", func() bool {
		return coll.returnedCount("s1") == 1 && coll.returnedCount("s2") == 1
	})
	settle()
	if got := coll.callCount("s1"); got != 1 {
		t.Fatalf("s1 collects with no clock advance = %d, want 1", got)
	}
	if got := coll.callCount("s2"); got != 1 {
		t.Fatalf("s2 collects with no clock advance = %d, want 1", got)
	}

	steps := []struct {
		wantS1, wantS2 int
	}{
		{wantS1: 2, wantS2: 1}, // t=10s
		{wantS1: 3, wantS2: 1}, // t=20s
		{wantS1: 4, wantS2: 2}, // t=30s
	}
	for i, step := range steps {
		advanceWhenPending(t, clk, 2, 10*time.Second)
		waitFor(t, "collects after the clock step", func() bool {
			return coll.returnedCount("s1") == step.wantS1 && coll.returnedCount("s2") == step.wantS2
		})
		settle()
		if got := coll.callCount("s1"); got != step.wantS1 {
			t.Fatalf("step %d: s1 collects = %d, want %d", i, got, step.wantS1)
		}
		if got := coll.callCount("s2"); got != step.wantS2 {
			t.Fatalf("step %d: s2 collects = %d, want %d", i, got, step.wantS2)
		}
	}
}

func TestScheduleRetriesNextInterval(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 0)

	coll.setErr("s1", errTestCollect)
	core.sendFull(t, testAssignment("s1", 10*time.Second))
	waitForAssignment(t, run.client, "s1")

	waitFor(t, "failed first collect of s1", func() bool { return coll.returnedCount("s1") == 1 })
	settle()
	if got := len(marksFor(core.markReports(), "s1")); got != 0 {
		t.Fatalf("mark reports for s1 after a failed collect = %d, want 0", got)
	}
	if got := coll.callCount("s1"); got != 1 {
		t.Fatalf("s1 collects before the next interval = %d, want 1 (no immediate retry)", got)
	}

	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "retry of s1 at its next interval", func() bool { return coll.returnedCount("s1") == 2 })
	settle()
	if got := len(marksFor(core.markReports(), "s1")); got != 0 {
		t.Fatalf("mark reports for s1 after a second failed collect = %d, want 0", got)
	}

	coll.setErr("s1", nil)
	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "mark report for s1 once its collect succeeds", func() bool {
		return len(marksFor(core.markReports(), "s1")) == 1
	})
	if got := coll.callCount("s1"); got != 3 {
		t.Fatalf("s1 collects after three intervals = %d, want 3", got)
	}
}

func TestScheduleWorkerPool(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 2)

	ids := []string{"s1", "s2", "s3", "s4", "s5"}
	coll.block()
	core.sendFull(t,
		testAssignment("s1", 10*time.Second),
		testAssignment("s2", 10*time.Second),
		testAssignment("s3", 10*time.Second),
		testAssignment("s4", 10*time.Second),
		testAssignment("s5", 10*time.Second),
	)
	waitForAssignment(t, run.client, ids...)

	// Every first collect falls within the interval, so 9s makes all five due.
	advanceWhenPending(t, clk, 4, 9*time.Second)
	waitFor(t, "two collects in flight", func() bool { return coll.inFlightCount() == 2 })
	settle()
	if got := coll.maxInFlightCount(); got != 2 {
		t.Fatalf("max collects in flight with Workers=2 = %d, want 2", got)
	}
	started := 0
	for _, id := range ids {
		started += coll.callCount(id)
	}
	if started != 2 {
		t.Fatalf("collects started while the pool is full = %d, want 2", started)
	}

	coll.unblock()
	waitFor(t, "every signal collected once the pool frees", func() bool {
		for _, id := range ids {
			if coll.returnedCount(id) < 1 {
				return false
			}
		}
		return true
	})
	if got := coll.maxInFlightCount(); got > 2 {
		t.Fatalf("max collects in flight with Workers=2 = %d, want at most 2", got)
	}
}

func TestScheduleSkipsWhileInFlight(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 0)

	coll.block()
	// A 30 s timeout keeps the poll deadline from cancelling the blocked collect at the 10 s tick.
	core.sendFull(t, pollTimeoutAssignment("s1", 10*time.Second, durationpb.New(30*time.Second)))
	waitForAssignment(t, run.client, "s1")
	waitFor(t, "first collect of s1 in flight", func() bool { return coll.inFlightCount() == 1 })

	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "one skipped interval", func() bool { return run.client.Skipped() == 1 })
	settle()
	if got := coll.callCount("s1"); got != 1 {
		t.Fatalf("s1 collects while its first collect is in flight = %d, want 1", got)
	}
	if got := coll.maxInFlightCount(); got != 1 {
		t.Fatalf("max collects in flight for one signal = %d, want 1", got)
	}

	coll.unblock()
	waitFor(t, "first collect of s1 returns", func() bool { return coll.returnedCount("s1") == 1 })
	settle()
	if got := coll.callCount("s1"); got != 1 {
		t.Fatalf("s1 collects after release with no clock advance = %d, want 1 (skipped interval must not be queued)", got)
	}

	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "s1 collected at its next interval", func() bool { return coll.callCount("s1") == 2 })
	waitFor(t, "second collect of s1 returns", func() bool { return coll.returnedCount("s1") == 2 })
	settle()
	if got := coll.callCount("s1"); got != 2 {
		t.Fatalf("s1 collects after the next interval = %d, want 2", got)
	}
	if got := run.client.Skipped(); got != 1 {
		t.Fatalf("Skipped() = %d, want 1", got)
	}
}

func TestScheduleSpreadsFirstCollects(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 0)

	ids := []string{"s1", "s2", "s3", "s4"}
	core.sendFull(t,
		testAssignment("s1", 40*time.Second),
		testAssignment("s2", 40*time.Second),
		testAssignment("s3", 40*time.Second),
		testAssignment("s4", 40*time.Second),
	)
	waitForAssignment(t, run.client, ids...)

	assertFirstCollects := func(when string, want map[string]int) {
		t.Helper()
		for _, id := range ids {
			if got := coll.callCount(id); got != want[id] {
				t.Fatalf("%s: %s collects = %d, want %d", when, id, got, want[id])
			}
		}
	}

	waitFor(t, "first collect of s1 at offset 0", func() bool { return coll.returnedCount("s1") == 1 })
	settle()
	assertFirstCollects("t=0s", map[string]int{"s1": 1})

	advanceWhenPending(t, clk, 3, 10*time.Second)
	waitFor(t, "first collect of s2 at offset 10s", func() bool { return coll.returnedCount("s2") == 1 })
	settle()
	assertFirstCollects("t=10s", map[string]int{"s1": 1, "s2": 1})

	advanceWhenPending(t, clk, 2, 10*time.Second)
	waitFor(t, "first collect of s3 at offset 20s", func() bool { return coll.returnedCount("s3") == 1 })
	settle()
	assertFirstCollects("t=20s", map[string]int{"s1": 1, "s2": 1, "s3": 1})

	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "first collect of s4 at offset 30s", func() bool { return coll.returnedCount("s4") == 1 })
	settle()
	assertFirstCollects("t=30s", map[string]int{"s1": 1, "s2": 1, "s3": 1, "s4": 1})

	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "second collect of s1 one interval after its first", func() bool { return coll.returnedCount("s1") == 2 })
	settle()
	assertFirstCollects("t=40s", map[string]int{"s1": 2, "s2": 1, "s3": 1, "s4": 1})
}

func TestScheduleSpreadsPerInterval(t *testing.T) {
	core, coll, clk, run := startScheduleTest(t, 0)

	ids := []string{"a1", "b1", "a2", "b2"}
	core.sendFull(t,
		testAssignment("a1", 20*time.Second),
		testAssignment("b1", 40*time.Second),
		testAssignment("a2", 20*time.Second),
		testAssignment("b2", 40*time.Second),
	)
	waitForAssignment(t, run.client, "a1", "a2", "b1", "b2") // sorted, as the helper requires

	assertCollects := func(when string, want map[string]int) {
		t.Helper()
		for _, id := range ids {
			if got := coll.callCount(id); got != want[id] {
				t.Fatalf("%s: %s collects = %d, want %d", when, id, got, want[id])
			}
		}
	}

	// Index 0 of each interval group starts at once.
	waitFor(t, "first collects of a1 and b1 at offset 0", func() bool {
		return coll.returnedCount("a1") == 1 && coll.returnedCount("b1") == 1
	})
	settle()
	assertCollects("t=0s", map[string]int{"a1": 1, "b1": 1})

	// a2 is index 1 of 2 at 20s: offset 10s.
	advanceWhenPending(t, clk, 2, 10*time.Second)
	waitFor(t, "first collect of a2 at offset 10s", func() bool { return coll.returnedCount("a2") == 1 })
	settle()
	assertCollects("t=10s", map[string]int{"a1": 1, "b1": 1, "a2": 1})

	// b2 is index 1 of 2 at 40s: offset 20s, the same moment a1 is due again.
	advanceWhenPending(t, clk, 1, 10*time.Second)
	waitFor(t, "first collect of b2 at offset 20s and second of a1", func() bool {
		return coll.returnedCount("b2") == 1 && coll.returnedCount("a1") == 2
	})
	settle()
	assertCollects("t=20s", map[string]int{"a1": 2, "b1": 1, "a2": 1, "b2": 1})
}
