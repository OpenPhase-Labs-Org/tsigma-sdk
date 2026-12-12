package poller

// ASSUMPTIONS:
// - failureStart(t) registers the client's stop as a test cleanup; a cleanup registered after it
//   (coll.unblock) therefore runs first, so a blocked collect never holds up the stop.
// - While the fake collector is blocked, a collect whose deadline passes is reported to the core as
//   a CollectFailure for that endpoint (the same mechanism failureCheckDeadline relies on).
// - The collect deadline is a fake-clock timer armed before Collect is called, so clk.Now() read
//   right after callCount rises is the moment the deadline started.
// - The first collect of a lone signal starts as soon as it is assigned, before the clock moves.
// - fakeCollector.block() may be called again after unblock() to make later calls block again.
// - The CollectFailure reason field is not named in the brief, so these tests assert on the timing
//   of the first failure for the endpoint, not on its reason text.
// - failureAssignment(t, id, interval, fields) keeps its current signature and leaves PollTimeout
//   unset; it is used only to build a config carrying timeout_seconds.

import (
	"strconv"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"google.golang.org/protobuf/types/known/durationpb"
)

// timeoutInterval is long enough that no second scheduled collect starts while a deadline is
// being measured.
const timeoutInterval = 60 * time.Second

// timeoutSlack is how far past the expected deadline the first failure may be observed, to allow
// for the 1s fake-clock step.
const timeoutSlack = 2 * time.Second

// timeoutEndpoint builds a polling endpoint whose PollTimeout is pt, or unset when pt is nil.
func timeoutEndpoint(id string, pt *durationpb.Duration) *methodv1.Endpoint {
	a := testAssignment(id, timeoutInterval)
	a.PollTimeout = pt
	return a
}

// timeoutMeasure advances the fake clock until the n-th collect of id has started (the first one
// starts as soon as id is assigned), then until the n-th failure for id is reported, and returns
// how long that collect's deadline took on the fake clock.
func timeoutMeasure(t *testing.T, core *fakeCore, coll *fakeCollector, clk *clocktest.Fake, id string, n int) time.Duration {
	t.Helper()
	advanceUntil(t, clk, time.Second, "collect "+strconv.Itoa(n)+" of "+id, func() bool {
		return coll.callCount(id) >= n
	})
	start := clk.Now()
	advanceUntil(t, clk, time.Second, "deadline failure for "+id, func() bool {
		return len(failureFor(core.pollFailures(), id)) >= n
	})
	return clk.Now().Sub(start)
}

// timeoutExpect fails the test unless got lies in [want, want+timeoutSlack].
func timeoutExpect(t *testing.T, got, want time.Duration) {
	t.Helper()
	if got < want || got > want+timeoutSlack {
		t.Fatalf("collect deadline took %v on the fake clock, want %v (up to %v later)", got, want, timeoutSlack)
	}
}

// timeoutRun starts a client, assigns a, blocks the collector and returns the deadline of the
// first collect. id must be the id a was built with.
func timeoutRun(t *testing.T, id string, a *methodv1.Endpoint) time.Duration {
	t.Helper()
	core, coll, clk, run := failureStart(t)
	coll.block()
	t.Cleanup(coll.unblock)
	core.sendFull(t, a)
	waitForAssignment(t, run.client, id)
	return timeoutMeasure(t, core, coll, clk, id, 1)
}

func TestPollTimeoutFromEndpoint(t *testing.T) {
	cases := []struct {
		name string
		pt   time.Duration
	}{
		{"shorter than default", 5 * time.Second},
		{"longer than default", 20 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := timeoutRun(t, "sig-pt", timeoutEndpoint("sig-pt", durationpb.New(tc.pt)))
			timeoutExpect(t, got, tc.pt)
		})
	}
}

func TestPollTimeoutUnsetZeroNegativeUseDefault(t *testing.T) {
	cases := []struct {
		name string
		pt   *durationpb.Duration
	}{
		{"unset", nil},
		{"zero", durationpb.New(0)},
		{"negative", durationpb.New(-5 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := timeoutRun(t, "sig-default", timeoutEndpoint("sig-default", tc.pt))
			timeoutExpect(t, got, DefaultPollTimeout)
		})
	}
}

func TestPollTimeoutIgnoresConfigTimeoutSeconds(t *testing.T) {
	cases := []struct {
		name    string
		seconds int
	}{
		{"config shorter than default", 5},
		{"config longer than default", 30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := failureAssignment(t, "sig-config", timeoutInterval, map[string]any{"timeout_seconds": tc.seconds})
			if a.GetPollTimeout() != nil {
				t.Fatalf("failureAssignment set PollTimeout %v, want it unset", a.GetPollTimeout())
			}
			got := timeoutRun(t, "sig-config", a)
			timeoutExpect(t, got, DefaultPollTimeout)
		})
	}
}

func TestPollTimeoutChangeAppliesNextCollect(t *testing.T) {
	const id = "sig-change"
	core, coll, clk, run := failureStart(t)
	coll.block()
	t.Cleanup(coll.unblock)

	core.sendFull(t, timeoutEndpoint(id, durationpb.New(5*time.Second)))
	waitForAssignment(t, run.client, id)

	first := timeoutMeasure(t, core, coll, clk, id, 1)
	timeoutExpect(t, first, 5*time.Second)

	// Let the timed-out collect finish so the next scheduled collect is not skipped as in flight.
	coll.unblock()
	waitFor(t, "first collect returned", func() bool { return coll.returnedCount(id) >= 1 })
	coll.block()

	changed := timeoutEndpoint(id, durationpb.New(20*time.Second))
	core.sendChange(t, []*methodv1.Endpoint{changed})
	settle()

	second := timeoutMeasure(t, core, coll, clk, id, 2)
	timeoutExpect(t, second, 20*time.Second)
}
