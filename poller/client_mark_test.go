package poller

// ASSUMPTIONS:
// - The module path is github.com/OpenPhase-Labs-Org/tsigma; coordv1 is gen/tsigma/coord/v1 and
//   the fake clock package is internal/clock/clocktest, whose NewFake() returns *clocktest.Fake.
// - fakeCollector.Collect has the Collector signature
//   Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error).
// - fakeCollector counts every call for an id (errored ones included) when numbering its marks,
//   so the nth call for "s1" returns testMark("s1-<n>") unless setErr is in force.
// - setErr(id, err) may be called while the client runs; setErr(id, nil) clears the error.
// - advanceUntil fails the test if its condition never becomes true.
// - The first collect of a signal from testAssignment starts without advancing the clock, and
//   the next collect needs at least one interval of fake time.
// - No getter shows when the client has applied an AssignmentChange or a MarkRejected, so the
//   tests drive polls until a collect receives the expected mark.

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

const markTestInterval = time.Second

var errMarkTestCollect = errors.New("mark test: collect failed")

// markCollector wraps fakeCollector and records, per call and in order, the mark and a copy of
// the assignment the client passed to Collect.
type markCollector struct {
	*fakeCollector

	mu       sync.Mutex
	marks    []*methodv1.HighWaterMark
	received []*methodv1.Endpoint
	copies   []*methodv1.Endpoint
	done     int
}

func (m *markCollector) Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	m.mu.Lock()
	var hwm *methodv1.HighWaterMark
	if a.GetHighWaterMark() != nil {
		hwm = proto.Clone(a.GetHighWaterMark()).(*methodv1.HighWaterMark)
	}
	m.marks = append(m.marks, hwm)
	m.received = append(m.received, a)
	m.copies = append(m.copies, proto.Clone(a).(*methodv1.Endpoint))
	m.mu.Unlock()

	mark, err := m.fakeCollector.Collect(ctx, a)

	m.mu.Lock()
	m.done++
	m.mu.Unlock()
	return mark, err
}

func (m *markCollector) marksSeen() []*methodv1.HighWaterMark {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*methodv1.HighWaterMark, len(m.marks))
	copy(out, m.marks)
	return out
}

func (m *markCollector) doneCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.done
}

// sawMarkFrom reports whether a collect at index from or later received want.
func (m *markCollector) sawMarkFrom(from int, want *methodv1.HighWaterMark) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := from; i < len(m.marks); i++ {
		if m.marks[i] != nil && proto.Equal(m.marks[i], want) {
			return true
		}
	}
	return false
}

func startMarkClient(t *testing.T) (*fakeCore, *markCollector, *clocktest.Fake) {
	t.Helper()
	core := newFakeCore(t)
	mc := &markCollector{fakeCollector: newFakeCollector()}
	clk := clocktest.NewFake()
	opts := testClientOptions(core, mc.fakeCollector, clk)
	opts.Collector = mc
	startTestClient(t, opts)
	waitFor(t, "session", core.hasSession)
	return core, mc, clk
}

func assertMarkAt(t *testing.T, seen []*methodv1.HighWaterMark, i int, want *methodv1.HighWaterMark) {
	t.Helper()
	if len(seen) <= i {
		t.Fatalf("collect %d never happened: only %d collects seen", i+1, len(seen))
	}
	if want == nil {
		if seen[i] != nil {
			t.Fatalf("collect %d got mark %v, want nil", i+1, seen[i])
		}
		return
	}
	if seen[i] == nil || !proto.Equal(seen[i], want) {
		t.Fatalf("collect %d got mark %v, want %v", i+1, seen[i], want)
	}
}

func TestMarkNextCollectGetsLast(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	core.sendFull(t, testAssignment("s1", markTestInterval))

	advanceUntil(t, clk, markTestInterval, "three collects", func() bool { return mc.doneCount() >= 3 })

	seen := mc.marksSeen()
	assertMarkAt(t, seen, 0, nil)
	assertMarkAt(t, seen, 1, testMark("s1-1"))
	assertMarkAt(t, seen, 2, testMark("s1-2"))
}

func TestMarkErrorKeepsPrevious(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	core.sendFull(t, testAssignment("s1", markTestInterval))
	waitFor(t, "first collect", func() bool { return mc.doneCount() >= 1 })
	waitFor(t, "first mark reported", func() bool { return len(marksFor(core.markReports(), "s1")) >= 1 })

	mc.setErr("s1", errMarkTestCollect)
	advanceUntil(t, clk, markTestInterval, "failed collect", func() bool { return mc.doneCount() >= 2 })
	mc.setErr("s1", nil)
	advanceUntil(t, clk, markTestInterval, "collect after error", func() bool { return mc.doneCount() >= 3 })

	seen := mc.marksSeen()
	assertMarkAt(t, seen, 1, testMark("s1-1"))
	assertMarkAt(t, seen, 2, testMark("s1-1"))
}

func TestMarkCoreChangeWins(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	core.sendFull(t, testAssignment("s1", markTestInterval))
	waitFor(t, "first collect", func() bool { return mc.doneCount() >= 1 })
	waitFor(t, "first mark reported", func() bool { return len(marksFor(core.markReports(), "s1")) >= 1 })

	changed := testAssignment("s1", markTestInterval)
	changed.HighWaterMark = testMark("core")
	core.sendChange(t, []*methodv1.Endpoint{changed})

	advanceUntil(t, clk, markTestInterval, "collect with the core's mark", func() bool {
		return mc.sawMarkFrom(1, testMark("core"))
	})

	seen := mc.marksSeen()
	idx := -1
	for i := 1; i < len(seen); i++ {
		if seen[i] != nil && proto.Equal(seen[i], testMark("core")) {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.Fatalf("no collect got the core's mark: %v", seen)
	}

	// The collect that got the core's mark is call idx+1, so it returns testMark("s1-<idx+1>"),
	// and the collect after it must get that mark.
	advanceUntil(t, clk, markTestInterval, "collect after the core's mark", func() bool {
		return mc.doneCount() >= idx+2
	})
	seen = mc.marksSeen()
	assertMarkAt(t, seen, idx+1, testMark("s1-"+strconv.Itoa(idx+1)))
}

func TestMarkRejectedResetsToCore(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	first := testAssignment("s1", markTestInterval)
	first.HighWaterMark = testMark("core0")
	core.sendFull(t, first)

	advanceUntil(t, clk, markTestInterval, "two collects", func() bool { return mc.doneCount() >= 2 })
	waitFor(t, "two marks reported", func() bool { return len(marksFor(core.markReports(), "s1")) >= 2 })

	seen := mc.marksSeen()
	assertMarkAt(t, seen, 0, testMark("core0"))
	assertMarkAt(t, seen, 1, testMark("s1-1"))

	core.send(t, connectResponseWith(t, "mark_rejected", &methodv1.MarkRejected{DeviceId: "s1", Reason: "mark test"}))

	advanceUntil(t, clk, markTestInterval, "collect with the core's last mark", func() bool {
		return mc.sawMarkFrom(2, testMark("core0"))
	})
}

func TestMarkCoreMessageUnchanged(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	orig := testAssignment("s1", markTestInterval)
	orig.HighWaterMark = testMark("core0")
	want := proto.Clone(orig).(*methodv1.Endpoint)
	core.sendFull(t, orig)

	advanceUntil(t, clk, markTestInterval, "three collects", func() bool { return mc.doneCount() >= 3 })

	if !proto.Equal(orig, want) {
		t.Fatalf("assignment sent by the core was mutated: got %v, want %v", orig, want)
	}

	mc.mu.Lock()
	received := append([]*methodv1.Endpoint(nil), mc.received...)
	copies := append([]*methodv1.Endpoint(nil), mc.copies...)
	mc.mu.Unlock()
	for i := range received {
		if !proto.Equal(received[i], copies[i]) {
			t.Fatalf("assignment passed to collect %d was mutated afterwards: got %v, want %v", i+1, received[i], copies[i])
		}
	}
	assertMarkAt(t, mc.marksSeen(), 0, testMark("core0"))
}
