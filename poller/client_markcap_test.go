package poller

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

// markCapCollector returns, on each call, a mark whose last event time is
// ahead of clk by ahead, and records the mark each call received.
type markCapCollector struct {
	clk   *clocktest.Fake
	ahead time.Duration

	mu       sync.Mutex
	seen     []*methodv1.HighWaterMark
	returned []time.Time
}

func (m *markCapCollector) Collect(_ context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var got *methodv1.HighWaterMark
	if a.GetHighWaterMark() != nil {
		got = proto.Clone(a.GetHighWaterMark()).(*methodv1.HighWaterMark)
	}
	m.seen = append(m.seen, got)
	t := m.clk.Now().Add(m.ahead)
	m.returned = append(m.returned, t)
	return &methodv1.HighWaterMark{LastFilename: "f", LastEventTimestamp: timestamppb.New(t)}, nil
}

func (m *markCapCollector) firstReturned() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.returned[0]
}

func (m *markCapCollector) marks() []*methodv1.HighWaterMark {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*methodv1.HighWaterMark(nil), m.seen...)
}

func startMarkCapClient(t *testing.T, ahead time.Duration) (*fakeCore, *markCapCollector, *clocktest.Fake) {
	t.Helper()
	core := newFakeCore(t)
	clk := clocktest.NewFake()
	mc := &markCapCollector{clk: clk, ahead: ahead}
	opts := testClientOptions(core, newFakeCollector(), clk)
	opts.Collector = mc
	startTestClient(t, opts)
	waitFor(t, "session", core.hasSession)
	return core, mc, clk
}

func TestMarkFutureEventTimeIsCappedAtNow(t *testing.T) {
	core, mc, clk := startMarkCapClient(t, time.Hour)
	core.sendFull(t, testAssignment("s1", markTestInterval))
	advanceUntil(t, clk, markTestInterval, "two collects", func() bool { return len(mc.marks()) >= 2 })

	// The first collect ran at returned-1h; its mark is kept capped at the
	// client's time when it returned, which is no later than now.
	collectedAt := mc.firstReturned().Add(-time.Hour)
	kept := mc.marks()[1]
	if got := kept.GetLastEventTimestamp().AsTime(); got.Before(collectedAt) || got.After(clk.Now()) {
		t.Errorf("next collect's mark time = %v, want capped between %v and %v", got, collectedAt, clk.Now())
	}
	if kept.GetLastFilename() != "f" {
		t.Errorf("capping lost the rest of the mark: %v", kept)
	}
	waitFor(t, "a mark report", func() bool { return len(marksFor(core.markReports(), "s1")) >= 1 })
	if got := marksFor(core.markReports(), "s1")[0].GetMark().GetLastEventTimestamp().AsTime(); !got.Equal(kept.GetLastEventTimestamp().AsTime()) {
		t.Errorf("reported mark time = %v, want the kept, capped %v", got, kept.GetLastEventTimestamp().AsTime())
	}
}

func TestMarkPastEventTimeIsKept(t *testing.T) {
	core, mc, clk := startMarkCapClient(t, -time.Minute)
	core.sendFull(t, testAssignment("s1", markTestInterval))
	advanceUntil(t, clk, markTestInterval, "two collects", func() bool { return len(mc.marks()) >= 2 })
	if got, want := mc.marks()[1].GetLastEventTimestamp().AsTime(), mc.firstReturned(); !got.Equal(want) {
		t.Errorf("next collect's mark time = %v, want %v unchanged", got, want)
	}
}

func TestMarkWithoutEventTimeIsKept(t *testing.T) {
	core, mc, clk := startMarkClient(t)
	core.sendFull(t, testAssignment("s1", markTestInterval))
	advanceUntil(t, clk, markTestInterval, "two collects", func() bool { return mc.doneCount() >= 2 })
	assertMarkAt(t, mc.marksSeen(), 1, testMark("s1-1"))
}
