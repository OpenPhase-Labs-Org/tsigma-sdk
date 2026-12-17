package poller

import (
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

func (c *fakeCore) sendCollectNow(t *testing.T, id string) {
	t.Helper()
	c.send(t, &methodv1.ConnectResponse{Payload: &methodv1.ConnectResponse_CollectNow{
		CollectNow: &methodv1.CollectNow{DeviceId: id},
	}})
}

// cnTestStart runs a client assigned sig-1 every minute and waits for its
// first collect to return.
func cnTestStart(t *testing.T, coll *fakeCollector) (*fakeCore, *clocktest.Fake) {
	t.Helper()
	core := newFakeCore(t)
	clk := clocktest.NewFake()
	startTestClient(t, testClientOptions(core, coll, clk))
	waitFor(t, "stream", core.hasSession)
	core.sendFull(t, testAssignment("sig-1", time.Minute))
	waitFor(t, "first collect", func() bool { return coll.returnedCount("sig-1") == 1 })
	return core, clk
}

func TestCollectNowCollectsAndReports(t *testing.T) {
	coll := newFakeCollector()
	core, _ := cnTestStart(t, coll)
	waitFor(t, "first mark", func() bool { return len(marksFor(core.markReports(), "sig-1")) == 1 })

	core.sendCollectNow(t, "sig-1")
	waitFor(t, "collect now", func() bool { return coll.returnedCount("sig-1") == 2 })
	waitFor(t, "second mark", func() bool { return len(marksFor(core.markReports(), "sig-1")) == 2 })
	if got := marksFor(core.markReports(), "sig-1")[1].GetMark().GetLastFilename(); got != "sig-1-2" {
		t.Fatalf("second mark = %q, want sig-1-2", got)
	}
}

func TestCollectNowIgnoresUnassigned(t *testing.T) {
	coll := newFakeCollector()
	core, _ := cnTestStart(t, coll)
	core.sendCollectNow(t, "sig-other")
	time.Sleep(testSettle)
	if n := coll.callCount("sig-other") + coll.callCount("sig-1"); n != 1 {
		t.Fatalf("collect calls = %d, want only the first scheduled one", n)
	}
}

func TestCollectNowJoinsRunningCollect(t *testing.T) {
	coll := newFakeCollector()
	coll.block()
	core := newFakeCore(t)
	startTestClient(t, testClientOptions(core, coll, clocktest.NewFake()))
	waitFor(t, "stream", core.hasSession)
	core.sendFull(t, testAssignment("sig-1", time.Minute))
	waitFor(t, "collect running", func() bool { return coll.inFlightCount() == 1 })

	core.sendCollectNow(t, "sig-1")
	time.Sleep(testSettle)
	if n := coll.callCount("sig-1"); n != 1 {
		t.Fatalf("collect calls = %d, want 1: the running collect answers", n)
	}
	coll.unblock()
	waitFor(t, "collect returned", func() bool { return coll.returnedCount("sig-1") == 1 })
	time.Sleep(testSettle)
	if n := coll.callCount("sig-1"); n != 1 {
		t.Fatalf("collect calls after return = %d, want 1", n)
	}
}

func TestCollectNowKeepsSchedule(t *testing.T) {
	coll := newFakeCollector()
	core, clk := cnTestStart(t, coll)
	clk.Advance(30 * time.Second)
	core.sendCollectNow(t, "sig-1")
	waitFor(t, "collect now", func() bool { return coll.returnedCount("sig-1") == 2 })

	clk.Advance(29 * time.Second)
	time.Sleep(testSettle)
	if n := coll.callCount("sig-1"); n != 2 {
		t.Fatalf("collect calls before the scheduled time = %d, want 2", n)
	}
	clk.Advance(time.Second)
	waitFor(t, "scheduled collect at one minute", func() bool { return coll.callCount("sig-1") == 3 })
}

func TestCollectNowTwiceCollectsOnce(t *testing.T) {
	coll := newFakeCollector()
	core, _ := cnTestStart(t, coll)
	coll.block()
	core.sendCollectNow(t, "sig-1")
	waitFor(t, "collect now running", func() bool { return coll.inFlightCount() == 1 })
	core.sendCollectNow(t, "sig-1")
	time.Sleep(testSettle)
	if n := coll.callCount("sig-1"); n != 2 {
		t.Fatalf("collect calls = %d, want 2: the second request joins the first", n)
	}
	coll.unblock()
}
