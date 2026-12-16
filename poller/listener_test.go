package poller

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

// fakeListener records every Assign.
type fakeListener struct {
	mu    sync.Mutex
	calls []Assignment
	err   error
}

func (f *fakeListener) Assign(_ context.Context, a Assignment) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, a)
	return f.err
}

func (f *fakeListener) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeListener) last() Assignment {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func ids(a Assignment) []string {
	var out []string
	for _, e := range a.Endpoints {
		out = append(out, e.GetDeviceId())
	}
	return out
}

func startListener(t *testing.T) (*fakeCore, *fakeListener, *testRun) {
	t.Helper()
	core, l, r, _ := startListenerClock(t)
	return core, l, r
}

func startListenerClock(t *testing.T) (*fakeCore, *fakeListener, *testRun, *clocktest.Fake) {
	t.Helper()
	core := newFakeCore(t)
	l := &fakeListener{}
	clk := clocktest.NewFake()
	r := startTestClient(t, Options{Dial: core.dial, Token: testToken, Listener: l, Clock: clk, MethodID: "wavetronix_v1"})
	waitFor(t, "a stream", core.hasSession)
	return core, l, r, clk
}

func sensorEndpoint(id string) *methodv1.Endpoint {
	cfg, err := structpb.NewStruct(map[string]any{"signal_id": "0042", "host": "192.0.2.7", "multidrop_id": ""})
	if err != nil {
		panic(err)
	}
	return &methodv1.Endpoint{DeviceId: id, DeviceType: methodv1.DeviceType_DEVICE_TYPE_SENSOR, Config: cfg}
}

func TestListenerHelloSaysListenerAndCarriesTheToken(t *testing.T) {
	core, _, _ := startListener(t)
	waitFor(t, "a hello", func() bool { return core.helloCount() == 1 })
	h := core.helloList()[0]
	if h.GetExecutionMode() != methodv1.ExecutionMode_EXECUTION_MODE_LISTENER || h.GetMethodId() != "wavetronix_v1" {
		t.Fatalf("hello = %v", h)
	}
	if auths := core.authorizations(); len(auths) != 1 || auths[0] != "Bearer "+testToken {
		t.Fatalf("authorizations = %v", auths)
	}
}

func TestACollectorHelloStillSaysPolling(t *testing.T) {
	core := newFakeCore(t)
	startTestClient(t, testClientOptions(core, newFakeCollector(), clocktest.NewFake()))
	waitFor(t, "a hello", func() bool { return core.helloCount() == 1 })
	if m := core.helloList()[0].GetExecutionMode(); m != methodv1.ExecutionMode_EXECUTION_MODE_POLLING {
		t.Fatalf("mode = %v", m)
	}
}

func TestRunNeedsExactlyOneOfCollectorAndListener(t *testing.T) {
	core := newFakeCore(t)
	none := New(Options{Dial: core.dial, MethodID: "m"})
	if err := none.Run(t.Context()); !errors.Is(err, ErrNoCollector) {
		t.Fatalf("neither: %v", err)
	}
	both := New(Options{Dial: core.dial, MethodID: "m", Collector: newFakeCollector(), Listener: &fakeListener{}})
	if err := both.Run(t.Context()); !errors.Is(err, ErrCollectorAndListener) {
		t.Fatalf("both: %v", err)
	}
}

func TestAFullAssignmentIsHandedToTheListenerWithItsSinkAndConfig(t *testing.T) {
	core, l, r := startListener(t)
	cfg, err := structpb.NewStruct(map[string]any{"bind": ":10088"})
	if err != nil {
		t.Fatalf("NewStruct: %v", err)
	}
	sink := bus.NewJetStreamSink("nats://192.0.2.1:4222")
	core.send(t, connectResponseWith(t, "full_assignment", &methodv1.FullAssignment{
		Endpoints: []*methodv1.Endpoint{sensorEndpoint("b"), sensorEndpoint("a")}, Sink: sink, ListenerConfig: cfg,
	}))
	waitFor(t, "Assign", func() bool { return l.count() == 1 })
	got := l.last()
	if !slices.Equal(ids(got), []string{"a", "b"}) {
		t.Fatalf("endpoints = %v, want sorted a, b", ids(got))
	}
	if got.Sink.GetJetstream() == nil || got.Config.AsMap()["bind"] != ":10088" {
		t.Fatalf("assignment = %+v", got)
	}
	if got.Endpoints[0].GetDeviceType() != methodv1.DeviceType_DEVICE_TYPE_SENSOR {
		t.Fatalf("endpoint = %v", got.Endpoints[0])
	}
	waitForAssignment(t, r.client, "a", "b")
}

func TestChangesAreAppliedToTheHeldSetAndTheListenerGetsTheWholeState(t *testing.T) {
	core, l, r := startListener(t)
	sink := bus.NewJetStreamSink("nats://192.0.2.1:4222")
	core.send(t, connectResponseWith(t, "full_assignment", &methodv1.FullAssignment{
		Endpoints: []*methodv1.Endpoint{sensorEndpoint("a"), sensorEndpoint("b")}, Sink: sink,
	}))
	waitFor(t, "first Assign", func() bool { return l.count() == 1 })

	upd := sensorEndpoint("a")
	upd.SourceTimezone = "America/Denver"
	core.sendChange(t, []*methodv1.Endpoint{upd, sensorEndpoint("c")}, "b")
	waitFor(t, "second Assign", func() bool { return l.count() == 2 })
	got := l.last()
	if !slices.Equal(ids(got), []string{"a", "c"}) || got.Endpoints[0].GetSourceTimezone() != "America/Denver" {
		t.Fatalf("after change: %v", got.Endpoints)
	}
	if got.Sink.GetJetstream() == nil {
		t.Fatal("a change lost the sink")
	}
	waitForAssignment(t, r.client, "a", "c")

	core.sendFull(t, sensorEndpoint("z"))
	waitFor(t, "third Assign", func() bool { return l.count() == 3 })
	if got := l.last(); !slices.Equal(ids(got), []string{"z"}) || got.Sink != nil {
		t.Fatalf("after a new full assignment: %+v", got)
	}
	waitForAssignment(t, r.client, "z")
}

func TestAnAssignErrorIsLoggedAndTheStreamStaysUp(t *testing.T) {
	core, l, r := startListener(t)
	l.mu.Lock()
	l.err = errors.New("bind failed")
	l.mu.Unlock()
	core.sendFull(t, sensorEndpoint("a"))
	waitFor(t, "first Assign", func() bool { return l.count() == 1 })
	core.sendChange(t, []*methodv1.Endpoint{sensorEndpoint("b")})
	waitFor(t, "second Assign", func() bool { return l.count() == 2 })
	waitForAssignment(t, r.client, "a", "b")
	if core.attemptCount() != 1 {
		t.Fatalf("the stream was reopened: %d attempts", core.attemptCount())
	}
}

func TestAReconnectGivesTheListenerTheNewFullAssignmentAndKeepsTheOldWhileDown(t *testing.T) {
	core, l, r, clk := startListenerClock(t)
	core.sendFull(t, sensorEndpoint("a"))
	waitFor(t, "first Assign", func() bool { return l.count() == 1 })
	core.drop(t)
	settle()
	if got := sortedAssignment(r.client); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("held while down = %v", got)
	}
	advanceWhenPending(t, clk, 1, DefaultMinBackoff)
	waitFor(t, "a new stream", core.hasSession)
	core.sendFull(t, sensorEndpoint("b"))
	waitFor(t, "second Assign", func() bool { return l.count() == 2 })
	if got := ids(l.last()); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("after the reconnect: %v", got)
	}
}

func TestListenerReportsReachTheCoreAndAreHeldWhileTheStreamIsDown(t *testing.T) {
	core, l, r, clk := startListenerClock(t)
	core.sendFull(t, sensorEndpoint("a"))
	waitFor(t, "Assign", func() bool { return l.count() == 1 })
	r.client.ReportFailure("a", "socket closed")
	r.client.ReportMark("a", testMark("m1"))
	waitFor(t, "reports", func() bool { return len(core.markReports()) == 1 && len(core.failureList()) == 1 })
	if f := core.failureList()[0]; f.GetDeviceId() != "a" || f.GetReason() != "socket closed" || f.GetAt() == nil {
		t.Fatalf("failure = %v", f)
	}
	if m := core.markReports()[0]; m.GetDeviceId() != "a" || m.GetMark().GetLastFilename() != "m1" {
		t.Fatalf("mark = %v", m)
	}

	core.drop(t)
	r.client.ReportMark("a", testMark("m2"))
	advanceWhenPending(t, clk, 1, DefaultMinBackoff)
	waitFor(t, "a new stream", core.hasSession)
	waitFor(t, "the held mark in Hello", func() bool {
		hs := core.helloList()
		return len(hs) == 2 && len(hs[1].GetHeldMarks()) == 1 && hs[1].GetHeldMarks()[0].GetMark().GetLastFilename() == "m2"
	})
}

// failureList is the CollectFailures the core has received.
func (c *fakeCore) failureList() []*methodv1.CollectFailure {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.failures)
}
