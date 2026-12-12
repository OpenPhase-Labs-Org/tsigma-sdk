// ASSUMPTIONS:
//   - A zero fakeCore (&fakeCore{}) is a working MethodService server when registered on a real
//     grpc.Server; its recorders (authorizations, helloList, hasSession, markReports, send) work
//     without newFakeCore.
//   - HighWaterMark.GetLastEventTimestamp returns a *timestamppb.Timestamp (AsTime).
//   - Serve runs its Client on the real clock, so the first collect of a lone endpoint starts as soon
//     as it is assigned.
package poller

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

const (
	serveMethodID = "serve_test_method"
	serveWorkers  = 4
)

var serveInfo = Info{Description: "serve test poller", Version: "0.0.0-test"}

// serveCoreStart runs a fakeCore as a real gRPC MethodService on 127.0.0.1:0 and returns it with
// its address. The server is stopped when the test ends.
func serveCoreStart(t *testing.T) (*fakeCore, string) {
	t.Helper()
	core := &fakeCore{}
	gs := grpc.NewServer()
	methodv1.RegisterMethodServiceServer(gs, core)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	served := make(chan error, 1)
	go func() { served <- gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		select {
		case err := <-served:
			if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				t.Errorf("grpc Serve: %v", err)
			}
		case <-time.After(testWait):
			t.Errorf("grpc server did not stop within %v", testWait)
		}
	})
	return core, lis.Addr().String()
}

// serveSettings returns the settings a test Serve runs with against host.
func serveSettings(host string) settings.Settings {
	return settings.Settings{Host: host, Token: testToken, MethodID: serveMethodID, Workers: serveWorkers}
}

// serveRun is a Serve call running in its own goroutine.
type serveRun struct {
	cancel  context.CancelFunc
	done    chan error
	stopped bool
}

// serveStart runs Serve in a goroutine; it is cancelled and checked at cleanup unless stopped.
func serveStart(t *testing.T, s settings.Settings, c Collector) *serveRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &serveRun{cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- Serve(ctx, s, c, serveInfo) }()
	t.Cleanup(func() {
		if r.stopped {
			return
		}
		if err := r.stop(); err != nil {
			t.Errorf("Serve at cleanup: %v", err)
		}
	})
	return r
}

// stop cancels the Serve context and returns what Serve returned.
func (r *serveRun) stop() error {
	r.stopped = true
	r.cancel()
	select {
	case err := <-r.done:
		return err
	case <-time.After(testWait):
		return errors.New("Serve did not return within testWait after cancel")
	}
}

func TestServeSendsBearerTokenAndMethodID(t *testing.T) {
	core, addr := serveCoreStart(t)
	serveStart(t, serveSettings(addr), newFakeCollector())

	waitFor(t, "a session on the test MethodService", core.hasSession)
	waitFor(t, "a Hello", func() bool { return len(core.helloList()) > 0 })

	auths := core.authorizations()
	if len(auths) == 0 {
		t.Fatalf("no authorization recorded")
	}
	for i, a := range auths {
		if a != "Bearer "+testToken {
			t.Errorf("authorization[%d] = %q, want %q", i, a, "Bearer "+testToken)
		}
	}
	for i, h := range core.helloList() {
		if got := h.GetMethodId(); got != serveMethodID {
			t.Errorf("hello[%d] method id = %q, want %q", i, got, serveMethodID)
		}
	}
}

func TestServeReturnsNilAfterCancel(t *testing.T) {
	core, addr := serveCoreStart(t)
	run := serveStart(t, serveSettings(addr), newFakeCollector())

	waitFor(t, "a session on the test MethodService", core.hasSession)
	if err := run.stop(); err != nil {
		t.Fatalf("Serve after cancel = %v, want nil", err)
	}
}

func TestServeReturnsNilAfterCancelWithoutHost(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatalf("listener Close: %v", err)
	}

	run := serveStart(t, serveSettings(addr), newFakeCollector())
	settle()
	if err := run.stop(); err != nil {
		t.Fatalf("Serve after cancel with no host listening = %v, want nil", err)
	}
}

func TestServeEndToEndPublishesAndReportsMark(t *testing.T) {
	const id = "serve-e2e-1"
	h := pubStart(t)
	src := newPubSource()
	events := pubEvents(3)
	src.script(id, pubResult{events: events})
	pub := pubNewPublisher(t, src, nil)

	core, addr := serveCoreStart(t)
	serveStart(t, serveSettings(addr), pub)
	waitFor(t, "a session on the test MethodService", core.hasSession)

	sendFullWithSink(t, core, bus.NewJetStreamSink(h.srv.URL()), testAssignment(id, time.Hour))

	subject, err := bus.EventSubject(id)
	if err != nil {
		t.Fatalf("EventSubject(%q): %v", id, err)
	}
	waitFor(t, "events on "+subject, func() bool {
		return len(pubSubjectMsgs(pubMsgs(t, h), subject)) > 0
	})
	if src.fetchCount(id) == 0 || src.decodeCount(id) == 0 {
		t.Errorf("fetch count %d, decode count %d; want both > 0", src.fetchCount(id), src.decodeCount(id))
	}

	wantTime := events[0].Time
	var wantSeq uint64
	for _, e := range events {
		if e.Time.After(wantTime) {
			wantTime = e.Time
		}
		if e.Sequence > wantSeq {
			wantSeq = e.Sequence
		}
	}

	var got *methodv1.HighWaterMark
	waitFor(t, "a MarkReport for "+id+" carrying the published events", func() bool {
		for _, r := range marksFor(core.markReports(), id) {
			m := r.GetMark()
			if m == nil {
				continue
			}
			got = m
			if m.GetLastEventSequence() == wantSeq && m.GetLastEventTimestamp().AsTime().Equal(wantTime) {
				return true
			}
		}
		return false
	})
	if got.GetLastEventSequence() != wantSeq {
		t.Errorf("mark sequence = %d, want %d", got.GetLastEventSequence(), wantSeq)
	}
	if ts := got.GetLastEventTimestamp().AsTime(); !ts.Equal(wantTime) {
		t.Errorf("mark time = %v, want %v", ts, wantTime)
	}
}
