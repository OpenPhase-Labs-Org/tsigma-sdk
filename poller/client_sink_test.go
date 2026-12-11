package poller

// ASSUMPTIONS:
// - waitFor(t, what string, cond func() bool) polls until cond is true or fails the test.
// - advanceWhenPending(t, clk, timers int, d time.Duration) waits for the timers then advances the fake clock.
// - DefaultMinBackoff is an exported time.Duration constant in package client.
// - clocktest.NewFake() returns a *clocktest.Fake accepted by testClientOptions and advanceWhenPending.
// - (*fakeCore).hasSession is a method with no arguments returning bool, usable as a func() bool.
// - The first collect for a newly applied controller starts without advancing the clock.
// - (*fakeCollector).callCount(id string) int is safe to call concurrently.
// - Each test waits for core.hasSession before sending, so no assumption is made about send buffering.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

var errSinkTestUse = errors.New("sink test: use sink failed")

// sinkCollector is a fakeCollector that also implements SinkUser and
// records every sink it is handed, in order.
type sinkCollector struct {
	*fakeCollector

	mu      sync.Mutex
	sinks   []*methodv1.Sink
	err     error
	entered chan struct{}
	release chan struct{}
}

var _ SinkUser = (*sinkCollector)(nil)

func newSinkCollector() *sinkCollector {
	return &sinkCollector{fakeCollector: newFakeCollector()}
}

func (s *sinkCollector) UseSink(ctx context.Context, sink *methodv1.Sink) error {
	s.mu.Lock()
	entered, release := s.entered, s.release
	s.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sinks = append(s.sinks, sink)
	return s.err
}

func (s *sinkCollector) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *sinkCollector) holdUseSink() (entered chan struct{}, release chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entered = make(chan struct{}, 1)
	s.release = make(chan struct{})
	return s.entered, s.release
}

func (s *sinkCollector) useCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sinks)
}

func (s *sinkCollector) sinkAt(i int) *methodv1.Sink {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sinks[i]
}

func sinkTestSink(t *testing.T, url string) *methodv1.Sink {
	t.Helper()
	st, err := structpb.NewStruct(map[string]any{"urls": []any{url}})
	if err != nil {
		t.Fatalf("structpb.NewStruct: %v", err)
	}
	return &methodv1.Sink{Destination: &methodv1.Sink_Jetstream{Jetstream: &methodv1.JetStreamSink{Connection: st}}}
}

func sendFullWithSink(t *testing.T, core *fakeCore, sink *methodv1.Sink, controllers ...*methodv1.Endpoint) {
	t.Helper()
	core.send(t, connectResponseWith(t, "full_assignment", &methodv1.FullAssignment{Endpoints: controllers, Sink: sink}))
}

func startSinkClient(t *testing.T) (*fakeCore, *sinkCollector) {
	t.Helper()
	core := newFakeCore(t)
	sc := newSinkCollector()
	clk := clocktest.NewFake()
	opts := testClientOptions(core, sc.fakeCollector, clk)
	opts.Collector = sc
	startTestClient(t, opts)
	waitFor(t, "session", core.hasSession)
	return core, sc
}

func TestUseSinkEveryFullAssignment(t *testing.T) {
	t.Parallel()
	core := newFakeCore(t)
	sc := newSinkCollector()
	clk := clocktest.NewFake()
	opts := testClientOptions(core, sc.fakeCollector, clk)
	opts.Collector = sc
	startTestClient(t, opts)

	waitFor(t, "first session", core.hasSession)
	core.sendFull(t, testAssignment("sig-1", time.Minute))
	waitFor(t, "first UseSink", func() bool { return sc.useCount() == 1 })
	if got := sc.sinkAt(0); got != nil {
		t.Fatalf("first sink = %v, want nil", got)
	}

	s1 := sinkTestSink(t, "nats://one.example:4222")
	sendFullWithSink(t, core, s1, testAssignment("sig-1", time.Minute))
	waitFor(t, "second UseSink", func() bool { return sc.useCount() == 2 })
	if got := sc.sinkAt(1); !proto.Equal(got, s1) {
		t.Fatalf("second sink = %v, want %v", got, s1)
	}

	core.drop(t)
	// The sig-1 poll timer is already pending, so wait on the session itself
	// rather than on a timer count, advancing one backoff step at a time.
	advanceUntil(t, clk, DefaultMinBackoff, "reconnected session", core.hasSession)

	s2 := sinkTestSink(t, "nats://two.example:4222")
	sendFullWithSink(t, core, s2, testAssignment("sig-1", time.Minute))
	waitFor(t, "UseSink after reconnect", func() bool { return sc.useCount() == 3 })
	if got := sc.sinkAt(2); !proto.Equal(got, s2) {
		t.Fatalf("sink after reconnect = %v, want %v", got, s2)
	}
}

func TestUseSinkNotOnChange(t *testing.T) {
	t.Parallel()
	core, sc := startSinkClient(t)

	s1 := sinkTestSink(t, "nats://one.example:4222")
	sendFullWithSink(t, core, s1, testAssignment("sig-a", time.Minute))
	waitFor(t, "UseSink for full", func() bool { return sc.useCount() == 1 })

	core.sendChange(t, []*methodv1.Endpoint{testAssignment("sig-b", time.Minute)})
	waitFor(t, "change applied", func() bool { return sc.callCount("sig-b") >= 1 })

	core.sendChange(t, nil, "sig-a")
	sendFullWithSink(t, core, s1, testAssignment("sig-c", time.Minute))
	waitFor(t, "UseSink for next full", func() bool { return sc.useCount() >= 2 })
	if got := sc.useCount(); got != 2 {
		t.Fatalf("UseSink calls = %d, want 2 (one per FullAssignment, none per AssignmentChange)", got)
	}
}

func TestUseSinkErrorStillApplies(t *testing.T) {
	var buf bytes.Buffer
	var bufMu sync.Mutex
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&lockedSinkWriter{mu: &bufMu, buf: &buf}, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	core, sc := startSinkClient(t)
	sc.setErr(errSinkTestUse)

	secret := "s3cr3t-sink-password"
	s1 := sinkTestSink(t, "nats://user:"+secret+"@one.example:4222")
	sendFullWithSink(t, core, s1, testAssignment("sig-err", time.Minute))
	waitFor(t, "UseSink called", func() bool { return sc.useCount() == 1 })
	waitFor(t, "assignment applied", func() bool { return sc.callCount("sig-err") >= 1 })

	// Run is still serving: a further FullAssignment reaches UseSink again.
	sendFullWithSink(t, core, s1, testAssignment("sig-err", time.Minute))
	waitFor(t, "UseSink called again", func() bool { return sc.useCount() == 2 })

	waitFor(t, "error logged", func() bool {
		bufMu.Lock()
		defer bufMu.Unlock()
		return strings.Contains(buf.String(), errSinkTestUse.Error())
	})
	bufMu.Lock()
	logged := buf.String()
	bufMu.Unlock()
	if strings.Contains(logged, secret) {
		t.Fatalf("log contains sink credentials: %q", logged)
	}
}

func TestUseSinkBeforeAnyCollect(t *testing.T) {
	t.Parallel()
	core, sc := startSinkClient(t)
	entered, release := sc.holdUseSink()

	s1 := sinkTestSink(t, "nats://one.example:4222")
	sendFullWithSink(t, core, s1, testAssignment("sig-ord", time.Minute))

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("UseSink was not called")
	}
	time.Sleep(100 * time.Millisecond)
	if got := sc.callCount("sig-ord"); got != 0 {
		t.Fatalf("collect calls while UseSink blocked = %d, want 0", got)
	}

	close(release)
	waitFor(t, "collect after UseSink returned", func() bool { return sc.callCount("sig-ord") >= 1 })
}

type lockedSinkWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *lockedSinkWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
