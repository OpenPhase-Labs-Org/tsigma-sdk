package poller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// pdlCollector runs a scripted Collect per call: step(ctx, call) decides
// what each call does.
type pdlCollector struct {
	mu    sync.Mutex
	calls int
	step  func(ctx context.Context, call int) (*methodv1.HighWaterMark, error)
}

func (p *pdlCollector) Collect(ctx context.Context, _ *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	p.mu.Lock()
	p.calls++
	n := p.calls
	p.mu.Unlock()
	return p.step(ctx, n)
}

// pdlStart runs a client over coll against a fresh fake core.
func pdlStart(t *testing.T, coll Collector) (*fakeCore, *clocktest.Fake, *testRun) {
	t.Helper()
	core := newFakeCore(t)
	clk := clocktest.NewFake()
	run := startTestClient(t, Options{Dial: core.dial, Token: testToken, Collector: coll, Clock: clk, MethodID: "test_method"})
	waitFor(t, "client session", core.hasSession)
	return core, clk, run
}

// pdlEndpoint is s1 polled every hour with a 10 s poll timeout.
func pdlEndpoint() *methodv1.Endpoint {
	a := testAssignment("s1", time.Hour)
	a.PollTimeout = durationpb.New(10 * time.Second)
	return a
}

// pdlPausing is a Collect that runs before of its deadline, pauses it
// (nested times, inner resumes undone at once), reports paused, waits for
// resume, resumes the outer pause, reports resumed and then runs until its
// context ends, sending the cause on ended.
type pdlPausing struct {
	clk                     *clocktest.Fake
	before                  time.Duration
	nested                  int
	paused, resume, resumed chan struct{}
	ended                   chan error
}

func newPDLPausing(before time.Duration, nested int) *pdlPausing {
	return &pdlPausing{before: before, nested: nested, paused: make(chan struct{}), resume: make(chan struct{}),
		resumed: make(chan struct{}), ended: make(chan error, 1)}
}

func (p *pdlPausing) step(ctx context.Context, _ int) (*methodv1.HighWaterMark, error) {
	if p.before > 0 {
		p.clk.Advance(p.before)
	}
	r := PauseDeadline(ctx)
	for range p.nested {
		inner := PauseDeadline(ctx)
		inner()
	}
	close(p.paused)
	<-p.resume
	r()
	r() // a second call does nothing
	close(p.resumed)
	<-ctx.Done()
	p.ended <- context.Cause(ctx)
	return nil, ctx.Err()
}

// pdlRunPaused runs p as s1's collect, holds it paused for a minute, then
// resumes it and returns how long after the resume its deadline fired.
func pdlRunPaused(t *testing.T, p *pdlPausing) time.Duration {
	t.Helper()
	coll := &pdlCollector{step: p.step}
	core := newFakeCore(t)
	p.clk = clocktest.NewFake()
	startTestClient(t, Options{Dial: core.dial, Token: testToken, Collector: coll, Clock: p.clk, MethodID: "test_method"})
	waitFor(t, "client session", core.hasSession)
	core.sendFull(t, pdlEndpoint())
	<-p.paused
	p.clk.Advance(time.Minute)
	settle()
	select {
	case err := <-p.ended:
		t.Fatalf("a paused collect ended with %v", err)
	default:
	}
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Fatalf("a paused collect was reported failed: %v", fs)
	}
	close(p.resume)
	<-p.resumed
	start := p.clk.Now()
	advanceUntil(t, p.clk, time.Second, "the deadline", func() bool { return len(failureFor(core.pollFailures(), "s1")) == 1 })
	if err := <-p.ended; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cause = %v, want context.DeadlineExceeded", err)
	}
	return p.clk.Now().Sub(start)
}

// A Collect that pauses its deadline while it waits is not timed out for
// the wait, however long; once it resumes, the time it ran before the
// pause still counts.
func TestPauseDeadlineStopsThePollTimeout(t *testing.T) {
	timeoutExpect(t, pdlRunPaused(t, newPDLPausing(4*time.Second, 0)), 6*time.Second)
}

// Pauses nest: an inner pause and resume leave the outer pause holding.
func TestPauseDeadlineNests(t *testing.T) {
	timeoutExpect(t, pdlRunPaused(t, newPDLPausing(0, 2)), 10*time.Second)
}

// A Collect that returns an error wrapping ErrBusy is skipped, not failed:
// the core gets no CollectFailure, and the next collect still runs.
func TestErrBusyIsNotReportedAsAFailure(t *testing.T) {
	coll := &pdlCollector{step: func(_ context.Context, call int) (*methodv1.HighWaterMark, error) {
		if call == 1 {
			return nil, fmt.Errorf("host 10.0.0.1 kept all 5 slots: %w", ErrBusy)
		}
		return &methodv1.HighWaterMark{LastEventTimestamp: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))}, nil
	}}
	core, clk, _ := pdlStart(t, coll)
	core.sendFull(t, testAssignment("s1", time.Minute))
	advanceUntil(t, clk, 10*time.Second, "the second collect's mark", func() bool { return len(core.markReports()) == 1 })
	if fs := core.pollFailures(); len(fs) != 0 {
		t.Fatalf("a busy collect was reported as %d failures: %v", len(fs), fs)
	}
}

// Any other error is still a failure.
func TestOtherCollectErrorsStillFail(t *testing.T) {
	coll := &pdlCollector{step: func(context.Context, int) (*methodv1.HighWaterMark, error) {
		return nil, errors.New("connection refused")
	}}
	core, _, _ := pdlStart(t, coll)
	core.sendFull(t, testAssignment("s1", time.Minute))
	waitFor(t, "the failure", func() bool { return len(failureFor(core.pollFailures(), "s1")) == 1 })
}

// Outside a collect, PauseDeadline does nothing and its resume is safe.
func TestPauseDeadlineOutsideACollect(t *testing.T) {
	r := PauseDeadline(context.Background())
	r()
	r()
}
