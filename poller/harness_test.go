package poller

// ASSUMPTIONS:
// - clocktest.NewFake returns *clocktest.Fake, which satisfies clock.Clock. Advance takes a time.Duration and fires every timer whose deadline has been reached. PendingTimers counts armed timers that have neither fired nor been stopped.
// - Options.Dial may be called once per connection attempt or once for the life of Run. The fake core counts attempts at the stream (each Connect call), so either is fine.
// - The client sends its token as gRPC metadata "authorization: Bearer <token>" (the D1/D2 wire contract).
// - ConnectResponse fields are named full_assignment and assignment_change (from the generated getters). The harness sets them through protoreflect so it does not depend on the Go name of the oneof.
// - HighWaterMark.last_filename is a string field (LastFilename). Test marks are told apart by it alone.
// - A stream that the core ends at once with codes.Unavailable is a failed connection attempt.
//
// Shared fixtures for every test in package client (E1 writes them, E2 reuses them by name):
// - waitFor, settle, advanceWhenPending, advanceUntil
// - newFakeCore and its methods: dial, setRefuse, attemptCount, authorizations, helloCount, helloList,
//   markReports, notHelloCount, hasSession, send, sendFull, sendChange, drop
// - testAssignment, testMark, fullAssignmentResponse, assignmentChangeResponse, marksFor
// - newFakeCollector and its methods: Collect, setErr, block, unblock, callCount, returnedCount,
//   inFlightCount, maxInFlightCount
// - testClientOptions, startTestClient (testRun.client, testRun.stop), sortedAssignment, waitForAssignment

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

const (
	// testWait bounds every real-time wait in these tests.
	testWait = 5 * time.Second
	// testSettle is how long a test waits before checking that something did NOT happen.
	testSettle = 20 * time.Millisecond
	// testToken is the poller token the test client is given.
	testToken = "poller-token"
)

var errTestRunHung = errors.New("client test: Run did not return after cancel")

// waitFor polls cond every millisecond until it holds or testWait passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testWait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", testWait, what)
		}
		time.Sleep(time.Millisecond)
	}
}

// settle gives goroutines a moment before a test checks that something did not happen.
func settle() {
	time.Sleep(testSettle)
}

// advanceWhenPending waits until at least timers fake timers are armed, then advances the clock by d.
func advanceWhenPending(t *testing.T, clk *clocktest.Fake, timers int, d time.Duration) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d pending timer(s)", timers), func() bool {
		return clk.PendingTimers() >= timers
	})
	clk.Advance(d)
}

// advanceUntil advances the clock by step, again and again, until cond holds or testWait passes.
func advanceUntil(t *testing.T, clk *clocktest.Fake, step time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testWait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v advancing the clock in %v steps waiting for %s", testWait, step, what)
		}
		clk.Advance(step)
		for i := 0; i < 50 && !cond(); i++ {
			time.Sleep(time.Millisecond)
		}
	}
}

// fakeCore is an in-process MethodService over bufconn. It records every connection attempt,
// the authorization metadata, each Hello and each MarkReport, and lets a test send FullAssignment and
// AssignmentChange messages, refuse connections and drop the open stream.
type fakeCore struct {
	methodv1.UnimplementedMethodServiceServer

	lis *bufconn.Listener

	mu       sync.Mutex
	refuse   bool
	attempts int
	auths    []string
	hellos   []*methodv1.Hello
	reports  []*methodv1.MarkReport
	failures []*methodv1.CollectFailure
	setRes   []*methodv1.SettingsResult
	notHello int
	current  *fakeCoreStream
	conns    []*grpc.ClientConn
}

// fakeCoreStream is one open Connect stream on the fake core.
type fakeCoreStream struct {
	stream   methodv1.MethodService_ConnectServer
	sendMu   sync.Mutex
	drop     chan struct{}
	dropOnce sync.Once
}

// newFakeCore starts a fake core on a bufconn listener and stops it when the test ends.
func newFakeCore(t *testing.T) *fakeCore {
	t.Helper()
	core := &fakeCore{lis: bufconn.Listen(1 << 20)}
	gs := grpc.NewServer()
	methodv1.RegisterMethodServiceServer(gs, core)
	go func() {
		// Cleanup can Stop the server before Serve starts; Serve then
		// returns ErrServerStopped, which is not a failure.
		if err := gs.Serve(core.lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("fake core Serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		core.mu.Lock()
		conns := core.conns
		core.conns = nil
		core.mu.Unlock()
		for _, cc := range conns {
			// The client closes its own connection when Run returns; a second
			// Close reports codes.Canceled, which means it is already closed.
			if err := cc.Close(); err != nil && status.Code(err) != codes.Canceled {
				t.Errorf("close client conn: %v", err)
			}
		}
		gs.Stop()
	})
	return core
}

// dial is an Options.Dial func that connects to this fake core over bufconn.
func (c *fakeCore) dial(_ context.Context) (grpc.ClientConnInterface, error) {
	cc, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return c.lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.conns = append(c.conns, cc)
	c.mu.Unlock()
	return cc, nil
}

// Connect implements methodv1.MethodServiceServer.
func (c *fakeCore) Connect(stream methodv1.MethodService_ConnectServer) error {
	auth := ""
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		auth = strings.Join(md.Get("authorization"), ",")
	}
	c.mu.Lock()
	c.attempts++
	c.auths = append(c.auths, auth)
	refuse := c.refuse
	c.mu.Unlock()
	if refuse {
		return status.Error(codes.Unavailable, "fake core: refusing connection")
	}

	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		c.mu.Lock()
		c.notHello++
		c.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "fake core: first message must be Hello")
	}

	s := &fakeCoreStream{stream: stream, drop: make(chan struct{})}
	c.mu.Lock()
	c.hellos = append(c.hellos, proto.Clone(hello).(*methodv1.Hello))
	c.current = s
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.current == s {
			c.current = nil
		}
	}()

	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			req, err := stream.Recv()
			if err != nil {
				return
			}
			if mr := req.GetMarkReport(); mr != nil {
				c.mu.Lock()
				c.reports = append(c.reports, proto.Clone(mr).(*methodv1.MarkReport))
				c.mu.Unlock()
			}
			if sr := req.GetSettingsResult(); sr != nil {
				c.mu.Lock()
				c.setRes = append(c.setRes, proto.Clone(sr).(*methodv1.SettingsResult))
				c.mu.Unlock()
			}
			if pf := req.GetCollectFailure(); pf != nil {
				c.mu.Lock()
				c.failures = append(c.failures, proto.Clone(pf).(*methodv1.CollectFailure))
				c.mu.Unlock()
			}
		}
	}()

	select {
	case <-s.drop:
		return status.Error(codes.Unavailable, "fake core: stream dropped")
	case <-recvDone:
		return nil
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

// setRefuse makes every later Connect end at once with codes.Unavailable while refuse is true.
func (c *fakeCore) setRefuse(refuse bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuse = refuse
}

// attemptCount is the number of Connect calls, refused ones included.
func (c *fakeCore) attemptCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attempts
}

// authorizations is the authorization metadata of every Connect call, in order.
func (c *fakeCore) authorizations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.auths)
}

// helloCount is the number of Hello messages received.
func (c *fakeCore) helloCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.hellos)
}

// helloList is every Hello received, in order.
func (c *fakeCore) helloList() []*methodv1.Hello {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.hellos)
}

// markReports is every MarkReport received on a stream (not in Hello), in order.
func (c *fakeCore) markReports() []*methodv1.MarkReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reports)
}

// notHelloCount is the number of streams whose first message was not Hello.
func (c *fakeCore) notHelloCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.notHello
}

// hasSession reports whether a stream that sent Hello is open.
func (c *fakeCore) hasSession() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current != nil
}

// send sends resp on the open stream.
func (c *fakeCore) send(t *testing.T, resp *methodv1.ConnectResponse) {
	t.Helper()
	c.mu.Lock()
	s := c.current
	c.mu.Unlock()
	if s == nil {
		t.Fatalf("fake core: no open stream to send on")
	}
	s.sendMu.Lock()
	err := s.stream.Send(resp)
	s.sendMu.Unlock()
	if err != nil {
		t.Fatalf("fake core: send: %v", err)
	}
}

// sendFull sends a FullAssignment holding controllers on the open stream.
func (c *fakeCore) sendFull(t *testing.T, controllers ...*methodv1.Endpoint) {
	t.Helper()
	c.send(t, fullAssignmentResponse(t, controllers...))
}

// sendChange sends an AssignmentChange on the open stream.
func (c *fakeCore) sendChange(t *testing.T, upserted []*methodv1.Endpoint, removed ...string) {
	t.Helper()
	c.send(t, assignmentChangeResponse(t, upserted, removed...))
}

// drop ends the open stream with codes.Unavailable and waits for it to close.
func (c *fakeCore) drop(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	s := c.current
	c.mu.Unlock()
	if s == nil {
		t.Fatalf("fake core: no open stream to drop")
	}
	s.dropOnce.Do(func() {
		close(s.drop)
	})
	waitFor(t, "dropped stream to close", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.current != s
	})
}

// testAssignment is an Endpoint for device id with the given interval.
func testAssignment(id string, interval time.Duration) *methodv1.Endpoint {
	return &methodv1.Endpoint{
		DeviceId:     id,
		PollInterval: durationpb.New(interval),
	}
}

// testMark is a HighWaterMark told apart by its last filename.
func testMark(lastFilename string) *methodv1.HighWaterMark {
	return &methodv1.HighWaterMark{LastFilename: lastFilename}
}

// connectResponseWith sets the named message field of a ConnectResponse.
func connectResponseWith(t *testing.T, field protoreflect.Name, msg proto.Message) *methodv1.ConnectResponse {
	t.Helper()
	resp := &methodv1.ConnectResponse{}
	r := resp.ProtoReflect()
	fd := r.Descriptor().Fields().ByName(field)
	if fd == nil {
		t.Fatalf("ConnectResponse has no field %q", field)
	}
	r.Set(fd, protoreflect.ValueOfMessage(msg.ProtoReflect()))
	return resp
}

// fullAssignmentResponse is a ConnectResponse carrying a FullAssignment.
func fullAssignmentResponse(t *testing.T, controllers ...*methodv1.Endpoint) *methodv1.ConnectResponse {
	t.Helper()
	return connectResponseWith(t, "full_assignment", &methodv1.FullAssignment{Endpoints: controllers})
}

// assignmentChangeResponse is a ConnectResponse carrying an AssignmentChange.
func assignmentChangeResponse(t *testing.T, upserted []*methodv1.Endpoint, removed ...string) *methodv1.ConnectResponse {
	t.Helper()
	change := &methodv1.AssignmentChange{Upserted: upserted, Removed: removed}
	return connectResponseWith(t, "assignment_change", change)
}

// marksFor is the reports for signal id, in order.
func marksFor(reports []*methodv1.MarkReport, id string) []*methodv1.MarkReport {
	var out []*methodv1.MarkReport
	for _, r := range reports {
		if r.GetDeviceId() == id {
			out = append(out, r)
		}
	}
	return out
}

// fakeCollector is a Collector double. By default the nth call for a signal returns the mark
// "<id>-<n>". It can return an error per signal, or block every call until unblock (or the call's
// context ends), and it counts calls, returns and calls in flight.
type fakeCollector struct {
	mu          sync.Mutex
	errs        map[string]error
	release     chan struct{}
	calls       map[string]int
	returned    map[string]int
	inFlight    int
	maxInFlight int
}

var _ Collector = (*fakeCollector)(nil)

func newFakeCollector() *fakeCollector {
	return &fakeCollector{
		errs:     map[string]error{},
		calls:    map[string]int{},
		returned: map[string]int{},
	}
}

// Collect implements Collector.
func (f *fakeCollector) Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	id := a.GetDeviceId()
	f.mu.Lock()
	f.calls[id]++
	n := f.calls[id]
	f.inFlight++
	if f.inFlight > f.maxInFlight {
		f.maxInFlight = f.inFlight
	}
	release := f.release
	f.mu.Unlock()

	var ctxErr error
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			ctxErr = ctx.Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.inFlight--
	f.returned[id]++
	if ctxErr != nil {
		return nil, ctxErr
	}
	if err := f.errs[id]; err != nil {
		return nil, err
	}
	return testMark(fmt.Sprintf("%s-%d", id, n)), nil
}

// setErr makes later calls for signal id fail with err. A nil err makes them succeed again.
func (f *fakeCollector) setErr(id string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.errs, id)
		return
	}
	f.errs[id] = err
}

// block makes every later call wait until unblock or until its context ends.
func (f *fakeCollector) block() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.release == nil {
		f.release = make(chan struct{})
	}
}

// unblock releases every blocked call and stops blocking new ones.
func (f *fakeCollector) unblock() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.release != nil {
		close(f.release)
		f.release = nil
	}
}

// callCount is the number of calls started for signal id.
func (f *fakeCollector) callCount(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id]
}

// returnedCount is the number of calls for signal id that have returned, errors included.
func (f *fakeCollector) returnedCount(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.returned[id]
}

// inFlightCount is the number of calls in progress now.
func (f *fakeCollector) inFlightCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight
}

// maxInFlightCount is the most calls that were ever in progress at once.
func (f *fakeCollector) maxInFlightCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxInFlight
}

// testClientOptions wires a client to core, coll and clk with the test token and default sizes.
func testClientOptions(core *fakeCore, coll *fakeCollector, clk *clocktest.Fake) Options {
	return Options{Dial: core.dial, Token: testToken, Collector: coll, Clock: clk, MethodID: "test_method"}
}

// testRun is a Client whose Run is going in its own goroutine.
type testRun struct {
	client   *Client
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
	err      error
}

// startTestClient builds a Client from opts and runs it until stop or the end of the test.
func startTestClient(t *testing.T, opts Options) *testRun {
	t.Helper()
	c := New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	r := &testRun{client: c, cancel: cancel, done: make(chan error, 1)}
	go func() {
		r.done <- c.Run(ctx)
	}()
	t.Cleanup(func() {
		if err := r.stop(t); err != nil {
			t.Errorf("client Run: %v", err)
		}
	})
	return r
}

// stop cancels Run's context and returns what Run returned. It is safe to call more than once.
func (r *testRun) stop(t *testing.T) error {
	t.Helper()
	r.stopOnce.Do(func() {
		r.cancel()
		select {
		case r.err = <-r.done:
		case <-time.After(testWait):
			r.err = errTestRunHung
			t.Errorf("Run did not return within %v of its context being cancelled", testWait)
		}
	})
	return r.err
}

// sortedAssignment is c.Assignment() sorted.
func sortedAssignment(c *Client) []string {
	ids := slices.Clone(c.Assignment())
	slices.Sort(ids)
	return ids
}

// waitForAssignment waits until the client holds exactly want (which must be sorted).
func waitForAssignment(t *testing.T, c *Client, want ...string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("assignment %v", want), func() bool {
		return slices.Equal(sortedAssignment(c), want)
	})
}
