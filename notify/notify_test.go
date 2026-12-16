package notify

// ASSUMPTIONS:
// - The fake host serves NotifyHostService over bufconn; its Connect records
//   the bearer token and Hello, sends the notifications queued on its out
//   channel and records each Result. endWith ends the current stream with an
//   error.
// - clocktest.Fake fires a timer only when Advance passes it.

import (
	"context"
	"errors"
	"net"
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
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	notifyv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/notify/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

type notifyTestHost struct {
	notifyv1.UnimplementedNotifyHostServiceServer
	out     chan *notifyv1.Notification
	endWith chan error

	mu      sync.Mutex
	tokens  []string
	hellos  []*notifyv1.Hello
	results []*notifyv1.Result
}

func (h *notifyTestHost) Connect(st notifyv1.NotifyHostService_ConnectServer) error {
	md, _ := metadata.FromIncomingContext(st.Context())
	first, err := st.Recv()
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.tokens = append(h.tokens, strings.Join(md.Get("authorization"), ","))
	h.hellos = append(h.hellos, first.GetHello())
	h.mu.Unlock()
	go func() {
		for {
			req, err := st.Recv()
			if err != nil {
				return
			}
			h.mu.Lock()
			h.results = append(h.results, req.GetResult())
			h.mu.Unlock()
		}
	}()
	for {
		select {
		case n := <-h.out:
			if err := st.Send(&notifyv1.ConnectResponse{Payload: &notifyv1.ConnectResponse_Notification{Notification: n}}); err != nil {
				return err
			}
		case err := <-h.endWith:
			return err
		case <-st.Context().Done():
			return st.Context().Err()
		}
	}
}

func (h *notifyTestHost) snapshot() (tokens []string, hellos []*notifyv1.Hello, results []*notifyv1.Result) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.tokens...), append([]*notifyv1.Hello(nil), h.hellos...), append([]*notifyv1.Result(nil), h.results...)
}

func notifyTestWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type notifyTestEnv struct {
	host  *notifyTestHost
	clock *clocktest.Fake
	opts  Options
}

func notifyTestSetup(t *testing.T, deliver func(context.Context, Notification) error) *notifyTestEnv {
	t.Helper()
	h := &notifyTestHost{out: make(chan *notifyv1.Notification, 8), endWith: make(chan error, 1)}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	notifyv1.RegisterNotifyHostServiceServer(gs, h)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	clk := clocktest.NewFake()
	dial := func(context.Context) (grpc.ClientConnInterface, error) {
		return grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	return &notifyTestEnv{host: h, clock: clk, opts: Options{
		Dial:     dial,
		Token:    "secret-token",
		Provider: Provider{ID: "email", Description: "shop list", Version: "1.2", MinSeverity: Critical, Deliver: deliver},
		Clock:    clk,
	}}
}

// notifyTestRun runs c until the test ends and checks Run returned nil.
func notifyTestRun(t *testing.T, c *Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v, want nil after cancel", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Run did not return after cancel")
		}
	})
}

func TestRunRefusesBadOptions(t *testing.T) {
	if err := New(Options{}).Run(context.Background()); !errors.Is(err, ErrNoDial) {
		t.Errorf("no Dial: %v, want ErrNoDial", err)
	}
	env := notifyTestSetup(t, nil)
	if err := New(env.opts).Run(context.Background()); !errors.Is(err, ErrNoProvider) {
		t.Errorf("no Deliver: %v, want ErrNoProvider", err)
	}
	env.opts.Provider.Deliver = func(context.Context, Notification) error { return nil }
	env.opts.Provider.ID = ""
	if err := New(env.opts).Run(context.Background()); !errors.Is(err, ErrNoProvider) {
		t.Errorf("no ID: %v, want ErrNoProvider", err)
	}
}

func TestDeliversAndReportsResults(t *testing.T) {
	var mu sync.Mutex
	var got []Notification
	env := notifyTestSetup(t, func(_ context.Context, n Notification) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, n)
		switch n.Subject {
		case "fail":
			return errors.New("smtp refused")
		case "panic":
			panic("boom")
		}
		return nil
	})
	notifyTestRun(t, New(env.opts))
	md, err := structpb.NewStruct(map[string]any{"count": 3})
	if err != nil {
		t.Fatalf("NewStruct: %v", err)
	}
	at := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)
	env.host.out <- &notifyv1.Notification{Id: 7, Subject: "ok", Message: "body", Severity: notifyv1.Severity_SEVERITY_CRITICAL, AlertType: "stuck_detector", RaisedAt: timestamppb.New(at), Metadata: md}
	env.host.out <- &notifyv1.Notification{Id: 8, Subject: "fail", Severity: notifyv1.Severity_SEVERITY_WARNING, AlertType: "x"}
	env.host.out <- &notifyv1.Notification{Id: 9, Subject: "panic", Severity: notifyv1.Severity_SEVERITY_INFO, AlertType: "x"}
	notifyTestWait(t, "3 results", func() bool { _, _, r := env.host.snapshot(); return len(r) == 3 })

	tokens, hellos, results := env.host.snapshot()
	if tokens[0] != "Bearer secret-token" {
		t.Errorf("authorization = %q", tokens[0])
	}
	if h := hellos[0]; h.GetPluginId() != "email" || h.GetVersion() != "1.2" || h.GetDescription() != "shop list" || h.GetMinSeverity() != notifyv1.Severity_SEVERITY_CRITICAL {
		t.Errorf("hello = %v", h)
	}
	if r := results[0]; r.GetId() != 7 || !r.GetOk() || r.GetError() != "" {
		t.Errorf("result 0 = %v", r)
	}
	if r := results[1]; r.GetId() != 8 || r.GetOk() || r.GetError() != "smtp refused" {
		t.Errorf("result 1 = %v", r)
	}
	if r := results[2]; r.GetId() != 9 || r.GetOk() || !strings.Contains(r.GetError(), "panicked: boom") {
		t.Errorf("result 2 = %v", r)
	}
	mu.Lock()
	defer mu.Unlock()
	n := got[0]
	if n.Severity != Critical || n.Message != "body" || n.AlertType != "stuck_detector" || !n.RaisedAt.Equal(at) || n.Metadata["count"] != float64(3) {
		t.Errorf("first = %+v", n)
	}
	if got[1].Metadata != nil || got[1].Severity != Warning || got[2].Severity != Info {
		t.Errorf("second %+v third %+v", got[1], got[2])
	}
}

func TestDeliverIsBoundedByTimeout(t *testing.T) {
	env := notifyTestSetup(t, func(ctx context.Context, _ Notification) error {
		<-ctx.Done()
		return ctx.Err()
	})
	env.opts.DeliverTimeout = 20 * time.Millisecond
	notifyTestRun(t, New(env.opts))
	env.host.out <- &notifyv1.Notification{Id: 1, Subject: "slow", Severity: notifyv1.Severity_SEVERITY_CRITICAL, AlertType: "x"}
	notifyTestWait(t, "a result", func() bool { _, _, r := env.host.snapshot(); return len(r) == 1 })
	if _, _, r := env.host.snapshot(); r[0].GetOk() || !strings.Contains(r[0].GetError(), "deadline") {
		t.Errorf("result = %v, want a deadline failure", r[0])
	}
}

func TestReconnectsAfterTheStreamEnds(t *testing.T) {
	env := notifyTestSetup(t, func(context.Context, Notification) error { return nil })
	notifyTestRun(t, New(env.opts))
	notifyTestWait(t, "first hello", func() bool { _, h, _ := env.host.snapshot(); return len(h) == 1 })
	env.host.endWith <- status.Error(codes.Unavailable, "host restarting")
	notifyTestWait(t, "backoff timer", func() bool { return env.clock.PendingTimers() == 1 })
	env.clock.Advance(DefaultMinBackoff)
	notifyTestWait(t, "second hello", func() bool { _, h, _ := env.host.snapshot(); return len(h) == 2 })
	env.host.out <- &notifyv1.Notification{Id: 1, Subject: "after", Severity: notifyv1.Severity_SEVERITY_CRITICAL, AlertType: "x"}
	notifyTestWait(t, "a result after reconnect", func() bool { _, _, r := env.host.snapshot(); return len(r) == 1 })
}

func TestSeverityString(t *testing.T) {
	for s, want := range map[Severity]string{Info: "info", Warning: "warning", Critical: "critical", 0: "unspecified"} {
		if s.String() != want {
			t.Errorf("%d.String() = %q, want %q", s, s.String(), want)
		}
	}
	if Severity(0).wire() != notifyv1.Severity_SEVERITY_UNSPECIFIED {
		t.Error("zero MinSeverity is not sent as UNSPECIFIED")
	}
}
