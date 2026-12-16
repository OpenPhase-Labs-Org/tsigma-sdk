package metric_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric/metrictest"
)

// started is a running client against a fake host.
type started struct {
	host   *metrictest.Host
	client *metric.Client
	stop   func()
}

// start runs a client for p against a fresh fake host with a short real
// backoff and returns once the host has received its Hello and sent Start.
func start(t *testing.T, p metric.Plugin, mod ...func(*metric.Options)) *started {
	t.Helper()
	h := metrictest.New(t)
	opts := metric.Options{
		Dial: h.Dial, Token: metrictest.Token, Plugin: p,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
	}
	for _, m := range mod {
		m(&opts)
	}
	c := metric.New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	stop := func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(metrictest.Wait):
			t.Errorf("Run did not return after cancel")
		}
	}
	t.Cleanup(stop)
	h.WaitHello(t, 1)
	h.Start(t, "")
	return &started{host: h, client: c, stop: stop}
}

func ev(sig string, code, param uint32, seq uint64, at time.Time) metric.Event {
	return metric.Event{SignalID: sig, Time: at, Code: code, Param: param, Sequence: seq}
}

var t0 = time.Date(2026, 3, 4, 5, 6, 7, 123000000, time.UTC)

// recorder is a Feed that records the batches it was given.
type recorder struct {
	mu      sync.Mutex
	batches []metric.Batch
	err     func(metric.Batch) error
}

func (r *recorder) Handle(_ context.Context, b metric.Batch) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, b)
	if r.err != nil {
		return r.err(b)
	}
	return nil
}

func (r *recorder) all() []metric.Batch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]metric.Batch(nil), r.batches...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(metrictest.Wait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func settle() { time.Sleep(40 * time.Millisecond) }

func TestHelloDescribesThePlugin(t *testing.T) {
	p := metric.Plugin{
		ID: "demo", Description: "a demo", Version: "1.2.3",
		Scopes: []metric.DeviceScope{metric.ScopeController},
		Events: []metric.Selector{{Code: 82, Params: []uint32{1, 2}}, {Code: 131}},
		Reports: []metric.Report{{
			Name: "r1", Description: "first", Category: metric.CategoryStandard, Time: metric.TimeFast,
			Export: []string{"ndjson"},
			Params: []metric.Param{
				{Name: "signal", Type: metric.TypeSignalID, Required: true, Description: "the signal"},
				{Name: "bin", Type: metric.TypeString, Enum: []string{"15min", "hour"}, Default: "hour"},
				{Name: "channels", Type: metric.TypeInt, List: true},
			},
			Run: func(context.Context, metric.Request) (*metric.Table, error) { return metric.NewTable(), nil },
		}},
	}
	s := start(t, p)
	h := s.host.WaitHello(t, 1)
	if h.GetPluginId() != "demo" || h.GetDescription() != "a demo" || h.GetVersion() != "1.2.3" {
		t.Fatalf("hello = %v", h)
	}
	if len(h.GetScopes()) != 1 || h.GetScopes()[0] != metric.ScopeController {
		t.Fatalf("scopes = %v", h.GetScopes())
	}
	if len(h.GetEvents()) != 2 || h.GetEvents()[0].GetCode() != 82 || len(h.GetEvents()[0].GetParams()) != 2 ||
		h.GetEvents()[0].GetParams()[1] != 2 || h.GetEvents()[1].GetCode() != 131 || len(h.GetEvents()[1].GetParams()) != 0 {
		t.Fatalf("events = %v", h.GetEvents())
	}
	if len(h.GetReports()) != 1 {
		t.Fatalf("reports = %v", h.GetReports())
	}
	r := h.GetReports()[0]
	if r.GetName() != "r1" || r.GetDescription() != "first" || r.GetCategory() != metric.CategoryStandard ||
		r.GetEstimatedTime() != metric.TimeFast || !r.GetSupportsExport() ||
		strings.Join(r.GetExportFormats(), ",") != "csv,json,ndjson" {
		t.Fatalf("report = %v", r)
	}
	if len(r.GetParams()) != 3 {
		t.Fatalf("params = %v", r.GetParams())
	}
	sig, bin, ch := r.GetParams()[0], r.GetParams()[1], r.GetParams()[2]
	if sig.GetName() != "signal" || sig.GetType() != metric.TypeSignalID || !sig.GetRequired() || sig.GetDescription() != "the signal" || sig.GetList() {
		t.Fatalf("signal param = %v", sig)
	}
	if bin.GetType() != metric.TypeString || strings.Join(bin.GetEnumValues(), ",") != "15min,hour" || bin.GetDefault().GetStringValue() != "hour" || bin.GetRequired() {
		t.Fatalf("bin param = %v", bin)
	}
	if ch.GetType() != metric.TypeInt || !ch.GetList() || ch.GetDefault() != nil {
		t.Fatalf("channels param = %v", ch)
	}
}

func TestTheTokenIsSentAndABadOneIsRefused(t *testing.T) {
	h := metrictest.New(t)
	c := metric.New(metric.Options{Dial: h.Dial, Token: "wrong", Plugin: metric.Plugin{ID: "demo"}, MinBackoff: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	waitFor(t, "a refused stream", func() bool { return h.BadAuths() >= 2 })
	if h.Connects() != 0 {
		t.Fatalf("a stream with a bad token was accepted")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestAPositionIsAckedAfterItsFinalPart(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	zones := map[string]string{"1001": "America/New_York"}
	s.host.SendBatch(t, "7", 0, false, []metric.Event{ev("1001", 82, 3, 1, t0)}, zones)
	s.host.SendBatch(t, "7", 1, true, []metric.Event{ev("1001", 82, 4, 2, t0.Add(time.Second))}, zones)
	s.host.WaitAck(t, "7")
	got := rec.all()
	if len(got) != 2 {
		t.Fatalf("batches = %+v", got)
	}
	if got[0].Position != "7" || got[0].Part != 0 || got[0].Final || got[1].Part != 1 || !got[1].Final {
		t.Fatalf("batches = %+v", got)
	}
	if len(got[0].Events) != 1 || got[0].Events[0] != ev("1001", 82, 3, 1, t0) {
		t.Fatalf("events = %+v", got[0].Events)
	}
	if got[0].SignalTimeZones["1001"] != "America/New_York" || !got[0].CommittedAt.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("batch = %+v", got[0])
	}
	if acks := s.host.Acks(); len(acks) != 1 || acks[0] != "7" {
		t.Fatalf("acks = %v, want exactly one, after the final part", acks)
	}
}

func TestANonFinalPartIsNotAcked(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	s.host.SendBatch(t, "1", 0, false, []metric.Event{ev("1001", 82, 3, 1, t0)}, nil)
	waitFor(t, "the part to be handled", func() bool { return len(rec.all()) == 1 })
	settle()
	if acks := s.host.Acks(); len(acks) != 0 {
		t.Fatalf("acks = %v before the final part", acks)
	}
}

func TestPositionsAreHandledAndAckedInOrder(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	for i := 1; i <= 5; i++ {
		s.host.SendBatch(t, fmt.Sprint(i), 0, true, []metric.Event{ev("1001", 82, 1, uint64(i), t0)}, nil)
	}
	s.host.WaitAck(t, "5")
	if acks := strings.Join(s.host.Acks(), ","); acks != "1,2,3,4,5" {
		t.Fatalf("acks = %s", acks)
	}
	for i, b := range rec.all() {
		if b.Position != fmt.Sprint(i+1) {
			t.Fatalf("batch %d is position %s", i, b.Position)
		}
	}
}

func TestAFeedErrorEndsTheStreamWithoutAckAndTheHostReplays(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	rec := &recorder{err: func(b metric.Batch) error {
		if fail.Load() {
			return errors.New("disk full")
		}
		return nil
	}}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	s.host.SendBatch(t, "1", 0, true, []metric.Event{ev("1001", 82, 3, 1, t0)}, nil)
	waitFor(t, "a reconnect", func() bool { return s.host.Connects() >= 2 })
	if acks := s.host.Acks(); len(acks) != 0 {
		t.Fatalf("acks = %v after a failed Handle", acks)
	}
	fail.Store(false)
	s.host.WaitHello(t, 2)
	s.host.Start(t, "")
	s.host.SendBatch(t, "1", 0, true, []metric.Event{ev("1001", 82, 3, 1, t0)}, nil)
	s.host.WaitAck(t, "1")
}

func TestUndecodableEventsEndTheStreamWithoutAck(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	s.host.SendRawBatch(t, &metricv1.CommittedBatch{Position: "1", Final: true, EventsArrowIpc: []byte("not arrow")})
	waitFor(t, "a reconnect", func() bool { return s.host.Connects() >= 2 })
	if len(rec.all()) != 0 || len(s.host.Acks()) != 0 {
		t.Fatalf("batches %v acks %v for an undecodable batch", rec.all(), s.host.Acks())
	}
}

func TestWithoutAFeedBatchesAreAckedUnread(t *testing.T) {
	s := start(t, metric.Plugin{ID: "demo"})
	s.host.SendRawBatch(t, &metricv1.CommittedBatch{Position: "9", Final: true, EventsArrowIpc: []byte("ignored")})
	s.host.WaitAck(t, "9")
}

func TestTheClientReconnectsAfterTheHostDropsTheStream(t *testing.T) {
	s := start(t, metric.Plugin{ID: "demo"})
	s.host.Drop()
	waitFor(t, "a second stream", func() bool { return s.host.Connects() == 2 })
	s.host.WaitHello(t, 2)
	s.host.Start(t, "5")
	s.host.SendBatch(t, "6", 0, true, nil, nil)
	s.host.WaitAck(t, "6")
}

func TestReconnectBackoffDoublesToItsCapAndResetsAfterProgress(t *testing.T) {
	clk := clocktest.NewFake()
	h := metrictest.New(t)
	c := metric.New(metric.Options{
		Dial: h.Dial, Token: "wrong", Plugin: metric.Plugin{ID: "demo"}, Clock: clk,
		MinBackoff: time.Second, MaxBackoff: 4 * time.Second,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v", err)
		}
	}()
	step := func(wait time.Duration, attempts int) {
		t.Helper()
		waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
		clk.Advance(wait - time.Millisecond)
		settle()
		if h.BadAuths() != attempts {
			t.Fatalf("attempts = %d before the wait of %v ended, want %d", h.BadAuths(), wait, attempts)
		}
		clk.Advance(time.Millisecond)
		waitFor(t, "the next attempt", func() bool { return h.BadAuths() == attempts+1 })
	}
	waitFor(t, "the first attempt", func() bool { return h.BadAuths() == 1 })
	step(time.Second, 1)
	step(2*time.Second, 2)
	step(4*time.Second, 3)
	step(4*time.Second, 4)
}

func TestHealthIsSentAtStartAndOnChangeOnly(t *testing.T) {
	clk := clocktest.NewFake()
	var bad atomic.Value
	bad.Store("")
	p := metric.Plugin{ID: "demo", Health: func(context.Context) error {
		if s := bad.Load().(string); s != "" {
			return errors.New(s)
		}
		return nil
	}}
	s := start(t, p, func(o *metric.Options) { o.Clock = clk; o.HealthInterval = 10 * time.Second })
	if h := s.host.WaitHealth(t, 1); !h.GetHealthy() || h.GetDetail() != "" {
		t.Fatalf("first health = %v", h)
	}
	waitFor(t, "the health timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(10 * time.Second)
	waitFor(t, "the health timer again", func() bool { return clk.PendingTimers() == 1 })
	settle()
	if n := len(s.host.Healths()); n != 1 {
		t.Fatalf("%d health messages after an unchanged check, want 1", n)
	}
	bad.Store("database down")
	clk.Advance(10 * time.Second)
	if h := s.host.WaitHealth(t, 2); h.GetHealthy() || h.GetDetail() != "database down" {
		t.Fatalf("second health = %v", h)
	}
	waitFor(t, "the health timer again", func() bool { return clk.PendingTimers() == 1 })
	bad.Store("database slow")
	clk.Advance(10 * time.Second)
	if h := s.host.WaitHealth(t, 3); h.GetHealthy() || h.GetDetail() != "database slow" {
		t.Fatalf("a new detail must be sent: third health = %v", h)
	}
	waitFor(t, "the health timer again", func() bool { return clk.PendingTimers() == 1 })
	bad.Store("")
	clk.Advance(10 * time.Second)
	if h := s.host.WaitHealth(t, 4); !h.GetHealthy() {
		t.Fatalf("fourth health = %v", h)
	}
}

func TestRunRefusesABadSetup(t *testing.T) {
	ok := func(context.Context, metric.Request) (*metric.Table, error) { return nil, nil }
	cases := []struct {
		name string
		opts metric.Options
		want error
	}{
		{"no dial", metric.Options{Plugin: metric.Plugin{ID: "x"}}, metric.ErrNoDial},
		{"no id", metric.Options{Dial: metrictest.New(t).Dial}, metric.ErrNoPlugin},
		{"unnamed report", metric.Options{Dial: metrictest.New(t).Dial, Plugin: metric.Plugin{ID: "x", Reports: []metric.Report{{Run: ok}}}}, metric.ErrBadPlugin},
		{"report without run", metric.Options{Dial: metrictest.New(t).Dial, Plugin: metric.Plugin{ID: "x", Reports: []metric.Report{{Name: "a"}}}}, metric.ErrBadPlugin},
		{"repeated report", metric.Options{Dial: metrictest.New(t).Dial, Plugin: metric.Plugin{ID: "x", Reports: []metric.Report{{Name: "a", Run: ok}, {Name: "a", Run: ok}}}}, metric.ErrBadPlugin},
	}
	for _, c := range cases {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := metric.New(c.opts).Run(ctx)
		cancel()
		if !errors.Is(err, c.want) {
			t.Errorf("%s: Run = %v, want %v", c.name, err, c.want)
		}
	}
}

func TestDefaultBackoffStartsAtOneSecondDoublesAndCapsAtThirty(t *testing.T) {
	clk := clocktest.NewFake()
	h := metrictest.New(t)
	c := metric.New(metric.Options{Dial: h.Dial, Token: "wrong", Plugin: metric.Plugin{ID: "demo"}, Clock: clk})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v", err)
		}
	}()
	attempts := 1
	waitFor(t, "the first attempt", func() bool { return h.BadAuths() == attempts })
	for _, wait := range []time.Duration{1, 2, 4, 8, 16, 30, 30} {
		d := wait * time.Second
		waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
		clk.Advance(d - time.Millisecond)
		settle()
		if h.BadAuths() != attempts {
			t.Fatalf("attempt %d came before the wait of %v ended", attempts+1, d)
		}
		clk.Advance(time.Millisecond)
		attempts++
		waitFor(t, "the next attempt", func() bool { return h.BadAuths() == attempts })
	}
}

func TestBackoffResetsAfterAStreamMakesProgress(t *testing.T) {
	clk := clocktest.NewFake()
	h := metrictest.New(t)
	h.RefuseNext(2)
	c := metric.New(metric.Options{Dial: h.Dial, Token: metrictest.Token, Plugin: metric.Plugin{ID: "demo"}, Clock: clk,
		MinBackoff: time.Second, MaxBackoff: 30 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v", err)
		}
	}()
	waitFor(t, "the first refusal", func() bool { return h.BadAuths() == 1 })
	waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(time.Second)
	waitFor(t, "the second refusal", func() bool { return h.BadAuths() == 2 })
	waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(2 * time.Second)
	h.WaitHello(t, 1)
	h.Start(t, "")
	h.SendBatch(t, "1", 0, true, nil, nil)
	h.WaitAck(t, "1")
	h.Drop()
	waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(time.Second)
	waitFor(t, "a reconnect after the minimum wait", func() bool { return h.Connects() == 2 })
}

func TestBackoffDoesNotResetWithoutProgress(t *testing.T) {
	clk := clocktest.NewFake()
	h := metrictest.New(t)
	c := metric.New(metric.Options{Dial: h.Dial, Token: metrictest.Token, Plugin: metric.Plugin{ID: "demo"}, Clock: clk,
		MinBackoff: time.Second, MaxBackoff: 30 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v", err)
		}
	}()
	h.WaitHello(t, 1)
	h.Drop() // a stream that never acknowledged anything
	waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(time.Second)
	waitFor(t, "the second stream", func() bool { return h.Connects() == 2 })
	h.Drop()
	waitFor(t, "a timer", func() bool { return clk.PendingTimers() == 1 })
	clk.Advance(time.Second)
	settle()
	if h.Connects() != 2 {
		t.Fatalf("%d streams: the second wait must be 2s, not 1s", h.Connects())
	}
	clk.Advance(time.Second)
	waitFor(t, "the third stream", func() bool { return h.Connects() == 3 })
}

func TestASecondStartDoesNotStartASecondHealthLoop(t *testing.T) {
	s := start(t, metric.Plugin{ID: "demo"})
	s.host.WaitHealth(t, 1)
	s.host.Start(t, "")
	s.host.Start(t, "")
	settle()
	if n := len(s.host.Healths()); n != 1 {
		t.Fatalf("%d health messages, want 1", n)
	}
}

func TestASpeedBatchIsDecodedAndItsScopeExposed(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec, Scopes: []metric.DeviceScope{metric.ScopeSensor}})
	in := []metric.SpeedReading{{SignalID: "1001", Time: t0, DetectorID: "z1", MPH: 40, KPH: 64}}
	s.host.SendSpeedBatch(t, "3", 0, true, in, nil)
	s.host.WaitAck(t, "3")
	s.host.SendBatch(t, "4", 0, true, []metric.Event{ev("1001", 82, 3, 1, t0)}, nil)
	s.host.WaitAck(t, "4")
	got := rec.all()
	if len(got) != 2 {
		t.Fatalf("batches = %+v", got)
	}
	if got[0].Scope != metric.ScopeSensor || len(got[0].Speed) != 1 || got[0].Speed[0] != in[0] || len(got[0].Events) != 0 {
		t.Fatalf("speed batch = %+v", got[0])
	}
	if got[1].Scope != metric.ScopeController || len(got[1].Events) != 1 || len(got[1].Speed) != 0 {
		t.Fatalf("event batch = %+v", got[1])
	}
}

func TestABadSpeedBatchEndsTheStreamUnacked(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec, Scopes: []metric.DeviceScope{metric.ScopeSensor}})
	s.host.SendRawBatch(t, &metricv1.CommittedBatch{Position: "5", Final: true, Scope: metricv1.DeviceScope_DEVICE_SCOPE_SENSOR, EventsArrowIpc: []byte("bad")})
	waitFor(t, "a second stream", func() bool { return s.host.Connects() == 2 })
	if acks := s.host.Acks(); len(acks) != 0 {
		t.Fatalf("acks = %v", acks)
	}
}
