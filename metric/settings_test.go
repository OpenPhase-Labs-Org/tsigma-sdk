package metric_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric/metrictest"
)

const settingsSchema = `{"type":"object","properties":{"limit":{"type":"integer","default":5}}}`

// settingsSink records the settings a plugin was handed and answers each with
// the next error of errs (nil when it runs out).
type settingsSink struct {
	mu   sync.Mutex
	got  []metric.Settings
	errs []error
}

func (s *settingsSink) handle(_ context.Context, v metric.Settings) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, v)
	if len(s.got) <= len(s.errs) {
		return s.errs[len(s.got)-1]
	}
	return nil
}

func (s *settingsSink) all() []metric.Settings {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]metric.Settings(nil), s.got...)
}

func settingsPlugin(sink *settingsSink) metric.Plugin {
	return metric.Plugin{ID: "x", SettingsSchema: settingsSchema, OnSettings: sink.handle}
}

func TestHelloCarriesTheSettingsSchema(t *testing.T) {
	s := start(t, settingsPlugin(&settingsSink{}))
	if got := s.host.WaitHello(t, 1).GetSettingsSchema(); got != settingsSchema {
		t.Fatalf("schema = %q", got)
	}
}

func TestSettingsReachThePluginAndTheHostIsAnswered(t *testing.T) {
	sink := &settingsSink{}
	s := start(t, settingsPlugin(sink))
	s.host.SendSettings(t, map[string]any{"limit": float64(9)}, 3)
	r := s.host.WaitSettingsResult(t, 1)
	if r.GetRevision() != 3 || !r.GetOk() || r.GetError() != "" {
		t.Fatalf("result = %v", r)
	}
	got := sink.all()
	if len(got) != 1 || got[0].Revision != 3 || got[0].Values["limit"] != float64(9) {
		t.Fatalf("settings = %+v", got)
	}
}

func TestARefusedSettingKeepsTheStreamAndIsReported(t *testing.T) {
	sink := &settingsSink{errs: []error{errors.New("limit too high")}}
	s := start(t, settingsPlugin(sink))
	s.host.SendSettings(t, map[string]any{"limit": float64(99)}, 2)
	r := s.host.WaitSettingsResult(t, 1)
	if r.GetRevision() != 2 || r.GetOk() || r.GetError() != "limit too high" {
		t.Fatalf("result = %v", r)
	}
	s.host.SendSettings(t, map[string]any{"limit": float64(3)}, 3)
	if r := s.host.WaitSettingsResult(t, 2); r.GetRevision() != 3 || !r.GetOk() {
		t.Fatalf("second result = %v", r)
	}
	if n := s.host.Connects(); n != 1 {
		t.Errorf("connects = %d: a refused setting ended the stream", n)
	}
}

func TestSettingsAreResentAfterAReconnect(t *testing.T) {
	sink := &settingsSink{}
	s := start(t, settingsPlugin(sink))
	s.host.SendSettings(t, map[string]any{"limit": float64(4)}, 1)
	s.host.WaitSettingsResult(t, 1)
	s.host.Drop()
	s.host.WaitHello(t, 2)
	s.host.Start(t, "")
	s.host.SendSettings(t, map[string]any{"limit": float64(4)}, 1)
	s.host.WaitSettingsResult(t, 2)
	if got := sink.all(); len(got) != 2 || got[1].Revision != 1 {
		t.Fatalf("settings = %+v", got)
	}
}

func TestSettingsAreHandledBeforeTheNextBatch(t *testing.T) {
	var mu sync.Mutex
	var order []string
	note := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}
	p := metric.Plugin{
		ID: "x", SettingsSchema: settingsSchema,
		OnSettings: func(context.Context, metric.Settings) error {
			time.Sleep(30 * time.Millisecond)
			note("settings")
			return nil
		},
		Feed: metric.FeedFunc(func(context.Context, metric.Batch) error { note("batch"); return nil }),
	}
	s := start(t, p)
	s.host.SendSettings(t, map[string]any{}, 1)
	s.host.SendBatch(t, "1", 0, true, []metric.Event{ev("0042", 1, 1, 1, time.Now())}, nil)
	s.host.WaitAck(t, "1")
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "settings" || order[1] != "batch" {
		t.Fatalf("order = %v", order)
	}
}

func TestSettingsToAPluginWithNoneAreRefused(t *testing.T) {
	s := start(t, metric.Plugin{ID: "x"})
	s.host.SendSettings(t, map[string]any{"a": "b"}, 5)
	r := s.host.WaitSettingsResult(t, 1)
	if r.GetRevision() != 5 || r.GetOk() || r.GetError() == "" {
		t.Fatalf("result = %v", r)
	}
}

func TestRunRefusesBadSettingsDeclarations(t *testing.T) {
	handler := func(context.Context, metric.Settings) error { return nil }
	cases := []struct {
		name string
		p    metric.Plugin
	}{
		{"schema without handler", metric.Plugin{ID: "x", SettingsSchema: settingsSchema}},
		{"handler without schema", metric.Plugin{ID: "x", OnSettings: handler}},
		{"schema that is not json", metric.Plugin{ID: "x", SettingsSchema: "{nope", OnSettings: handler}},
	}
	for _, c := range cases {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := metric.New(metric.Options{Dial: metrictest.New(t).Dial, Plugin: c.p}).Run(ctx)
		cancel()
		if !errors.Is(err, metric.ErrBadPlugin) {
			t.Errorf("%s: Run = %v, want ErrBadPlugin", c.name, err)
		}
	}
}
