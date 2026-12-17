package poller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

const pstTestSchema = `{"type":"object","properties":{"timeout_s":{"type":"integer","default":5}}}`

// pstTestHandler is an OnSettings that records what it was given, can fail
// and can block until released.
type pstTestHandler struct {
	mu      sync.Mutex
	got     []Settings
	err     error
	hold    chan struct{}
	running int
}

func (h *pstTestHandler) on(_ context.Context, s Settings) error {
	h.mu.Lock()
	h.got = append(h.got, s)
	h.running++
	hold, err := h.hold, h.err
	h.mu.Unlock()
	if hold != nil {
		<-hold
	}
	h.mu.Lock()
	h.running--
	h.mu.Unlock()
	return err
}

func (h *pstTestHandler) calls() []Settings {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Settings(nil), h.got...)
}

func (h *pstTestHandler) isRunning() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.running > 0
}

func (c *fakeCore) settingsResults() []*methodv1.SettingsResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*methodv1.SettingsResult(nil), c.setRes...)
}

func (c *fakeCore) sendSettings(t *testing.T, values map[string]any, revision uint64) {
	t.Helper()
	v, err := structpb.NewStruct(values)
	if err != nil {
		t.Fatalf("settings values: %v", err)
	}
	c.send(t, &methodv1.ConnectResponse{Payload: &methodv1.ConnectResponse_Settings{
		Settings: &methodv1.Settings{Values: v, Revision: revision},
	}})
}

func pstTestOptions(core *fakeCore, coll *fakeCollector, h *pstTestHandler) Options {
	opts := testClientOptions(core, coll, clocktest.NewFake())
	opts.SettingsSchema = pstTestSchema
	opts.OnSettings = h.on
	return opts
}

func pstTestWaitResults(t *testing.T, core *fakeCore, n int) []*methodv1.SettingsResult {
	t.Helper()
	waitFor(t, "settings results", func() bool { return len(core.settingsResults()) >= n })
	return core.settingsResults()
}

func TestSettingsSchemaSentInHello(t *testing.T) {
	core := newFakeCore(t)
	startTestClient(t, pstTestOptions(core, newFakeCollector(), &pstTestHandler{}))
	waitFor(t, "hello", func() bool { return core.helloCount() >= 1 })
	if got := core.helloList()[0].GetSettingsSchema(); got != pstTestSchema {
		t.Fatalf("Hello settings_schema = %q, want %q", got, pstTestSchema)
	}
}

func TestSettingsOptionsRefused(t *testing.T) {
	h := &pstTestHandler{}
	for _, tc := range []struct {
		name   string
		schema string
		on     func(context.Context, Settings) error
	}{
		{name: "schema without handler", schema: pstTestSchema},
		{name: "handler without schema", on: h.on},
		{name: "schema not JSON", schema: "{not json", on: h.on},
		{name: "schema not an object", schema: `["a"]`, on: h.on},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := newFakeCore(t)
			opts := testClientOptions(core, newFakeCollector(), clocktest.NewFake())
			opts.SettingsSchema, opts.OnSettings = tc.schema, tc.on
			ctx, cancel := context.WithTimeout(context.Background(), testWait)
			defer cancel()
			if err := New(opts).Run(ctx); !errors.Is(err, ErrBadSettings) {
				t.Fatalf("Run = %v, want ErrBadSettings", err)
			}
			if n := core.attemptCount(); n != 0 {
				t.Fatalf("Connect attempts = %d, want 0", n)
			}
		})
	}
}

func TestSettingsAppliedBeforeAssignment(t *testing.T) {
	core := newFakeCore(t)
	h := &pstTestHandler{}
	startTestClient(t, pstTestOptions(core, newFakeCollector(), h))
	waitFor(t, "stream", core.hasSession)
	core.sendSettings(t, map[string]any{"timeout_s": 7}, 3)

	res := pstTestWaitResults(t, core, 1)
	if res[0].GetRevision() != 3 || !res[0].GetOk() || res[0].GetError() != "" {
		t.Fatalf("SettingsResult = %v, want revision 3 ok", res[0])
	}
	got := h.calls()
	if len(got) != 1 || got[0].Revision != 3 || got[0].Values["timeout_s"] != float64(7) {
		t.Fatalf("OnSettings calls = %+v, want one with revision 3 and timeout_s 7", got)
	}
}

func TestSettingsAppliedAfterAssignment(t *testing.T) {
	core := newFakeCore(t)
	h := &pstTestHandler{err: errors.New("timeout_s out of range")}
	startTestClient(t, pstTestOptions(core, newFakeCollector(), h))
	waitFor(t, "stream", core.hasSession)
	core.sendFull(t)
	core.sendSettings(t, map[string]any{"timeout_s": 900}, 4)

	res := pstTestWaitResults(t, core, 1)
	if res[0].GetRevision() != 4 || res[0].GetOk() || res[0].GetError() != "timeout_s out of range" {
		t.Fatalf("SettingsResult = %v, want revision 4 refused with the handler's error", res[0])
	}
}

func TestSettingsWithoutHandlerRefused(t *testing.T) {
	core := newFakeCore(t)
	startTestClient(t, testClientOptions(core, newFakeCollector(), clocktest.NewFake()))
	waitFor(t, "stream", core.hasSession)
	core.sendSettings(t, map[string]any{}, 1)

	res := pstTestWaitResults(t, core, 1)
	if res[0].GetRevision() != 1 || res[0].GetOk() || res[0].GetError() == "" {
		t.Fatalf("SettingsResult = %v, want revision 1 refused with a reason", res[0])
	}
}

func TestSettingsWaitForCollectInFlight(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	coll.block()
	h := &pstTestHandler{}
	startTestClient(t, pstTestOptions(core, coll, h))
	waitFor(t, "stream", core.hasSession)
	core.sendFull(t, testAssignment("sig-1", time.Minute))
	waitFor(t, "collect started", func() bool { return coll.inFlightCount() == 1 })

	core.sendSettings(t, map[string]any{}, 2)
	time.Sleep(testSettle)
	if len(h.calls()) != 0 {
		t.Fatal("OnSettings ran while a collect was in flight")
	}
	coll.unblock()
	res := pstTestWaitResults(t, core, 1)
	if !res[0].GetOk() || res[0].GetRevision() != 2 {
		t.Fatalf("SettingsResult = %v, want revision 2 ok", res[0])
	}
}

func TestSettingsHoldCollects(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	h := &pstTestHandler{hold: make(chan struct{})}
	startTestClient(t, pstTestOptions(core, coll, h))
	waitFor(t, "stream", core.hasSession)
	core.sendSettings(t, map[string]any{}, 2)
	waitFor(t, "handler running", h.isRunning)

	core.sendFull(t, testAssignment("sig-1", time.Minute))
	time.Sleep(testSettle)
	if n := coll.callCount("sig-1"); n != 0 {
		t.Fatalf("Collect calls while settings apply = %d, want 0", n)
	}
	close(h.hold)
	waitFor(t, "collect after settings", func() bool { return coll.callCount("sig-1") == 1 })
	pstTestWaitResults(t, core, 1)
}

func TestServeDeclaresAndAppliesSettings(t *testing.T) {
	core, addr := serveCoreStart(t)
	h := &pstTestHandler{}
	info := Info{Description: serveInfo.Description, Version: serveInfo.Version, SettingsSchema: pstTestSchema, OnSettings: h.on}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, serveSettings(addr), newFakeCollector(), info) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(testWait):
			t.Error("Serve did not return after cancel")
		}
	}()

	waitFor(t, "a Hello", func() bool { return len(core.helloList()) > 0 })
	if got := core.helloList()[0].GetSettingsSchema(); got != pstTestSchema {
		t.Fatalf("Hello settings_schema = %q, want %q", got, pstTestSchema)
	}
	core.sendSettings(t, map[string]any{"timeout_s": 6}, 8)
	if res := pstTestWaitResults(t, core, 1); !res[0].GetOk() || res[0].GetRevision() != 8 {
		t.Fatalf("SettingsResult = %v, want revision 8 ok", res[0])
	}
	if got := h.calls(); len(got) != 1 || got[0].Values["timeout_s"] != float64(6) {
		t.Fatalf("OnSettings calls = %+v, want one with timeout_s 6", got)
	}
}
