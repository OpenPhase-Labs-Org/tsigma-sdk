package poller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
)

type traceKey struct{}

// headersFromContext is a Headers hook that reads a value the test put in the
// context, as a poller's hook reads the span of the collection.
func headersFromContext(ctx context.Context) map[string]string {
	v, _ := ctx.Value(traceKey{}).(string)
	return map[string]string{"traceparent": v, bus.HeaderMethod: "overridden"}
}

func TestPublisherHeadersReachEveryMessageAndNeverReplaceProvenance(t *testing.T) {
	src := newPubSource()
	src.script(pubTestDevice, pubResult{
		body: []byte("payload"), events: pubEvents(1),
		failures: []Failure{{Raw: "bad record", Reason: "unreadable"}},
	})
	h := pubStart(t)
	p := NewPublisher(PublisherOptions{Source: src, Provenance: pubProvenance, Headers: headersFromContext})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	pubUseSink(t, p, h.srv.URL())
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), traceKey{}, "00-abc-def-01"), testWait)
	defer cancel()
	if _, err := p.Collect(ctx, testAssignment(pubTestDevice, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	msgs := pubMsgs(t, h)
	if len(msgs) != 2 {
		t.Fatalf("messages = %d, want a failure and an event batch", len(msgs))
	}
	for _, m := range msgs {
		if got := m.Header.Get("traceparent"); got != "00-abc-def-01" {
			t.Errorf("%s traceparent = %q", m.Subject, got)
		}
		if got := m.Header.Get(bus.HeaderMethod); got != pubProvenance.Method {
			t.Errorf("%s %s = %q, want the provenance's %q", m.Subject, bus.HeaderMethod, got, pubProvenance.Method)
		}
	}
}

func TestPublisherHeadersReachADecodeFailure(t *testing.T) {
	src := newPubSource()
	src.script(pubTestDevice, pubResult{body: []byte("junk"), decodeErr: errors.New("cannot decode")})
	h := pubStart(t)
	p := NewPublisher(PublisherOptions{Source: src, Provenance: pubProvenance, Headers: headersFromContext})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	pubUseSink(t, p, h.srv.URL())
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), traceKey{}, "tp"), testWait)
	defer cancel()
	if _, err := p.Collect(ctx, testAssignment(pubTestDevice, time.Minute)); err == nil {
		t.Fatal("Collect succeeded on a decode error")
	}
	msgs := pubMsgs(t, h)
	if len(msgs) != 1 || msgs[0].Header.Get("traceparent") != "tp" {
		t.Fatalf("messages = %v", msgs)
	}
}

func TestPublisherWithoutAHeadersHookAddsNone(t *testing.T) {
	h, p := pubSetup(t, pubOneEventSource())
	if _, err := pubCollect(p, testAssignment(pubTestDevice, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	for _, m := range pubMsgs(t, h) {
		if got := m.Header.Get("traceparent"); got != "" {
			t.Errorf("traceparent = %q, want none", got)
		}
	}
}
