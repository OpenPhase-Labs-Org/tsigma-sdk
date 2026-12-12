// ASSUMPTIONS:
//   - Collect publishes one event batch per small event set to bus.EventSubject(deviceID), so one
//     collect of one event stores exactly one message (TSIGMA's MaxTime collector behaviour).
//   - &methodv1.Sink{} (no destination) and bus.NewJetStreamSink() (no URLs, returns nil) are the
//     "JetStream sink with no URLs" cases expressible with the stated API.
//   - After Close, Collect has no usable sink and returns ErrNoSink (Close clears the connection).
package poller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus/bustest"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

const pubTestDevice = "dev-1"

func pubOneEventSource() *pubSource {
	src := newPubSource()
	src.script(pubTestDevice, pubResult{body: []byte("payload"), events: pubEvents(1)})
	return src
}

func TestPublisherCollectNoSinkNoFetch(t *testing.T) {
	src := pubOneEventSource()
	p := pubNewPublisher(t, src, clocktest.NewFake())

	_, err := pubCollect(p, testAssignment(pubTestDevice, time.Minute))
	if !errors.Is(err, ErrNoSink) {
		t.Fatalf("Collect without sink: err = %v, want ErrNoSink", err)
	}
	if n := src.fetchCount(pubTestDevice); n != 0 {
		t.Fatalf("Fetch calls = %d, want 0", n)
	}
	if n := src.decodeCount(pubTestDevice); n != 0 {
		t.Fatalf("Decode calls = %d, want 0", n)
	}
}

func TestPublisherUseSinkConnects(t *testing.T) {
	src := pubOneEventSource()
	h, p := pubSetup(t, src)

	if _, err := pubCollect(p, testAssignment(pubTestDevice, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if n := src.fetchCount(pubTestDevice); n != 1 {
		t.Fatalf("Fetch calls = %d, want 1", n)
	}
	subject, err := bus.EventSubject(pubTestDevice)
	if err != nil {
		t.Fatalf("EventSubject: %v", err)
	}
	msgs := pubMsgs(t, h)
	if len(msgs) != 1 {
		t.Fatalf("stored messages = %d, want 1", len(msgs))
	}
	if got := pubSubjectMsgs(msgs, subject); len(got) != 1 {
		t.Fatalf("messages on %s = %d, want 1", subject, len(got))
	}
}

func TestPublisherUseSinkBadSinkErrors(t *testing.T) {
	cases := []struct {
		name string
		sink *methodv1.Sink
	}{
		{name: "nil", sink: nil},
		{name: "no destination", sink: &methodv1.Sink{}},
		{name: "no urls", sink: bus.NewJetStreamSink()},
		{name: "host", sink: &methodv1.Sink{Destination: &methodv1.Sink_Host{Host: &methodv1.HostSink{}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := pubNewPublisher(t, newPubSource(), nil)
			ctx, cancel := context.WithTimeout(context.Background(), testWait)
			defer cancel()
			err := p.UseSink(ctx, tc.sink)
			if !errors.Is(err, bus.ErrBadSink) {
				t.Fatalf("UseSink(%s): err = %v, want ErrBadSink", tc.name, err)
			}
		})
	}
}

func TestPublisherUseSinkBadClearsSink(t *testing.T) {
	cases := []struct {
		name string
		sink *methodv1.Sink
	}{
		{name: "nil", sink: nil},
		{name: "no urls", sink: bus.NewJetStreamSink()},
		{name: "host", sink: &methodv1.Sink{Destination: &methodv1.Sink_Host{Host: &methodv1.HostSink{}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := pubOneEventSource()
			_, p := pubSetup(t, src)

			ctx, cancel := context.WithTimeout(context.Background(), testWait)
			defer cancel()
			if err := p.UseSink(ctx, tc.sink); !errors.Is(err, bus.ErrBadSink) {
				t.Fatalf("UseSink(%s): err = %v, want ErrBadSink", tc.name, err)
			}
			_, err := pubCollect(p, testAssignment(pubTestDevice, time.Minute))
			if !errors.Is(err, ErrNoSink) {
				t.Fatalf("Collect after bad sink: err = %v, want ErrNoSink", err)
			}
			if n := src.fetchCount(pubTestDevice); n != 0 {
				t.Fatalf("Fetch calls = %d, want 0", n)
			}
		})
	}
}

func TestPublisherUseSinkUnreachableNoError(t *testing.T) {
	srv := bustest.Start(t)
	url := srv.URL()
	srv.Stop()

	src := pubOneEventSource()
	p := pubNewPublisher(t, src, nil)
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	if err := p.UseSink(ctx, bus.NewJetStreamSink(url)); err != nil {
		t.Fatalf("UseSink(unreachable): err = %v, want nil", err)
	}

	cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
	defer ccancel()
	_, err := p.Collect(cctx, testAssignment(pubTestDevice, time.Minute))
	if err == nil {
		t.Fatal("Collect against an unreachable server: err = nil, want an error")
	}
	if errors.Is(err, ErrNoSink) {
		t.Fatalf("Collect against an unreachable server: err = %v, must not be ErrNoSink", err)
	}
}

func TestPublisherUseSinkSameURLsKeeps(t *testing.T) {
	src := pubOneEventSource()
	h, p := pubSetup(t, src)
	ep := testAssignment(pubTestDevice, time.Minute)

	if _, err := pubCollect(p, ep); err != nil {
		t.Fatalf("first Collect: %v", err)
	}
	pubUseSink(t, p, h.srv.URL())
	if _, err := pubCollect(p, ep); err != nil {
		t.Fatalf("Collect after same-URL UseSink: %v", err)
	}
	if n := len(pubMsgs(t, h)); n != 2 {
		t.Fatalf("stored messages = %d, want 2", n)
	}
	if n := src.fetchCount(pubTestDevice); n != 2 {
		t.Fatalf("Fetch calls = %d, want 2", n)
	}
}

func TestPublisherUseSinkNewURLsReplace(t *testing.T) {
	src := pubOneEventSource()
	first, p := pubSetup(t, src)
	second := pubStart(t)
	ep := testAssignment(pubTestDevice, time.Minute)

	if _, err := pubCollect(p, ep); err != nil {
		t.Fatalf("Collect on first server: %v", err)
	}
	old := pubConn(p)
	pubUseSink(t, p, second.srv.URL())
	if !old.IsClosed() {
		t.Fatalf("connection to the first server is still open after the sink changed")
	}
	if _, err := pubCollect(p, ep); err != nil {
		t.Fatalf("Collect on second server: %v", err)
	}
	if n := len(pubMsgs(t, first)); n != 1 {
		t.Fatalf("first server messages = %d, want 1", n)
	}
	if n := len(pubMsgs(t, second)); n != 1 {
		t.Fatalf("second server messages = %d, want 1", n)
	}
}

func TestPublisherCloseWithoutSink(t *testing.T) {
	p := NewPublisher(PublisherOptions{Source: newPubSource(), Provenance: pubProvenance})
	if err := p.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestPublisherCloseClosesSink(t *testing.T) {
	h := pubStart(t)
	src := pubOneEventSource()
	p := NewPublisher(PublisherOptions{Source: src, Provenance: pubProvenance})
	pubUseSink(t, p, h.srv.URL())
	nc := pubConn(p)

	if err := p.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if !nc.IsClosed() {
		t.Fatalf("sink connection is still open after Close")
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	_, err := pubCollect(p, testAssignment(pubTestDevice, time.Minute))
	if !errors.Is(err, ErrNoSink) {
		t.Fatalf("Collect after Close: err = %v, want ErrNoSink", err)
	}
	if n := src.fetchCount(pubTestDevice); n != 0 {
		t.Fatalf("Fetch calls = %d, want 0", n)
	}
}

// pubConn is the publisher's current sink connection, nil when it has none.
func pubConn(p *Publisher) *nats.Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nc
}
