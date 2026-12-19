package poller

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus/bustest"
)

// A publisher given its own credentials and CA publishes to a server that
// requires both, from a sink that names only the URL.
func TestPublisherSignsInWithItsOwnNATSAuth(t *testing.T) {
	srv, sec := bustest.StartSecure(t)
	auth := bus.NATSAuth{CredsFile: sec.CredsFile, CAFile: sec.CAFile}
	opts, err := auth.Options()
	if err != nil {
		t.Fatalf("Options: %v", err)
	}
	nc, err := nats.Connect(srv.URL(), opts...)
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: pubStreamName, Subjects: []string{bus.EventWildcard, bus.FailWildcard}})
	if err != nil {
		t.Fatalf("CreateOrUpdateStream: %v", err)
	}

	src := newPubSource()
	src.script("s1", pubResult{body: []byte("raw"), events: pubEvents(3)})
	p := NewPublisher(PublisherOptions{Source: src, Provenance: pubProvenance, NATS: auth})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if err := p.UseSink(ctx, bus.NewJetStreamSink(srv.URL())); err != nil {
		t.Fatalf("UseSink: %v", err)
	}
	if _, err := pubCollect(p, testAssignment("s1", 0)); err != nil {
		t.Fatalf("Collect against the secure server: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream Info: %v", err)
	}
	if info.State.Msgs == 0 {
		t.Fatal("nothing published")
	}
}

// A credentials file that cannot be read fails UseSink at once, naming it,
// instead of retrying a connection that can never sign in.
func TestUseSinkRefusesAnUnreadableCredsFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.creds")
	p := NewSpeedPublisher(SpeedPublisherOptions{NATS: bus.NATSAuth{CredsFile: missing}})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	err := p.UseSink(context.Background(), bus.NewJetStreamSink("nats://127.0.0.1:1"))
	if !errors.Is(err, bus.ErrNATSAuth) {
		t.Fatalf("UseSink = %v, want ErrNATSAuth", err)
	}
	if _, js := p.conn(); js != nil {
		t.Fatal("a sink is in use after the refusal")
	}
}
