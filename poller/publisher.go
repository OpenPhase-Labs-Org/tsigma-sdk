package poller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// ErrNoSink reports a Collect while the publisher has no usable sink.
var ErrNoSink = errors.New("poller: no sink")

// fallbackMaxPayload is the NATS server default max payload, used when the
// connection does not yet know the server's limit.
const fallbackMaxPayload = 1 << 20

var (
	_ Collector = (*Publisher)(nil)
	_ SinkUser  = (*Publisher)(nil)
)

// Failure is one record a Source could not decode: the raw record and why.
type Failure struct {
	Raw    string
	Reason string
}

// Source is what a method author writes: Fetch reads one endpoint's raw
// data and Decode turns it into events and per-record failures.
type Source interface {
	Fetch(ctx context.Context, ep *methodv1.Endpoint, now time.Time) ([]byte, error)
	Decode(body []byte, ep *methodv1.Endpoint, now time.Time) ([]bus.Event, []Failure, error)
}

// PublisherOptions configures a Publisher. A nil Clock means clock.Real().
type PublisherOptions struct {
	Source     Source
	Provenance bus.Provenance
	Clock      clock.Clock
}

// Publisher collects from a Source and publishes the decoded events to the
// JetStream sink the core names.
type Publisher struct {
	source     Source
	provenance bus.Provenance
	clock      clock.Clock

	mu   sync.Mutex
	urls string
	nc   *nats.Conn
	js   jetstream.JetStream
}

// NewPublisher returns a Publisher with no sink; UseSink gives it one.
func NewPublisher(opts PublisherOptions) *Publisher {
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real()
	}
	return &Publisher{source: opts.Source, provenance: opts.Provenance, clock: clk}
}

// UseSink connects to the NATS URLs the sink names. The same URLs keep the
// current connection; different URLs replace it and close the old one. A
// bad sink clears the current sink and returns an error wrapping
// bus.ErrBadSink. An unreachable server is not an error: the connection
// keeps retrying.
func (p *Publisher) UseSink(_ context.Context, s *methodv1.Sink) error {
	urls, err := bus.SinkURLs(s)
	if err != nil {
		p.setConn("", nil, nil)
		return err
	}
	p.mu.Lock()
	same := p.nc != nil && p.urls == urls
	p.mu.Unlock()
	if same {
		return nil
	}
	nc, err := nats.Connect(urls, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		p.setConn("", nil, nil)
		return fmt.Errorf("poller: connect sink: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		p.setConn("", nil, nil)
		return fmt.Errorf("poller: jetstream: %w", err)
	}
	p.setConn(urls, nc, js)
	return nil
}

// setConn installs a connection, closing the one it replaces.
func (p *Publisher) setConn(urls string, nc *nats.Conn, js jetstream.JetStream) {
	p.mu.Lock()
	old := p.nc
	p.urls, p.nc, p.js = urls, nc, js
	p.mu.Unlock()
	if old != nil && old != nc {
		old.Close()
	}
}

// Close closes the sink connection, if any. A second Close is safe.
func (p *Publisher) Close() error {
	p.setConn("", nil, nil)
	return nil
}

// Collect fetches endpoint a's data, decodes it and publishes the events to
// the device's event subject. With no usable sink it returns ErrNoSink
// before any fetch.
func (p *Publisher) Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	p.mu.Lock()
	js := p.js
	p.mu.Unlock()
	if js == nil {
		return nil, ErrNoSink
	}
	deviceID := a.GetDeviceId()
	evSubj, err := bus.EventSubject(deviceID)
	if err != nil {
		return nil, fmt.Errorf("poller: %w", err)
	}
	now := p.clock.Now()
	body, err := p.source.Fetch(ctx, a, now)
	if err != nil {
		return nil, err
	}
	events, _, err := p.source.Decode(body, a, now)
	if err != nil {
		return nil, err
	}
	batches, err := bus.Build(deviceID, events, fallbackMaxPayload)
	if err != nil {
		return nil, fmt.Errorf("poller: build batches: %w", err)
	}
	for _, b := range batches {
		data, err := proto.Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("poller: marshal batch: %w", err)
		}
		if err := bus.Publish(ctx, js, p.provenance, evSubj, data, ""); err != nil {
			return nil, err
		}
	}
	return a.GetHighWaterMark(), nil
}
