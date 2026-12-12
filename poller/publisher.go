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
	"google.golang.org/protobuf/types/known/timestamppb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// ErrNoSink reports a Collect while the publisher has no usable sink.
var ErrNoSink = errors.New("poller: no sink")

// headerRoom is the part of the NATS max payload kept free for headers.
const headerRoom = 4096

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

// Collect fetches endpoint a's data, decodes it and publishes it: a decode
// error sends the whole body, and each per-record failure its raw record, to
// the device's failure subject; the events go to its event subject in
// batches. It returns the mark only after every publish is acked; with no
// events it returns the incoming mark unchanged. With no usable sink it
// returns ErrNoSink before any fetch.
func (p *Publisher) Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	p.mu.Lock()
	nc, js := p.nc, p.js
	p.mu.Unlock()
	if js == nil {
		return nil, ErrNoSink
	}
	deviceID := a.GetDeviceId()
	evSubj, err := bus.EventSubject(deviceID)
	if err != nil {
		return nil, fmt.Errorf("poller: %w", err)
	}
	failSubj, err := bus.FailSubject(deviceID)
	if err != nil {
		return nil, fmt.Errorf("poller: %w", err)
	}

	now := p.clock.Now()
	body, err := p.source.Fetch(ctx, a, now)
	if err != nil {
		return nil, err
	}
	events, failures, err := p.source.Decode(body, a, now)
	if err != nil {
		if perr := bus.Publish(ctx, js, p.provenance, failSubj, body, err.Error()); perr != nil {
			return nil, errors.Join(err, perr)
		}
		return nil, err
	}
	for _, f := range failures {
		if err := bus.Publish(ctx, js, p.provenance, failSubj, []byte(f.Raw), f.Reason); err != nil {
			return nil, err
		}
	}
	if len(events) == 0 {
		return a.GetHighWaterMark(), nil
	}

	limit := int(nc.MaxPayload())
	if limit <= 0 {
		limit = fallbackMaxPayload
	}
	batches, err := bus.Build(deviceID, events, limit-headerRoom)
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
	return markOf(events), nil
}

// markOf returns the mark covering events: the latest event time (UTC)
// and the highest event sequence.
func markOf(events []bus.Event) *methodv1.HighWaterMark {
	latest := events[0].Time
	seq := events[0].Sequence
	for _, e := range events[1:] {
		if e.Time.After(latest) {
			latest = e.Time
		}
		if e.Sequence > seq {
			seq = e.Sequence
		}
	}
	return &methodv1.HighWaterMark{
		LastEventTimestamp: timestamppb.New(latest.UTC()),
		LastEventSequence:  proto.Uint64(seq),
	}
}
