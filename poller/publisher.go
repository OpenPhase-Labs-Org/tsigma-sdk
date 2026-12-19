package poller

import (
	"context"
	"errors"
	"fmt"
	"time"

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

// DeviceDecoder is a Source whose data also says what the device is: its IP
// and MAC address and the phases it has in use, as a file header does. When
// the Source passed to a Publisher implements it, the Publisher calls
// DecodeDevice in place of Decode and sends the device in the headers of
// each event message.
type DeviceDecoder interface {
	DecodeDevice(body []byte, ep *methodv1.Endpoint, now time.Time) ([]bus.Event, []Failure, bus.Device, error)
}

// Committer is a Source that acts once a collection is safely published, as a
// file source deletes the files it read. The Publisher calls Commit with the
// body Fetch returned, after every event batch and failure of the collection is
// acknowledged by JetStream, before Collect returns the mark. It is not called
// when Fetch, Decode or any publish fails. Commit has no error: what it fails to
// do, it logs, and the collection still succeeds.
type Committer interface {
	Commit(ctx context.Context, ep *methodv1.Endpoint, body []byte)
}

// PublisherOptions configures a Publisher. A nil Clock means clock.Real().
type PublisherOptions struct {
	Source     Source
	Provenance bus.Provenance
	Clock      clock.Clock
	// Headers, when set, is called with the collection's context before each
	// publish, and what it returns is added to that message's headers (see
	// bus.PublishWith). A poller uses it to carry trace context; it must not
	// return a software or firmware version.
	Headers func(ctx context.Context) map[string]string
	// NATS is how the publisher signs in to the sink the core names: this
	// poller's own credentials and CA (settings NATSCredsFile and
	// NATSCAFile). The zero value connects without credentials.
	NATS bus.NATSAuth
}

// Publisher collects from a Source and publishes the decoded events to the
// JetStream sink the core names.
type Publisher struct {
	source     Source
	provenance bus.Provenance
	clock      clock.Clock
	headers    func(ctx context.Context) map[string]string

	sinkConn
}

// NewPublisher returns a Publisher with no sink; UseSink gives it one.
func NewPublisher(opts PublisherOptions) *Publisher {
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real()
	}
	return &Publisher{source: opts.Source, provenance: opts.Provenance, clock: clk, headers: opts.Headers,
		sinkConn: sinkConn{auth: opts.NATS}}
}

// Collect fetches endpoint a's data, decodes it and publishes it: a decode
// error sends the whole body, and each per-record failure its raw record, to
// the device's failure subject; the events go to its event subject in
// batches. It returns the mark only after every publish is acked; with no
// events it returns the incoming mark unchanged. A Source that is a Committer
// has Commit called once everything is acked. With no usable sink it
// returns ErrNoSink before any fetch.
func (p *Publisher) Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	nc, js := p.conn()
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
	events, failures, device, err := p.decode(body, a, now)
	if err != nil {
		if perr := bus.PublishWith(ctx, js, p.provenance, failSubj, body, err.Error(), p.extra(ctx)); perr != nil {
			return nil, errors.Join(err, perr)
		}
		return nil, err
	}
	for _, f := range failures {
		if err := bus.PublishWith(ctx, js, p.provenance, failSubj, []byte(f.Raw), f.Reason, p.extra(ctx)); err != nil {
			return nil, err
		}
	}
	if len(events) == 0 {
		p.commit(ctx, a, body)
		return a.GetHighWaterMark(), nil
	}

	limit := int(nc.MaxPayload())
	if limit <= 0 {
		limit = fallbackMaxPayload
	}
	evProv := p.provenance
	evProv.Device = device
	batches, err := bus.Build(deviceID, events, limit-headerRoom)
	if err != nil {
		return nil, fmt.Errorf("poller: build batches: %w", err)
	}
	for _, b := range batches {
		data, err := proto.Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("poller: marshal batch: %w", err)
		}
		if err := bus.PublishWith(ctx, js, evProv, evSubj, data, "", p.extra(ctx)); err != nil {
			return nil, err
		}
	}
	p.commit(ctx, a, body)
	return markOf(events), nil
}

// extra is the extra headers for a publish in ctx.
func (p *Publisher) extra(ctx context.Context) map[string]string {
	if p.headers == nil {
		return nil
	}
	return p.headers(ctx)
}

// commit calls the source's Commit when it is a Committer.
func (p *Publisher) commit(ctx context.Context, a *methodv1.Endpoint, body []byte) {
	if c, ok := p.source.(Committer); ok {
		c.Commit(ctx, a, body)
	}
}

// decode decodes body with DecodeDevice when the source is a DeviceDecoder,
// and with Decode otherwise.
func (p *Publisher) decode(body []byte, a *methodv1.Endpoint, now time.Time) ([]bus.Event, []Failure, bus.Device, error) {
	if dd, ok := p.source.(DeviceDecoder); ok {
		return dd.DecodeDevice(body, a, now)
	}
	events, failures, err := p.source.Decode(body, a, now)
	return events, failures, bus.Device{}, err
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
