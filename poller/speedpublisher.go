package poller

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
)

// SpeedPublisherOptions configures a SpeedPublisher.
type SpeedPublisherOptions struct {
	// Provenance is sent in the headers of every message.
	Provenance bus.Provenance
	// Headers, when set, is called with the Publish context before each
	// message, and what it returns is added to its headers (see
	// bus.PublishWith). It must not return a software or firmware version.
	Headers func(ctx context.Context) map[string]string
	// NATS is how the publisher signs in to the sink the core names, as
	// PublisherOptions.NATS.
	NATS bus.NATSAuth
}

// SpeedPublisher publishes speed readings of a signal to the JetStream sink the
// core names. A LISTENER method that receives readings from sensors uses it:
// call UseSink with each assignment's sink, then Publish as readings arrive.
type SpeedPublisher struct {
	provenance bus.Provenance
	headers    func(ctx context.Context) map[string]string

	sinkConn
}

var _ SinkUser = (*SpeedPublisher)(nil)

// NewSpeedPublisher returns a SpeedPublisher with no sink; UseSink gives it one.
func NewSpeedPublisher(opts SpeedPublisherOptions) *SpeedPublisher {
	return &SpeedPublisher{provenance: opts.Provenance, headers: opts.Headers, sinkConn: sinkConn{auth: opts.NATS}}
}

// Publish publishes readings of signalID, as observed, to bus.SpeedSubject in as
// many messages as fit the server's max payload, and returns once every one is
// acknowledged. It publishes nothing for no readings. With no usable sink it
// returns ErrNoSink.
func (p *SpeedPublisher) Publish(ctx context.Context, signalID string, readings []bus.SpeedReading) error {
	nc, js := p.conn()
	if js == nil {
		return ErrNoSink
	}
	subject, err := bus.SpeedSubject(signalID)
	if err != nil {
		return fmt.Errorf("poller: %w", err)
	}
	limit := int(nc.MaxPayload())
	if limit <= 0 {
		limit = fallbackMaxPayload
	}
	batches, err := bus.BuildSpeed(signalID, readings, limit-headerRoom)
	if err != nil {
		return fmt.Errorf("poller: build speed batches: %w", err)
	}
	for _, b := range batches {
		data, err := proto.Marshal(b)
		if err != nil {
			return fmt.Errorf("poller: marshal speed batch: %w", err)
		}
		if err := bus.PublishWith(ctx, js, p.provenance, subject, data, "", p.extra(ctx)); err != nil {
			return err
		}
	}
	return nil
}

// extra is the extra headers for a publish in ctx.
func (p *SpeedPublisher) extra(ctx context.Context) map[string]string {
	if p.headers == nil {
		return nil
	}
	return p.headers(ctx)
}
