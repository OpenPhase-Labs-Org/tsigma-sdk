package bus

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// MethodHTTPPull is the HeaderMethod value for controllers polled over
// HTTP. It matches the core's collection method name.
const MethodHTTPPull = "http_pull"

// MethodUDPListen is the HeaderMethod value for readings received on a UDP
// listener.
const MethodUDPListen = "udp_listen"

// Provenance names who produced a published message: the collection
// method and the decoder.
type Provenance struct {
	Method  string
	Decoder string
}

// Publish sends one message to subject with the provenance and OpenPhase
// version headers and waits for its ack. A non-empty reason adds
// HeaderFailure.
func Publish(ctx context.Context, js jetstream.JetStream, p Provenance, subject string, data []byte, reason string) error {
	h := nats.Header{}
	h.Set(HeaderMethod, p.Method)
	h.Set(HeaderDecoder, p.Decoder)
	h.Set(HeaderOpenPhaseVersion, OpenPhaseVersion)
	if reason != "" {
		h.Set(HeaderFailure, reason)
	}
	if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: subject, Data: data, Header: h}); err != nil {
		return fmt.Errorf("bus: publish %s: %w", subject, err)
	}
	return nil
}
