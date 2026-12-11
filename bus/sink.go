package bus

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/types/known/structpb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
)

// ErrBadSink reports a sink that is nil, names no JetStream destination,
// or carries no usable urls.
var ErrBadSink = errors.New("bus: bad sink")

// SinkKeyURLs is the key in JetStreamSink.connection holding the list of
// NATS URLs. The core writes it with NewJetStreamSink and pollers read it
// with SinkURLs.
const SinkKeyURLs = "urls"

// NewJetStreamSink returns a JetStream sink whose connection lists urls
// under SinkKeyURLs. No urls means no sink, so it returns nil.
func NewJetStreamSink(urls ...string) *methodv1.Sink {
	if len(urls) == 0 {
		return nil
	}
	vals := make([]*structpb.Value, 0, len(urls))
	for _, u := range urls {
		vals = append(vals, structpb.NewStringValue(u))
	}
	conn := &structpb.Struct{Fields: map[string]*structpb.Value{
		SinkKeyURLs: structpb.NewListValue(&structpb.ListValue{Values: vals}),
	}}
	return &methodv1.Sink{Destination: &methodv1.Sink_Jetstream{
		Jetstream: &methodv1.JetStreamSink{Connection: conn},
	}}
}

// SinkURLs returns the NATS URLs a JetStream sink names, joined with ","
// as nats.Connect takes them. A sink without them returns ErrBadSink.
func SinkURLs(s *methodv1.Sink) (string, error) {
	conn := s.GetJetstream().GetConnection()
	if conn == nil {
		return "", fmt.Errorf("%w: no jetstream connection", ErrBadSink)
	}
	list, ok := conn.AsMap()[SinkKeyURLs].([]any)
	if !ok || len(list) == 0 {
		return "", fmt.Errorf("%w: no %s", ErrBadSink, SinkKeyURLs)
	}
	urls := make([]string, 0, len(list))
	for _, v := range list {
		u, ok := v.(string)
		if !ok || u == "" {
			return "", fmt.Errorf("%w: url %v", ErrBadSink, v)
		}
		urls = append(urls, u)
	}
	return strings.Join(urls, ","), nil
}
