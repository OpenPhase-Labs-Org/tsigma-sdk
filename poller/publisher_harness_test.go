// ASSUMPTIONS:
//   - A Source result is scripted per device id (Endpoint.GetDeviceId()); an unscripted id fetches
//     []byte("body-"+id) and decodes to no events, no failures and no error.
//   - Collect publishes each decoded event batch to bus.EventSubject(deviceID) on the sink's
//     JetStream, so a small event set lands as exactly one stored message.
//   - The test stream is a plain JetStream stream named pubStreamName on bus.EventWildcard and
//     bus.FailWildcard.
//
// Shared fixtures (Phases C1, C2, E reuse these by name):
//   - pubSource / newPubSource / pubResult: fake Source, scripted per device id, with call counts
//     fetchCount(id) and decodeCount(id); can return a fetch error, a decode error, per-event
//     failures, zero events or many events.
//   - pubEvents(n): n distinct bus.Event values, enough for several batches when n is large.
//   - pubProvenance: the Provenance every test publisher uses.
//   - pubHarness / pubStart(t): embedded JetStream server plus a stream on the event and fail
//     wildcards; pubMsgs(t, h) reads back every stored message with its headers;
//     pubSubjectMsgs filters them by subject.
//   - pubNewPublisher(t, src, clk): a Publisher whose Close is checked at cleanup.
//   - pubSetup(t, src): pubStart plus a publisher already pointed at the server with UseSink.
package poller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus/bustest"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

// pubStreamName is the JetStream stream the publisher tests store into.
const pubStreamName = "TSIGMA_PUBLISHER_TEST"

// pubProvenance is the provenance every test publisher stamps on its messages.
var pubProvenance = bus.Provenance{Method: bus.MethodHTTPPull, Decoder: "test_decoder"}

// pubResult scripts one device's Fetch and Decode results.
type pubResult struct {
	body      []byte
	fetchErr  error
	events    []bus.Event
	failures  []Failure
	decodeErr error
}

// pubSource is a fake Source whose results are scripted per device id.
type pubSource struct {
	mu      sync.Mutex
	results map[string]pubResult
	fetches map[string]int
	decodes map[string]int
}

func newPubSource() *pubSource {
	return &pubSource{
		results: map[string]pubResult{},
		fetches: map[string]int{},
		decodes: map[string]int{},
	}
}

// script sets the Fetch and Decode results for one device id.
func (s *pubSource) script(id string, r pubResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[id] = r
}

func (s *pubSource) Fetch(_ context.Context, ep *methodv1.Endpoint, _ time.Time) ([]byte, error) {
	id := ep.GetDeviceId()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fetches[id]++
	r, ok := s.results[id]
	if !ok {
		return []byte("body-" + id), nil
	}
	if r.fetchErr != nil {
		return nil, r.fetchErr
	}
	if r.body == nil {
		return []byte("body-" + id), nil
	}
	return r.body, nil
}

func (s *pubSource) Decode(_ []byte, ep *methodv1.Endpoint, _ time.Time) ([]bus.Event, []Failure, error) {
	id := ep.GetDeviceId()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decodes[id]++
	r := s.results[id]
	if r.decodeErr != nil {
		return nil, nil, r.decodeErr
	}
	return r.events, r.failures, nil
}

// fetchCount reports how many times Fetch ran for id.
func (s *pubSource) fetchCount(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fetches[id]
}

// decodeCount reports how many times Decode ran for id.
func (s *pubSource) decodeCount(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decodes[id]
}

// pubEvents returns n distinct events with increasing sequence numbers and times.
func pubEvents(n int) []bus.Event {
	base := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	events := make([]bus.Event, n)
	for i := range events {
		events[i] = bus.Event{
			Sequence: uint64(i + 1),
			Time:     base.Add(time.Duration(i) * 100 * time.Millisecond),
			Code:     uint32(i % 256),
			Param:    uint32(i % 16),
		}
	}
	return events
}

// pubHarness is an embedded JetStream server with a stream on the event and fail wildcards.
type pubHarness struct {
	srv *bustest.Server
	nc  *nats.Conn
	js  jetstream.JetStream
}

// pubStart starts an embedded server and creates the test stream on it.
func pubStart(t *testing.T) *pubHarness {
	t.Helper()
	srv := bustest.Start(t)
	nc, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     pubStreamName,
		Subjects: []string{bus.EventWildcard, bus.FailWildcard},
	})
	if err != nil {
		t.Fatalf("CreateOrUpdateStream: %v", err)
	}
	return &pubHarness{srv: srv, nc: nc, js: js}
}

// pubMsgs reads back every message stored in the test stream, headers included.
func pubMsgs(t *testing.T, h *pubHarness) []*jetstream.RawStreamMsg {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	stream, err := h.js.Stream(ctx, pubStreamName)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream Info: %v", err)
	}
	msgs := make([]*jetstream.RawStreamMsg, 0, info.State.Msgs)
	for seq := uint64(1); seq <= info.State.Msgs; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("GetMsg(%d): %v", seq, err)
		}
		msgs = append(msgs, msg)
	}
	return msgs
}

// pubSubjectMsgs keeps only the messages stored on subject.
func pubSubjectMsgs(msgs []*jetstream.RawStreamMsg, subject string) []*jetstream.RawStreamMsg {
	var out []*jetstream.RawStreamMsg
	for _, m := range msgs {
		if m.Subject == subject {
			out = append(out, m)
		}
	}
	return out
}

// pubNewPublisher builds a Publisher over src and checks its Close at cleanup. A nil clk
// leaves the publisher on its default clock.
func pubNewPublisher(t *testing.T, src Source, clk clock.Clock) *Publisher {
	t.Helper()
	p := NewPublisher(PublisherOptions{Source: src, Provenance: pubProvenance, Clock: clk})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return p
}

// pubUseSink points p at url and fails the test on error.
func pubUseSink(t *testing.T, p *Publisher, url string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	if err := p.UseSink(ctx, bus.NewJetStreamSink(url)); err != nil {
		t.Fatalf("UseSink(%s): %v", url, err)
	}
}

// pubCollect runs one Collect for ep with a testWait deadline.
func pubCollect(p *Publisher, ep *methodv1.Endpoint) (*methodv1.HighWaterMark, error) {
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	return p.Collect(ctx, ep)
}

// pubSetup starts a server and stream and returns a publisher already using it as its sink.
func pubSetup(t *testing.T, src Source) (*pubHarness, *Publisher) {
	t.Helper()
	h := pubStart(t)
	p := pubNewPublisher(t, src, nil)
	pubUseSink(t, p, h.srv.URL())
	return h, p
}
