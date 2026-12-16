package poller

import (
	"context"
	"log/slog"
	"slices"
	"strings"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
)

// Assignment is the complete current assignment of a LISTENER method instance.
type Assignment struct {
	// Endpoints are the assigned endpoints, sorted by device id.
	Endpoints []*methodv1.Endpoint
	// Sink is where the method publishes what it receives; nil when the core
	// names none.
	Sink *methodv1.Sink
	// Config is the FullAssignment's listener_config: the process-scoped
	// settings of the listener; nil when the core sent none.
	Config *structpb.Struct
}

// Listener is a method that waits for its endpoints to send. The client has no
// schedule for it and starts no collect: it tells the Listener what is assigned
// and the Listener opens, updates and closes its receivers to match.
type Listener interface {
	// Assign is called with the whole current assignment after every
	// FullAssignment and every AssignmentChange, so it is idempotent: a receiver
	// already open for an endpoint stays open. Calls are serialized on the
	// client's receive goroutine, so Assign returns promptly, and the next
	// message waits for it. An error is logged and the stream stays open; it
	// must not carry the sink's credentials.
	Assign(ctx context.Context, a Assignment) error
}

// listenerState is a LISTENER client's held assignment, guarded by Client.mu.
type listenerState struct {
	endpoints map[string]*methodv1.Endpoint
	sink      *methodv1.Sink
	config    *structpb.Struct
}

// assignFull replaces the held assignment with full's and hands it to the
// Listener.
func (c *Client) assignFull(ctx context.Context, full *methodv1.FullAssignment) {
	c.mu.Lock()
	c.listening.endpoints = make(map[string]*methodv1.Endpoint, len(full.GetEndpoints()))
	for _, e := range full.GetEndpoints() {
		c.listening.endpoints[e.GetDeviceId()] = e
	}
	c.listening.sink = full.GetSink()
	c.listening.config = full.GetListenerConfig()
	a := c.listeningLocked()
	c.mu.Unlock()
	c.assign(ctx, a)
}

// assignChange applies an AssignmentChange to the held assignment and hands the
// result to the Listener.
func (c *Client) assignChange(ctx context.Context, upserted []*methodv1.Endpoint, removed []string) {
	c.mu.Lock()
	for _, e := range upserted {
		c.listening.endpoints[e.GetDeviceId()] = e
	}
	for _, id := range removed {
		delete(c.listening.endpoints, id)
	}
	a := c.listeningLocked()
	c.mu.Unlock()
	c.assign(ctx, a)
}

// listeningLocked is the held assignment. c.mu must be held.
func (c *Client) listeningLocked() Assignment {
	eps := make([]*methodv1.Endpoint, 0, len(c.listening.endpoints))
	for _, e := range c.listening.endpoints {
		eps = append(eps, e)
	}
	slices.SortFunc(eps, func(a, b *methodv1.Endpoint) int { return strings.Compare(a.GetDeviceId(), b.GetDeviceId()) })
	return Assignment{Endpoints: eps, Sink: c.listening.sink, Config: c.listening.config}
}

func (c *Client) assign(ctx context.Context, a Assignment) {
	if err := c.listener.Assign(ctx, a); err != nil {
		slog.Warn("client: assign failed", "err", err)
	}
}

// ReportFailure tells the core that device id failed, for a LISTENER method
// whose receiver for it broke. It is sent on the open stream, or held, as the
// latest failure of the device, until the next FullAssignment.
func (c *Client) ReportFailure(deviceID, reason string) {
	c.reportFailure(&methodv1.CollectFailure{DeviceId: deviceID, At: timestamppb.New(c.clock.Now()), Reason: reason})
}

// ReportMark tells the core how far the method has received from device id. Send
// it only after the sink has acknowledged every event the mark covers. It is
// sent on the open stream, or held, as the latest mark of the device, and sent in
// the next Hello.
func (c *Client) ReportMark(deviceID string, mark *methodv1.HighWaterMark) {
	c.report(&methodv1.MarkReport{DeviceId: deviceID, Mark: mark})
}
