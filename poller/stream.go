package poller

import (
	"context"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
)

// authorizationKey is the metadata key carrying the poller's bearer token.
const authorizationKey = "authorization"

// bearerPrefix precedes the token in the authorization value.
const bearerPrefix = "Bearer "

// outbox is the send queue of one stream: MarkReports and CollectFailures.
// pending is guarded by Client.mu; ready has capacity 1 and is signalled
// whenever pending grows.
type outbox struct {
	pending []*methodv1.ConnectRequest
	ready   chan struct{}
}

// stream runs one Connect stream until it ends or ctx does, and reports
// whether a FullAssignment arrived on it.
func (c *Client) stream(ctx context.Context, cc grpc.ClientConnInterface) bool {
	sctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, authorizationKey, bearerPrefix+c.token))
	defer cancel()

	stream, err := methodv1.NewMethodServiceClient(cc).Connect(sctx)
	if err != nil {
		c.logStreamEnd(ctx, err)
		return false
	}

	mode := methodv1.ExecutionMode_EXECUTION_MODE_POLLING
	if c.listener != nil {
		mode = methodv1.ExecutionMode_EXECUTION_MODE_LISTENER
	}
	sent := c.heldMarks()
	hello := &methodv1.ConnectRequest{Payload: &methodv1.ConnectRequest_Hello{Hello: &methodv1.Hello{
		MethodId:      c.methodID,
		ExecutionMode: mode,
		Description:   c.description,
		Version:       c.version,
		HeldMarks:     sent,

		SettingsSchema: c.settingsSchema,
	}}}
	if err := stream.Send(hello); err != nil {
		// The stream's real status comes from Recv.
		_, err = stream.Recv()
		c.logStreamEnd(ctx, err)
		return false
	}

	var ob *outbox
	senderDone := make(chan struct{})
	defer func() {
		cancel()
		if ob != nil {
			<-senderDone
			c.closeOutbox(ob)
		}
	}()

	for {
		resp, err := stream.Recv()
		if err != nil {
			c.logStreamEnd(ctx, err)
			return ob != nil
		}
		if full := resp.GetFullAssignment(); full != nil {
			if ob == nil {
				ob = c.openOutbox(sent)
				go c.sendLoop(sctx, stream, ob, senderDone)
			}
			if c.listener != nil {
				c.assignFull(ctx, full)
			} else {
				c.useSink(ctx, full.GetSink())
				c.applyFull(ctx, full.GetEndpoints())
			}
		}
		if change := resp.GetAssignmentChange(); change != nil {
			if c.listener != nil {
				c.assignChange(ctx, change.GetUpserted(), change.GetRemoved())
			} else {
				c.applyChange(ctx, change.GetUpserted(), change.GetRemoved())
			}
		}
		if st := resp.GetSettings(); st != nil {
			// Once the outbox is open its sendLoop is the only caller of
			// stream.Send, so the answer is queued; before that this
			// goroutine is the only sender.
			req := settingsRequest(c.applySettings(sctx, st))
			if ob != nil {
				c.enqueue(req)
			} else if err := stream.Send(req); err != nil {
				// The stream's real status comes from the next Recv.
				slog.Debug("client: send settings result", "err", err)
			}
		}
		if now := resp.GetCollectNow(); now != nil {
			c.collectNow(ctx, now.GetDeviceId())
		}
		if rej := resp.GetMarkRejected(); rej != nil {
			slog.Warn("client: mark rejected", "signal_id", rej.GetDeviceId(), "reason", rej.GetReason())
			c.rejectMark(rej.GetDeviceId())
		}
	}
}

// useSink hands a FullAssignment's sink to the Collector when it is a
// SinkUser. It runs on the receive goroutine before the assignment is
// applied; an error is logged without the sink, which can carry
// credentials.
func (c *Client) useSink(ctx context.Context, s *methodv1.Sink) {
	if c.sinkUser == nil {
		return
	}
	if err := c.sinkUser.UseSink(ctx, s); err != nil {
		slog.Warn("client: use sink failed", "err", err)
	}
}

// logStreamEnd logs why a stream ended, unless Run is shutting down.
func (c *Client) logStreamEnd(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	slog.Warn("client: coordination stream ended", "err", err)
}

// heldMarks returns the held marks, for a Hello.
func (c *Client) heldMarks() []*methodv1.MarkReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*methodv1.MarkReport, 0, len(c.held))
	for _, r := range c.held {
		out = append(out, r)
	}
	return out
}

// openOutbox is called when a stream's FullAssignment arrives: the marks
// sent in its Hello are cleared, any marks held since and every held
// failure are queued on the new outbox, and later reports go to it
// directly.
func (c *Client) openOutbox(sent []*methodv1.MarkReport) *outbox {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range sent {
		if c.held[r.GetDeviceId()] == r {
			delete(c.held, r.GetDeviceId())
		}
	}
	ob := &outbox{ready: make(chan struct{}, 1)}
	for _, r := range c.held {
		ob.pending = append(ob.pending, markRequest(r))
	}
	clear(c.held)
	for _, f := range c.heldFailures {
		ob.pending = append(ob.pending, failureRequest(f))
	}
	clear(c.heldFailures)
	c.out = ob
	if len(ob.pending) > 0 {
		ob.ready <- struct{}{}
	}
	return ob
}

// closeOutbox detaches ob and holds every report still queued on it.
func (c *Client) closeOutbox(ob *outbox) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.out == ob {
		c.out = nil
	}
	c.holdLocked(ob.pending)
	ob.pending = nil
}

// holdLocked keeps the marks and failures in reqs as the latest held one
// of each signal. c.mu must be held.
func (c *Client) holdLocked(reqs []*methodv1.ConnectRequest) {
	for _, req := range reqs {
		if r := req.GetMarkReport(); r != nil {
			c.held[r.GetDeviceId()] = r
		}
		if f := req.GetCollectFailure(); f != nil {
			c.heldFailures[f.GetDeviceId()] = f
		}
	}
}

// report sends r on the open stream, or holds it when there is none.
func (c *Client) report(r *methodv1.MarkReport) {
	c.enqueue(markRequest(r))
}

// reportFailure sends f on the open stream, or holds it, as the latest
// failure of its signal, when there is none.
func (c *Client) reportFailure(f *methodv1.CollectFailure) {
	c.enqueue(failureRequest(f))
}

// enqueue queues req on the open stream, or holds it when there is none.
func (c *Client) enqueue(req *methodv1.ConnectRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.out == nil {
		c.holdLocked([]*methodv1.ConnectRequest{req})
		return
	}
	c.out.pending = append(c.out.pending, req)
	select {
	case c.out.ready <- struct{}{}:
	default:
	}
}

// markRequest wraps r for the stream.
func markRequest(r *methodv1.MarkReport) *methodv1.ConnectRequest {
	return &methodv1.ConnectRequest{Payload: &methodv1.ConnectRequest_MarkReport{MarkReport: r}}
}

// failureRequest wraps f for the stream.
func failureRequest(f *methodv1.CollectFailure) *methodv1.ConnectRequest {
	return &methodv1.ConnectRequest{Payload: &methodv1.ConnectRequest_CollectFailure{CollectFailure: f}}
}

// sendLoop is the only caller of stream.Send once the FullAssignment has
// arrived. A report it fails to send is held.
func (c *Client) sendLoop(ctx context.Context, stream methodv1.MethodService_ConnectClient, ob *outbox, done chan<- struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ob.ready:
		}
		c.mu.Lock()
		batch := ob.pending
		ob.pending = nil
		c.mu.Unlock()
		for i, req := range batch {
			if err := stream.Send(req); err != nil {
				c.mu.Lock()
				c.holdLocked(batch[i:])
				c.mu.Unlock()
				return
			}
		}
	}
}
