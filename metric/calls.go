package metric

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"google.golang.org/grpc/codes"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
)

// errDuplicateCall reports a call id that is already in flight on the stream.
var errDuplicateCall = errors.New("metric: call id already in flight")

// startCall starts one report call on its own goroutine. A call id already in
// flight is a host error and is returned; a call over the limit is answered
// with an end and not started.
func (s *session) startCall(call *metricv1.GenerateCall) error {
	id := call.GetCallId()
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	if _, dup := s.calls[id]; dup {
		s.mu.Unlock()
		cancel()
		return fmt.Errorf("%w: %q", errDuplicateCall, id)
	}
	s.calls[id] = cancel
	s.mu.Unlock()

	select {
	case s.slots <- struct{}{}:
	default:
		s.finishCall(id)
		cancel()
		if err := s.sendEnd(id, codes.Unavailable, "too many report calls in flight"); err != nil {
			slog.Warn("metric: send end", "call", id, "err", err)
		}
		return nil
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() { <-s.slots }()
		defer cancel()
		defer s.finishCall(id)
		s.runCall(ctx, call)
	}()
	return nil
}

// finishCall forgets call id.
func (s *session) finishCall(id string) {
	s.mu.Lock()
	delete(s.calls, id)
	s.mu.Unlock()
}

// cancelCall cancels call id if it is in flight.
func (s *session) cancelCall(id string) {
	s.mu.Lock()
	cancel := s.calls[id]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// runCall runs the report and sends its replies. A send error means the stream
// is gone and ends the call quietly.
func (s *session) runCall(ctx context.Context, call *metricv1.GenerateCall) {
	id := call.GetCallId()
	code, msg, err := s.reply(ctx, call)
	if err != nil {
		slog.Warn("metric: reply to report call failed", "call", id, "err", err)
		return
	}
	if err := s.sendEnd(id, code, msg); err != nil {
		slog.Warn("metric: send end", "call", id, "err", err)
	}
}

// reply runs the report and sends the view-model and the rows; it returns the
// code and message of the end. The error is a failed send.
func (s *session) reply(ctx context.Context, call *metricv1.GenerateCall) (codes.Code, string, error) {
	req := call.GetRequest()
	rep, ok := s.c.reports[req.GetReport()]
	if !ok {
		return codes.NotFound, fmt.Sprintf("no report %q", req.GetReport()), nil
	}
	table, err := s.safeRun(ctx, rep, Request{
		Params:          req.GetParams().AsMap(),
		TimeZones:       call.GetSignalTimezones(),
		ConfigRevisions: call.GetSignalConfigRevisions(),
		ExportFormat:    req.GetExportFormat(),
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidArgument):
			return codes.InvalidArgument, err.Error(), nil
		case ctx.Err() != nil:
			return codes.Canceled, "call cancelled", nil
		default:
			slog.Error("metric: report failed", "report", rep.Name, "err", err)
			return codes.Internal, "internal error", nil
		}
	}
	if ctx.Err() != nil {
		return codes.Canceled, "call cancelled", nil
	}
	if table == nil {
		slog.Error("metric: report returned no table", "report", rep.Name)
		return codes.Internal, "internal error", nil
	}
	batches, err := table.batches()
	if err != nil {
		slog.Error("metric: encode report rows", "report", rep.Name, "err", err)
		return codes.Internal, "internal error", nil
	}
	vm := &metricv1.ViewModel{Columns: table.Columns(), Empty: table.Len() == 0}
	if err := s.sendReply(call.GetCallId(), &metricv1.GenerateReply{Payload: &metricv1.GenerateReply_ViewModel{ViewModel: vm}}); err != nil {
		return 0, "", err
	}
	for _, b := range batches {
		if err := s.sendReply(call.GetCallId(), &metricv1.GenerateReply{Payload: &metricv1.GenerateReply_RowsArrowIpc{RowsArrowIpc: b}}); err != nil {
			return 0, "", err
		}
	}
	return codes.OK, "", nil
}

// safeRun runs rep.Run and turns a panic into an error.
func (s *session) safeRun(ctx context.Context, rep Report, req Request) (t *Table, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("metric: report %q panicked: %v", rep.Name, p)
		}
	}()
	return rep.Run(ctx, req)
}

// sendReply sends one GenerateReply for call id.
func (s *session) sendReply(id string, r *metricv1.GenerateReply) error {
	r.CallId = id
	if err := s.send(&metricv1.ConnectRequest{Payload: &metricv1.ConnectRequest_GenerateReply{GenerateReply: r}}); err != nil {
		return fmt.Errorf("send reply: %w", err)
	}
	return nil
}

// sendEnd sends the end of call id.
func (s *session) sendEnd(id string, code codes.Code, msg string) error {
	return s.sendReply(id, &metricv1.GenerateReply{Payload: &metricv1.GenerateReply_End{End: &metricv1.GenerateEnd{Code: uint32(code), Message: msg}}})
}
