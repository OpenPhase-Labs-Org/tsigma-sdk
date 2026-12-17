// Package metrictest is a fake host for testing a metric plugin: it serves
// tsigma.metric.v1 over an in-memory connection, so a plugin's Feed and reports
// run through the real client without a TSIGMA host.
//
// A test starts a Host, runs the plugin's client with Host.Dial and Host.Token,
// and then drives the plugin the way the host does: Start, SendBatch, Call.
package metrictest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
)

// Token is the bearer token the fake host accepts.
const Token = "metrictest-token"

// Wait bounds every wait a Host helper makes.
const Wait = 5 * time.Second

// Result is the outcome of one report call.
type Result struct {
	ViewModel *metricv1.ViewModel
	Columns   []string
	// Rows holds each row's values: time.Time, int64, float64, string, bool or nil.
	Rows [][]any
	End  *metricv1.GenerateEnd
	// Replies counts the GenerateReply messages received, the end included.
	Replies int
}

// Host is a fake metric host.
type Host struct {
	lis *bufconn.Listener
	srv *grpc.Server

	mu       sync.Mutex
	cond     *sync.Cond
	stream   metricv1.MetricHostService_ConnectServer
	drop     chan struct{}
	sendMu   sync.Mutex
	connects int
	hellos   []*metricv1.Hello
	acks     []string
	healths  []*metricv1.Health
	setRes   []*metricv1.SettingsResult
	results  map[string]*Result
	nextCall int
	badAuth  int
	refuse   int
	configs  map[string]*metricv1.SignalConfig
	cfgCalls [][]string
	cfgErr   error
}

// New starts a fake host; it stops at test cleanup.
func New(t *testing.T) *Host {
	t.Helper()
	h := &Host{lis: bufconn.Listen(1 << 20), srv: grpc.NewServer(), results: map[string]*Result{}, configs: map[string]*metricv1.SignalConfig{}}
	h.cond = sync.NewCond(&h.mu)
	metricv1.RegisterMetricHostServiceServer(h.srv, &service{h: h})
	go func() {
		if err := h.srv.Serve(h.lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("metrictest: serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		h.srv.Stop()
	})
	return h
}

// Dial is metric.Options.Dial for the fake host.
func (h *Host) Dial(context.Context) (grpc.ClientConnInterface, error) {
	conn, err := grpc.NewClient("passthrough:///metrictest",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return h.lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("metrictest: dial: %w", err)
	}
	return conn, nil
}

type service struct {
	metricv1.UnimplementedMetricHostServiceServer
	h *Host
}

// Connect implements the host side of the stream.
func (s *service) Connect(stream metricv1.MetricHostService_ConnectServer) error {
	h := s.h
	md, _ := metadata.FromIncomingContext(stream.Context())
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+Token {
		h.mu.Lock()
		h.badAuth++
		h.mu.Unlock()
		return status.Error(codes.Unauthenticated, "bad token")
	}
	h.mu.Lock()
	if h.refuse > 0 {
		h.refuse--
		h.badAuth++
		h.mu.Unlock()
		return status.Error(codes.Unavailable, "refused by the test host")
	}
	h.mu.Unlock()
	drop := make(chan struct{})
	h.mu.Lock()
	h.connects++
	h.stream = stream
	h.drop = drop
	h.cond.Broadcast()
	h.mu.Unlock()

	errc := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			h.receive(msg)
		}
	}()
	select {
	case <-drop:
		return status.Error(codes.Unavailable, "dropped by the test host")
	case err := <-errc:
		return err
	}
}

// GetSignalConfig implements the unary call: the same bearer token as Connect,
// at most metric.MaxConfigIDs ids, unknown signals left out.
func (s *service) GetSignalConfig(ctx context.Context, req *metricv1.GetSignalConfigRequest) (*metricv1.GetSignalConfigResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+Token {
		return nil, status.Error(codes.Unauthenticated, "bad token")
	}
	if len(req.GetSignalIds()) > metric.MaxConfigIDs {
		return nil, status.Error(codes.InvalidArgument, "too many signal ids")
	}
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cfgCalls = append(h.cfgCalls, append([]string(nil), req.GetSignalIds()...))
	if h.cfgErr != nil {
		return nil, h.cfgErr
	}
	resp := &metricv1.GetSignalConfigResponse{}
	for _, id := range req.GetSignalIds() {
		if cfg, ok := h.configs[id]; ok {
			resp.Signals = append(resp.Signals, cfg)
		}
	}
	return resp, nil
}

// SetConfigs sets the configuration the host answers GetSignalConfig with, by
// signal id; it replaces what was set before. The caller chooses each
// Revision, and changes it when it changes the versions.
func (h *Host) SetConfigs(cfgs ...*metricv1.SignalConfig) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.configs = map[string]*metricv1.SignalConfig{}
	for _, c := range cfgs {
		h.configs[c.GetSignalId()] = c
	}
}

// FailConfigs makes GetSignalConfig return err (a gRPC status error); nil makes
// it answer again.
func (h *Host) FailConfigs(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cfgErr = err
}

// ConfigCalls returns the signal ids of each GetSignalConfig call so far, in
// order.
func (h *Host) ConfigCalls() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][]string(nil), h.cfgCalls...)
}

// receive records one message from the plugin.
func (h *Host) receive(msg *metricv1.ConnectRequest) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch p := msg.GetPayload().(type) {
	case *metricv1.ConnectRequest_Hello:
		h.hellos = append(h.hellos, p.Hello)
	case *metricv1.ConnectRequest_Ack:
		h.acks = append(h.acks, p.Ack.GetPosition())
	case *metricv1.ConnectRequest_Health:
		h.healths = append(h.healths, p.Health)
	case *metricv1.ConnectRequest_SettingsResult:
		h.setRes = append(h.setRes, p.SettingsResult)
	case *metricv1.ConnectRequest_GenerateReply:
		h.reply(p.GenerateReply)
	}
	h.cond.Broadcast()
}

// reply records one GenerateReply; h.mu is held.
func (h *Host) reply(r *metricv1.GenerateReply) {
	res := h.results[r.GetCallId()]
	if res == nil {
		return
	}
	res.Replies++
	switch p := r.GetPayload().(type) {
	case *metricv1.GenerateReply_ViewModel:
		res.ViewModel = p.ViewModel
		res.Columns = p.ViewModel.GetColumns()
	case *metricv1.GenerateReply_RowsArrowIpc:
		rows, err := DecodeRows(p.RowsArrowIpc)
		if err != nil {
			res.End = &metricv1.GenerateEnd{Code: uint32(codes.DataLoss), Message: "metrictest: " + err.Error()}
			return
		}
		res.Rows = append(res.Rows, rows...)
	case *metricv1.GenerateReply_End:
		res.End = p.End
	}
}

// waitUntil waits for cond, which runs with h.mu held, or fails the test.
func (h *Host) waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	timer := time.AfterFunc(Wait, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.cond.Broadcast()
	})
	defer timer.Stop()
	deadline := time.Now().Add(Wait)
	h.mu.Lock()
	defer h.mu.Unlock()
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("metrictest: timed out waiting for %s", what)
		}
		h.cond.Wait()
	}
}

// send sends one message to the current stream.
func (h *Host) send(m *metricv1.ConnectResponse) error {
	h.mu.Lock()
	stream := h.stream
	h.mu.Unlock()
	if stream == nil {
		return errors.New("metrictest: no plugin connected")
	}
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	if err := stream.Send(m); err != nil {
		return fmt.Errorf("metrictest: send: %w", err)
	}
	return nil
}

// WaitHello waits until n Hello messages have arrived in all, and returns the
// latest.
func (h *Host) WaitHello(t *testing.T, n int) *metricv1.Hello {
	t.Helper()
	h.waitUntil(t, fmt.Sprintf("hello number %d", n), func() bool { return len(h.hellos) >= n })
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hellos[len(h.hellos)-1]
}

// Connects is how many authenticated streams have been opened.
func (h *Host) Connects() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.connects
}

// RefuseNext makes the host refuse the next n streams with UNAVAILABLE; each
// is counted in BadAuths.
func (h *Host) RefuseNext(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.refuse = n
}

// BadAuths is how many streams were refused, for a bad token or by RefuseNext.
func (h *Host) BadAuths() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.badAuth
}

// Start sends Start, as the host does after a Hello.
func (h *Host) Start(t *testing.T, resumeAfter string) {
	t.Helper()
	err := h.send(&metricv1.ConnectResponse{Payload: &metricv1.ConnectResponse_Start{Start: &metricv1.Start{ResumeAfter: resumeAfter}}})
	if err != nil {
		t.Fatalf("metrictest: start: %v", err)
	}
}

// SendBatch sends one part of one position.
func (h *Host) SendBatch(t *testing.T, position string, part uint32, final bool, events []metric.Event, zones map[string]string) {
	t.Helper()
	data, err := metric.EncodeEvents(events)
	if err != nil {
		t.Fatalf("metrictest: encode events: %v", err)
	}
	h.SendRawBatch(t, &metricv1.CommittedBatch{
		Position: position, Part: part, Final: final, EventsArrowIpc: data,
		CommittedAt: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)), SignalTimezones: zones,
	})
}

// SendSpeedBatch sends one part of one position of sensor speed readings.
func (h *Host) SendSpeedBatch(t *testing.T, position string, part uint32, final bool, readings []metric.SpeedReading, zones map[string]string) {
	t.Helper()
	data, err := metric.EncodeSpeed(readings)
	if err != nil {
		t.Fatalf("metrictest: encode speed readings: %v", err)
	}
	h.SendRawBatch(t, &metricv1.CommittedBatch{
		Position: position, Part: part, Final: final, EventsArrowIpc: data, Scope: metricv1.DeviceScope_DEVICE_SCOPE_SENSOR,
		CommittedAt: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)), SignalTimezones: zones,
	})
}

// SendRawBatch sends b as it is, for a test of a malformed batch.
func (h *Host) SendRawBatch(t *testing.T, b *metricv1.CommittedBatch) {
	t.Helper()
	if err := h.send(&metricv1.ConnectResponse{Payload: &metricv1.ConnectResponse_Batch{Batch: b}}); err != nil {
		t.Fatalf("metrictest: send batch: %v", err)
	}
}

// Acks returns the positions acknowledged so far, in order.
func (h *Host) Acks() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.acks...)
}

// WaitAck waits until position has been acknowledged.
func (h *Host) WaitAck(t *testing.T, position string) {
	t.Helper()
	h.waitUntil(t, "ack of position "+position, func() bool {
		for _, a := range h.acks {
			if a == position {
				return true
			}
		}
		return false
	})
}

// WaitHealth waits until n Health messages have arrived and returns the latest.
func (h *Host) WaitHealth(t *testing.T, n int) *metricv1.Health {
	t.Helper()
	h.waitUntil(t, fmt.Sprintf("health number %d", n), func() bool { return len(h.healths) >= n })
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.healths[len(h.healths)-1]
}

// Healths returns every Health received.
func (h *Host) Healths() []*metricv1.Health {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*metricv1.Health(nil), h.healths...)
}

// SendSettings sends the plugin a Settings message.
func (h *Host) SendSettings(t *testing.T, values map[string]any, revision uint64) {
	t.Helper()
	v, err := structpb.NewStruct(values)
	if err != nil {
		t.Fatalf("metrictest: settings values: %v", err)
	}
	if err := h.send(&metricv1.ConnectResponse{Payload: &metricv1.ConnectResponse_Settings{
		Settings: &metricv1.Settings{Values: v, Revision: revision},
	}}); err != nil {
		t.Fatalf("metrictest: send settings: %v", err)
	}
}

// WaitSettingsResult waits until n SettingsResult messages have arrived and
// returns the latest.
func (h *Host) WaitSettingsResult(t *testing.T, n int) *metricv1.SettingsResult {
	t.Helper()
	h.waitUntil(t, fmt.Sprintf("settings result number %d", n), func() bool { return len(h.setRes) >= n })
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.setRes[len(h.setRes)-1]
}

// SettingsResults returns every SettingsResult received.
func (h *Host) SettingsResults() []*metricv1.SettingsResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*metricv1.SettingsResult(nil), h.setRes...)
}

// StartCall sends a GenerateCall and returns its call id; WaitCall returns the
// result.
func (h *Host) StartCall(t *testing.T, report string, params map[string]any, zones map[string]string) string {
	t.Helper()
	p, err := structpb.NewStruct(params)
	if err != nil {
		t.Fatalf("metrictest: params: %v", err)
	}
	h.mu.Lock()
	h.nextCall++
	id := fmt.Sprintf("call-%d", h.nextCall)
	h.mu.Unlock()
	h.StartCallID(t, id, report, "", p, zones)
	return id
}

// StartCallID sends a GenerateCall with the given call id and export format,
// for a test of a repeated id or an export; StartCall picks fresh ids.
func (h *Host) StartCallID(t *testing.T, id, report, exportFormat string, p *structpb.Struct, zones map[string]string) {
	t.Helper()
	h.startCall(t, id, report, exportFormat, p, zones, nil)
}

// StartCallRevisions is StartCall with the configuration revision of each signal
// the call names.
func (h *Host) StartCallRevisions(t *testing.T, report string, params map[string]any, zones, revisions map[string]string) string {
	t.Helper()
	p, err := structpb.NewStruct(params)
	if err != nil {
		t.Fatalf("metrictest: params: %v", err)
	}
	h.mu.Lock()
	h.nextCall++
	id := fmt.Sprintf("call-%d", h.nextCall)
	h.mu.Unlock()
	h.startCall(t, id, report, "", p, zones, revisions)
	return id
}

func (h *Host) startCall(t *testing.T, id, report, exportFormat string, p *structpb.Struct, zones, revisions map[string]string) {
	t.Helper()
	h.mu.Lock()
	h.results[id] = &Result{}
	h.mu.Unlock()
	err := h.send(&metricv1.ConnectResponse{Payload: &metricv1.ConnectResponse_GenerateCall{GenerateCall: &metricv1.GenerateCall{
		CallId: id, Request: &metricv1.GenerateRequest{Report: report, Params: p, ExportFormat: exportFormat}, SignalTimezones: zones, SignalConfigRevisions: revisions,
	}}})
	if err != nil {
		t.Fatalf("metrictest: send call: %v", err)
	}
}

// WaitCall waits for the end of call id and returns its result.
func (h *Host) WaitCall(t *testing.T, id string) Result {
	t.Helper()
	h.waitUntil(t, "end of "+id, func() bool { return h.results[id].End != nil })
	h.mu.Lock()
	defer h.mu.Unlock()
	return *h.results[id]
}

// Call runs one report and waits for its end.
func (h *Host) Call(t *testing.T, report string, params map[string]any, zones map[string]string) Result {
	t.Helper()
	return h.WaitCall(t, h.StartCall(t, report, params, zones))
}

// CancelCall sends CancelGenerate for call id.
func (h *Host) CancelCall(t *testing.T, id string) {
	t.Helper()
	err := h.send(&metricv1.ConnectResponse{Payload: &metricv1.ConnectResponse_CancelGenerate{CancelGenerate: &metricv1.CancelGenerate{CallId: id}}})
	if err != nil {
		t.Fatalf("metrictest: cancel: %v", err)
	}
}

// Drop ends the current stream with UNAVAILABLE, so the plugin reconnects.
func (h *Host) Drop() {
	h.mu.Lock()
	drop := h.drop
	h.drop = nil
	h.mu.Unlock()
	if drop != nil {
		close(drop)
	}
}

// DecodeRows decodes an Arrow IPC stream of report rows into values: time.Time,
// int64, float64, string, bool or nil for a null.
func DecodeRows(data []byte) ([][]any, error) {
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("open stream: %w", err)
	}
	defer r.Release()
	var out [][]any
	for r.Next() {
		rec := r.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			row := make([]any, rec.NumCols())
			for c := range row {
				v, err := value(rec.Column(c), i)
				if err != nil {
					return nil, err
				}
				row[c] = v
			}
			out = append(out, row)
		}
	}
	if err := r.Err(); err != nil {
		return nil, fmt.Errorf("read stream: %w", err)
	}
	return out, nil
}

func value(col arrow.Array, i int) (any, error) {
	if col.IsNull(i) {
		return nil, nil
	}
	switch c := col.(type) {
	case *array.Timestamp:
		return c.Value(i).ToTime(c.DataType().(*arrow.TimestampType).Unit).UTC(), nil
	case *array.Int64:
		return c.Value(i), nil
	case *array.Float64:
		return c.Value(i), nil
	case *array.String:
		return c.Value(i), nil
	case *array.Boolean:
		return c.Value(i), nil
	}
	return nil, fmt.Errorf("unsupported column type %s", col.DataType())
}
