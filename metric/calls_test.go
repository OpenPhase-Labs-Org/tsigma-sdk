package metric_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric/metrictest"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

func report(name string, run func(context.Context, metric.Request) (*metric.Table, error)) metric.Plugin {
	return metric.Plugin{ID: "demo", Reports: []metric.Report{{Name: name, Run: run}}}
}

func TestAReportReturnsAViewModelAndTypedRows(t *testing.T) {
	var got metric.Request
	s := start(t, report("r", func(_ context.Context, req metric.Request) (*metric.Table, error) {
		got = req
		tb := metric.NewTable(
			metric.Column{Name: "at", Type: metric.Timestamp},
			metric.Column{Name: "n", Type: metric.Int64},
			metric.Column{Name: "f", Type: metric.Float64},
			metric.Column{Name: "s", Type: metric.String, Nullable: true},
			metric.Column{Name: "b", Type: metric.Bool},
		)
		for _, err := range []error{
			tb.Append(t0, 5, 1.5, "x", true),
			tb.Append(t0.Add(time.Hour), int32(6), 2.5, nil, false),
		} {
			if err != nil {
				return nil, err
			}
		}
		return tb, nil
	}))
	res := s.host.Call(t, "r", map[string]any{"signal": "1001", "n": 3}, map[string]string{"1001": "UTC"})
	if res.End.GetCode() != 0 || res.End.GetMessage() != "" {
		t.Fatalf("end = %v", res.End)
	}
	if strings.Join(res.Columns, ",") != "at,n,f,s,b" || res.ViewModel.GetEmpty() {
		t.Fatalf("view model = %v", res.ViewModel)
	}
	if len(res.Rows) != 2 || res.Rows[0][0] != t0 || res.Rows[0][1] != int64(5) || res.Rows[0][2] != 1.5 ||
		res.Rows[0][3] != "x" || res.Rows[0][4] != true ||
		res.Rows[1][1] != int64(6) || res.Rows[1][3] != nil || res.Rows[1][4] != false {
		t.Fatalf("rows = %v", res.Rows)
	}
	if got.Params["signal"] != "1001" || got.Params["n"] != float64(3) || got.TimeZones["1001"] != "UTC" {
		t.Fatalf("request = %+v", got)
	}
}

func TestAnEmptyResultStillDeclaresItsColumns(t *testing.T) {
	s := start(t, report("r", func(context.Context, metric.Request) (*metric.Table, error) {
		return metric.NewTable(metric.Column{Name: "a", Type: metric.Int64}, metric.Column{Name: "b", Type: metric.String}), nil
	}))
	res := s.host.Call(t, "r", nil, nil)
	if res.End.GetCode() != 0 || !res.ViewModel.GetEmpty() || strings.Join(res.Columns, ",") != "a,b" || len(res.Rows) != 0 {
		t.Fatalf("result = %+v", res)
	}
	if res.Replies != 2 {
		t.Fatalf("%d replies, want the view model and the end", res.Replies)
	}
}

func TestALargeResultIsSplitIntoBoundedBatches(t *testing.T) {
	s := start(t, report("r", func(context.Context, metric.Request) (*metric.Table, error) {
		tb := metric.NewTable(metric.Column{Name: "n", Type: metric.Int64})
		for i := 0; i < 4500; i++ {
			if err := tb.Append(i); err != nil {
				return nil, err
			}
		}
		return tb, nil
	}))
	res := s.host.Call(t, "r", nil, nil)
	if res.End.GetCode() != 0 || len(res.Rows) != 4500 {
		t.Fatalf("end %v rows %d", res.End, len(res.Rows))
	}
	if res.Replies != 5 {
		t.Fatalf("%d replies, want a view model, three row batches and the end", res.Replies)
	}
	for i, r := range res.Rows {
		if r[0] != int64(i) {
			t.Fatalf("row %d = %v", i, r)
		}
	}
}

func TestBigRowsAreSplitByBytes(t *testing.T) {
	big := strings.Repeat("x", 600<<10)
	s := start(t, report("r", func(context.Context, metric.Request) (*metric.Table, error) {
		tb := metric.NewTable(metric.Column{Name: "s", Type: metric.String})
		for i := 0; i < 8; i++ {
			if err := tb.Append(big); err != nil {
				return nil, err
			}
		}
		return tb, nil
	}))
	res := s.host.Call(t, "r", nil, nil)
	if res.End.GetCode() != 0 || len(res.Rows) != 8 {
		t.Fatalf("end %v rows %d", res.End, len(res.Rows))
	}
	if res.Replies < 4 {
		t.Fatalf("%d replies: 4.8 MiB of rows must not travel in a batch over 2 MiB", res.Replies)
	}
}

func TestARowTooBigForAnyBatchEndsInternal(t *testing.T) {
	s := start(t, report("r", func(context.Context, metric.Request) (*metric.Table, error) {
		tb := metric.NewTable(metric.Column{Name: "s", Type: metric.String})
		if err := tb.Append(strings.Repeat("x", 3<<20)); err != nil {
			return nil, err
		}
		return tb, nil
	}))
	res := s.host.Call(t, "r", nil, nil)
	if res.End.GetCode() != uint32(codes.Internal) || res.ViewModel != nil {
		t.Fatalf("result = %+v", res)
	}
}

func TestCallEndCodes(t *testing.T) {
	p := metric.Plugin{ID: "demo", Reports: []metric.Report{
		{Name: "bad", Run: func(context.Context, metric.Request) (*metric.Table, error) {
			return nil, metric.InvalidArgument("start is after end")
		}},
		{Name: "wrapped", Run: func(context.Context, metric.Request) (*metric.Table, error) {
			return nil, fmt.Errorf("outer: %w", metric.InvalidArgument("deep"))
		}},
		{Name: "boom", Run: func(context.Context, metric.Request) (*metric.Table, error) {
			return nil, errors.New("password=YOUR_PASSWORD leaked")
		}},
		{Name: "panic", Run: func(context.Context, metric.Request) (*metric.Table, error) {
			panic("oops")
		}},
		{Name: "nil", Run: func(context.Context, metric.Request) (*metric.Table, error) { return nil, nil }},
	}}
	s := start(t, p)
	cases := []struct {
		report string
		code   codes.Code
		msg    string
	}{
		{"bad", codes.InvalidArgument, "start is after end"},
		{"wrapped", codes.InvalidArgument, "deep"},
		{"boom", codes.Internal, "internal error"},
		{"panic", codes.Internal, "internal error"},
		{"nil", codes.Internal, "internal error"},
		{"missing", codes.NotFound, `no report "missing"`},
	}
	for _, c := range cases {
		res := s.host.Call(t, c.report, nil, nil)
		if res.End.GetCode() != uint32(c.code) || !strings.Contains(res.End.GetMessage(), c.msg) {
			t.Errorf("%s: end = %v, want %v %q", c.report, res.End, c.code, c.msg)
		}
		if c.code != codes.InvalidArgument && strings.Contains(res.End.GetMessage(), "YOUR_PASSWORD") {
			t.Errorf("%s: the end leaks the error: %v", c.report, res.End)
		}
		if res.ViewModel != nil || len(res.Rows) != 0 {
			t.Errorf("%s: a failed call sent a view model or rows: %+v", c.report, res)
		}
	}
	// the stream survives every failed call
	if s.host.Connects() != 1 {
		t.Fatalf("%d streams: a failed call must not end the stream", s.host.Connects())
	}
}

// blocker is a report that waits for release.
type blocker struct {
	entered chan struct{}
	release chan struct{}
}

func newBlocker() *blocker {
	return &blocker{entered: make(chan struct{}, 16), release: make(chan struct{})}
}

func (b *blocker) run(ctx context.Context, _ metric.Request) (*metric.Table, error) {
	b.entered <- struct{}{}
	select {
	case <-b.release:
		return metric.NewTable(metric.Column{Name: "a", Type: metric.Int64}), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCallsRunConcurrentlyWithTheFeed(t *testing.T) {
	b := newBlocker()
	rec := &recorder{}
	p := report("slow", b.run)
	p.Feed = rec
	s := start(t, p)
	id1 := s.host.StartCall(t, "slow", nil, nil)
	id2 := s.host.StartCall(t, "slow", nil, nil)
	<-b.entered
	<-b.entered
	s.host.SendBatch(t, "1", 0, true, []metric.Event{ev("1001", 82, 1, 1, t0)}, nil)
	s.host.WaitAck(t, "1")
	close(b.release)
	if r := s.host.WaitCall(t, id1); r.End.GetCode() != 0 {
		t.Fatalf("call 1 end = %v", r.End)
	}
	if r := s.host.WaitCall(t, id2); r.End.GetCode() != 0 {
		t.Fatalf("call 2 end = %v", r.End)
	}
}

func TestCancelGenerateStopsTheCall(t *testing.T) {
	b := newBlocker()
	s := start(t, report("slow", b.run))
	id := s.host.StartCall(t, "slow", nil, nil)
	<-b.entered
	s.host.CancelCall(t, id)
	res := s.host.WaitCall(t, id)
	if res.End.GetCode() != uint32(codes.Canceled) {
		t.Fatalf("end = %v, want CANCELED", res.End)
	}
	// cancelling an unknown call changes nothing
	s.host.CancelCall(t, "call-nope")
	if s.host.Connects() != 1 {
		t.Fatal("cancelling an unknown call ended the stream")
	}
}

func TestCallsOverTheLimitEndUnavailable(t *testing.T) {
	b := newBlocker()
	s := start(t, report("slow", b.run), func(o *metric.Options) { o.MaxCalls = 2 })
	id1 := s.host.StartCall(t, "slow", nil, nil)
	id2 := s.host.StartCall(t, "slow", nil, nil)
	<-b.entered
	<-b.entered
	over := s.host.Call(t, "slow", nil, nil)
	if over.End.GetCode() != uint32(codes.Unavailable) {
		t.Fatalf("third call end = %v, want UNAVAILABLE", over.End)
	}
	close(b.release)
	for _, id := range []string{id1, id2} {
		if r := s.host.WaitCall(t, id); r.End.GetCode() != 0 {
			t.Fatalf("%s end = %v", id, r.End)
		}
	}
	// the slots are free again
	again := s.host.Call(t, "slow", nil, nil)
	if again.End.GetCode() != 0 {
		t.Fatalf("a call after the slots freed ended %v", again.End)
	}
}

func TestADroppedStreamCancelsCallsInFlight(t *testing.T) {
	b := newBlocker()
	s := start(t, report("slow", b.run))
	s.host.StartCall(t, "slow", nil, nil)
	<-b.entered
	s.host.Drop()
	waitFor(t, "the call to be cancelled and a reconnect", func() bool { return s.host.Connects() == 2 })
}

func TestRequestHelpers(t *testing.T) {
	req := metric.Request{
		Params: map[string]any{
			"s": "x", "n": 3.0, "t": "2026-03-04T05:06:07-05:00", "bad": "nope", "ints": []any{1.0, 2.0}, "frac": []any{1.5},
			"notlist": "x", "null": nil, "num": 4.0,
		},
		TimeZones: map[string]string{"1001": "America/New_York", "9": "Not/AZone", "e": ""},
	}
	if v, err := req.String("s"); err != nil || v != "x" {
		t.Fatalf("String = %q, %v", v, err)
	}
	for _, name := range []string{"missing", "null", "num"} {
		if _, err := req.String(name); !errors.Is(err, metric.ErrInvalidArgument) {
			t.Fatalf("String(%s) = %v, want ErrInvalidArgument", name, err)
		}
	}
	if v, err := req.OptString("missing", "d"); err != nil || v != "d" {
		t.Fatalf("OptString = %q, %v", v, err)
	}
	if v, err := req.OptString("null", "d"); err != nil || v != "d" {
		t.Fatalf("OptString null = %q, %v", v, err)
	}
	if v, err := req.OptString("s", "d"); err != nil || v != "x" {
		t.Fatalf("OptString present = %q, %v", v, err)
	}
	if _, err := req.OptString("num", "d"); !errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("OptString num = %v", err)
	}
	if v, err := req.Time("t"); err != nil || !v.Equal(time.Date(2026, 3, 4, 10, 6, 7, 0, time.UTC)) || v.Location() != time.UTC {
		t.Fatalf("Time = %v, %v", v, err)
	}
	if _, err := req.Time("bad"); !errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("Time(bad) = %v", err)
	}
	if _, err := req.Time("missing"); !errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("Time(missing) = %v", err)
	}
	if v, err := req.Ints("ints"); err != nil || len(v) != 2 || v[0] != 1 || v[1] != 2 {
		t.Fatalf("Ints = %v, %v", v, err)
	}
	for _, name := range []string{"missing", "null"} {
		if v, err := req.Ints(name); err != nil || v != nil {
			t.Fatalf("Ints(%s) = %v, %v", name, v, err)
		}
	}
	for _, name := range []string{"frac", "notlist"} {
		if _, err := req.Ints(name); !errors.Is(err, metric.ErrInvalidArgument) {
			t.Fatalf("Ints(%s) = %v", name, err)
		}
	}
	loc, err := req.Zone("1001")
	if err != nil || loc.String() != "America/New_York" {
		t.Fatalf("Zone = %v, %v", loc, err)
	}
	if _, err := req.Zone("unknown"); !errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("Zone(unknown) = %v", err)
	}
	if _, err := req.Zone("e"); !errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("Zone(empty) = %v", err)
	}
	if _, err := req.Zone("9"); err == nil || errors.Is(err, metric.ErrInvalidArgument) {
		t.Fatalf("Zone(bad zone) = %v, want a plain error", err)
	}
}

func TestTableAppendChecksRows(t *testing.T) {
	tb := metric.NewTable(
		metric.Column{Name: "at", Type: metric.Timestamp},
		metric.Column{Name: "n", Type: metric.Int64, Nullable: true},
	)
	bad := [][]any{
		{t0},
		{t0, 1, 2},
		{nil, 1},
		{"2026", 1},
		{t0, "x"},
		{t0, 1.5},
	}
	for _, vals := range bad {
		if err := tb.Append(vals...); !errors.Is(err, metric.ErrBadRow) {
			t.Errorf("Append(%v) = %v, want ErrBadRow", vals, err)
		}
	}
	if tb.Len() != 0 {
		t.Fatalf("a rejected row was added: %d rows", tb.Len())
	}
	for _, v := range []any{1, int32(1), int64(1), uint32(1), nil} {
		if err := tb.Append(t0, v); err != nil {
			t.Errorf("Append(%T) = %v", v, err)
		}
	}
	if tb.Len() != 5 || strings.Join(tb.Columns(), ",") != "at,n" {
		t.Fatalf("table = %d rows %v", tb.Len(), tb.Columns())
	}
}

func TestEventsRoundTrip(t *testing.T) {
	flag := "late"
	in := []metric.Event{
		{SignalID: "1001", Time: t0, Code: 82, Param: 3, Sequence: 9},
		{SignalID: "a/b", Time: t0.Add(time.Hour), Code: 131, Param: 0, Sequence: 1 << 40, TimeFlag: &flag},
	}
	data, err := metric.EncodeEvents(in)
	if err != nil {
		t.Fatalf("EncodeEvents: %v", err)
	}
	out, err := metric.DecodeEvents(data)
	if err != nil {
		t.Fatalf("DecodeEvents: %v", err)
	}
	if len(out) != 2 || out[0].TimeFlag != nil || out[1].TimeFlag == nil || *out[1].TimeFlag != "late" {
		t.Fatalf("out = %+v", out)
	}
	out[1].TimeFlag, in[1].TimeFlag = nil, nil
	if out[0] != in[0] || out[1] != in[1] {
		t.Fatalf("out = %+v, in = %+v", out, in)
	}
	empty, err := metric.EncodeEvents(nil)
	if err != nil {
		t.Fatalf("EncodeEvents(nil): %v", err)
	}
	if evs, err := metric.DecodeEvents(empty); err != nil || len(evs) != 0 {
		t.Fatalf("DecodeEvents(empty) = %v, %v", evs, err)
	}
	if _, err := metric.DecodeEvents([]byte("garbage")); !errors.Is(err, metric.ErrBadEvents) {
		t.Fatalf("DecodeEvents(garbage) = %v", err)
	}
	if _, err := metric.DecodeEvents(nil); !errors.Is(err, metric.ErrBadEvents) {
		t.Fatalf("DecodeEvents(nil) = %v", err)
	}
}

func arrowBytes(t *testing.T, fields []arrow.Field, fill func(b *array.RecordBuilder)) []byte {
	t.Helper()
	schema := arrow.NewSchema(fields, nil)
	bld := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bld.Release()
	fill(bld)
	rec := bld.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Write(rec); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return buf.Bytes()
}

func TestDecodeEventsRefusesAWrongSchema(t *testing.T) {
	str := arrow.BinaryTypes.String
	ts := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	u32, u64 := arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64
	full := func(codeType arrow.DataType, nullSignal bool, extra ...arrow.Field) []byte {
		fields := []arrow.Field{
			{Name: "signal_id", Type: str, Nullable: true}, {Name: "event_time", Type: ts},
			{Name: "event_code", Type: codeType}, {Name: "event_param", Type: u32},
			{Name: "sequence", Type: u64}, {Name: "time_flag", Type: str, Nullable: true},
		}
		fields = append(fields, extra...)
		return arrowBytes(t, fields, func(b *array.RecordBuilder) {
			if nullSignal {
				b.Field(0).AppendNull()
			} else {
				b.Field(0).(*array.StringBuilder).Append("1001")
			}
			b.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(t0.UnixMicro()))
			if codeType == str {
				b.Field(2).(*array.StringBuilder).Append("82")
			} else {
				b.Field(2).(*array.Uint32Builder).Append(82)
			}
			b.Field(3).(*array.Uint32Builder).Append(1)
			b.Field(4).(*array.Uint64Builder).Append(1)
			b.Field(5).AppendNull()
			for i := range extra {
				b.Field(6 + i).(*array.Uint64Builder).Append(1)
			}
		})
	}
	onlySignal := arrowBytes(t, []arrow.Field{{Name: "signal_id", Type: str}}, func(b *array.RecordBuilder) {
		b.Field(0).(*array.StringBuilder).Append("1001")
	})
	dup := arrowBytes(t, []arrow.Field{{Name: "signal_id", Type: str}, {Name: "signal_id", Type: str}}, func(b *array.RecordBuilder) {
		b.Field(0).(*array.StringBuilder).Append("1001")
		b.Field(1).(*array.StringBuilder).Append("1001")
	})
	for name, data := range map[string][]byte{
		"duplicate column":                  dup,
		"duplicate column in a full schema": full(u32, false, arrow.Field{Name: "sequence", Type: u64}),
		"missing columns":                   onlySignal,
		"wrong type":                        full(str, false),
		"null signal":                       full(u32, true),
	} {
		if _, err := metric.DecodeEvents(data); !errors.Is(err, metric.ErrBadEvents) {
			t.Errorf("%s: DecodeEvents = %v, want ErrBadEvents", name, err)
		}
	}
	if evs, err := metric.DecodeEvents(full(u32, false)); err != nil || len(evs) != 1 || evs[0].Code != 82 {
		t.Fatalf("the control batch = %v, %v", evs, err)
	}
}

func TestARepeatedCallIDEndsTheStream(t *testing.T) {
	b := newBlocker()
	s := start(t, report("slow", b.run))
	s.host.StartCallID(t, "same", "slow", "", nil, nil)
	<-b.entered
	s.host.StartCallID(t, "same", "slow", "", nil, nil)
	waitFor(t, "a reconnect", func() bool { return s.host.Connects() == 2 })
}

func TestServeNeedsAPluginID(t *testing.T) {
	err := metric.Serve(context.Background(), settings.Settings{Host: "127.0.0.1:1", Token: "t"}, metric.Plugin{})
	if !errors.Is(err, metric.ErrNoPlugin) {
		t.Fatalf("Serve = %v, want ErrNoPlugin", err)
	}
}

func TestServeUsesTheMethodIDAsThePluginIDAndStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- metric.Serve(ctx, settings.Settings{Host: "127.0.0.1:1", Token: "t", MethodID: "from-settings"}, metric.Plugin{})
	}()
	settle()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve = %v, want nil after cancel", err)
		}
	case <-time.After(metrictest.Wait):
		t.Fatal("Serve did not return after cancel")
	}
}

func TestACallIDMayBeReusedOnceTheCallEnded(t *testing.T) {
	s := start(t, report("r", func(context.Context, metric.Request) (*metric.Table, error) {
		return metric.NewTable(metric.Column{Name: "a", Type: metric.Int64}), nil
	}))
	for i := 0; i < 2; i++ {
		s.host.StartCallID(t, "again", "r", "", nil, nil)
		if res := s.host.WaitCall(t, "again"); res.End.GetCode() != 0 {
			t.Fatalf("call %d end = %v", i, res.End)
		}
		settle()
	}
	if s.host.Connects() != 1 {
		t.Fatal("reusing a finished call id ended the stream")
	}
}

func TestACallCancelledWhileItRanSendsNothingButTheEnd(t *testing.T) {
	entered := make(chan struct{})
	s := start(t, report("r", func(ctx context.Context, _ metric.Request) (*metric.Table, error) {
		close(entered)
		<-ctx.Done()
		// a report that ignores its context and returns rows anyway
		tb := metric.NewTable(metric.Column{Name: "a", Type: metric.Int64})
		if err := tb.Append(1); err != nil {
			return nil, err
		}
		return tb, nil
	}))
	id := s.host.StartCall(t, "r", nil, nil)
	<-entered
	s.host.CancelCall(t, id)
	res := s.host.WaitCall(t, id)
	if res.End.GetCode() != uint32(codes.Canceled) || res.ViewModel != nil || len(res.Rows) != 0 {
		t.Fatalf("result = %+v", res)
	}
}

func TestTheExportFormatReachesTheReport(t *testing.T) {
	var got string
	s := start(t, report("r", func(_ context.Context, req metric.Request) (*metric.Table, error) {
		got = req.ExportFormat
		return metric.NewTable(metric.Column{Name: "a", Type: metric.Int64}), nil
	}))
	s.host.StartCallID(t, "x", "r", "ndjson", nil, nil)
	if res := s.host.WaitCall(t, "x"); res.End.GetCode() != 0 || got != "ndjson" {
		t.Fatalf("end %v format %q", res.End, got)
	}
}
