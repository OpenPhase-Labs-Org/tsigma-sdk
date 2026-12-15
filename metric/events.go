package metric

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// ErrBadEvents reports committed events that do not match the TYPES.md schema.
var ErrBadEvents = errors.New("metric: committed events do not match the schema")

// eventSchema is the committed-event row of TYPES.md.
var eventSchema = arrow.NewSchema([]arrow.Field{
	{Name: "signal_id", Type: arrow.BinaryTypes.String},
	{Name: "event_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: "event_code", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "event_param", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "sequence", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "time_flag", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

// EncodeEvents encodes events as the Arrow IPC stream a CommittedBatch carries.
// The host side and test hosts use it.
func EncodeEvents(events []Event) ([]byte, error) {
	bld := array.NewRecordBuilder(memory.DefaultAllocator, eventSchema)
	defer bld.Release()
	for _, e := range events {
		ts, err := arrow.TimestampFromTime(e.Time, arrow.Microsecond)
		if err != nil {
			return nil, fmt.Errorf("metric: event time: %w", err)
		}
		bld.Field(0).(*array.StringBuilder).Append(e.SignalID)
		bld.Field(1).(*array.TimestampBuilder).Append(ts)
		bld.Field(2).(*array.Uint32Builder).Append(e.Code)
		bld.Field(3).(*array.Uint32Builder).Append(e.Param)
		bld.Field(4).(*array.Uint64Builder).Append(e.Sequence)
		flag := bld.Field(5).(*array.StringBuilder)
		if e.TimeFlag == nil {
			flag.AppendNull()
		} else {
			flag.Append(*e.TimeFlag)
		}
	}
	rec := bld.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(eventSchema))
	if err := w.Write(rec); err != nil {
		return nil, fmt.Errorf("metric: write events: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("metric: close event writer: %w", err)
	}
	return buf.Bytes(), nil
}

// DecodeEvents decodes the Arrow IPC stream of a CommittedBatch. A column that
// is missing or has another type is an error wrapping ErrBadEvents.
func DecodeEvents(ipcBytes []byte) ([]Event, error) {
	r, err := ipc.NewReader(bytes.NewReader(ipcBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: open stream: %w", ErrBadEvents, err)
	}
	defer r.Release()
	var out []Event
	for r.Next() {
		evs, err := decodeRecord(r.RecordBatch())
		if err != nil {
			return nil, err
		}
		out = append(out, evs...)
	}
	if err := r.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: read stream: %w", ErrBadEvents, err)
	}
	return out, nil
}

// column returns the named column of rec as T.
func column[T arrow.Array](rec arrow.RecordBatch, name string) (T, error) {
	var zero T
	idx := rec.Schema().FieldIndices(name)
	if len(idx) != 1 {
		return zero, fmt.Errorf("%w: column %q", ErrBadEvents, name)
	}
	col, ok := rec.Column(idx[0]).(T)
	if !ok {
		return zero, fmt.Errorf("%w: column %q has type %s", ErrBadEvents, name, rec.Column(idx[0]).DataType())
	}
	return col, nil
}

func decodeRecord(rec arrow.RecordBatch) ([]Event, error) {
	sig, err := column[*array.String](rec, "signal_id")
	if err != nil {
		return nil, err
	}
	at, err := column[*array.Timestamp](rec, "event_time")
	if err != nil {
		return nil, err
	}
	code, err := column[*array.Uint32](rec, "event_code")
	if err != nil {
		return nil, err
	}
	param, err := column[*array.Uint32](rec, "event_param")
	if err != nil {
		return nil, err
	}
	seq, err := column[*array.Uint64](rec, "sequence")
	if err != nil {
		return nil, err
	}
	flag, err := column[*array.String](rec, "time_flag")
	if err != nil {
		return nil, err
	}
	unit := at.DataType().(*arrow.TimestampType).Unit
	out := make([]Event, int(rec.NumRows()))
	for i := range out {
		if sig.IsNull(i) || at.IsNull(i) || code.IsNull(i) || param.IsNull(i) || seq.IsNull(i) {
			return nil, fmt.Errorf("%w: null in a required column at row %d", ErrBadEvents, i)
		}
		out[i] = Event{
			SignalID: sig.Value(i),
			Time:     at.Value(i).ToTime(unit).UTC(),
			Code:     code.Value(i),
			Param:    param.Value(i),
			Sequence: seq.Value(i),
		}
		if !flag.IsNull(i) {
			f := flag.Value(i)
			out[i].TimeFlag = &f
		}
	}
	return out, nil
}
