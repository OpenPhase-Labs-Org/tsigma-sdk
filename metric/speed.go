package metric

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// SpeedReading is one committed vehicle speed reading, as the host stored it
// (TYPES.md, "Committed speed readings"). The key of an idempotent write is every
// field but TimeFlag.
type SpeedReading struct {
	SignalID string
	Time     time.Time
	// DetectorID is the sensor's own identifier of the detection zone, as
	// observed.
	DetectorID string
	MPH        uint32
	KPH        uint32
	// TimeFlag is set when the host flagged the reading's time; nil otherwise.
	TimeFlag *string
	// SpeedFlag is set when the host flagged the reading's speeds
	// ("out_of_range", "unit_mismatch"); nil otherwise.
	SpeedFlag *string
}

// speedSchema is the committed speed reading row of TYPES.md.
var speedSchema = arrow.NewSchema([]arrow.Field{
	{Name: "signal_id", Type: arrow.BinaryTypes.String},
	{Name: "event_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: "detector_id", Type: arrow.BinaryTypes.String},
	{Name: "mph", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "kph", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "time_flag", Type: arrow.BinaryTypes.String, Nullable: true},
	{Name: "speed_flag", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

// EncodeSpeed encodes readings as the Arrow IPC stream a speed CommittedBatch
// carries. The host side and test hosts use it.
func EncodeSpeed(readings []SpeedReading) ([]byte, error) {
	bld := array.NewRecordBuilder(memory.DefaultAllocator, speedSchema)
	defer bld.Release()
	for _, r := range readings {
		ts, err := arrow.TimestampFromTime(r.Time, arrow.Microsecond)
		if err != nil {
			return nil, fmt.Errorf("metric: speed reading time: %w", err)
		}
		bld.Field(0).(*array.StringBuilder).Append(r.SignalID)
		bld.Field(1).(*array.TimestampBuilder).Append(ts)
		bld.Field(2).(*array.StringBuilder).Append(r.DetectorID)
		bld.Field(3).(*array.Uint32Builder).Append(r.MPH)
		bld.Field(4).(*array.Uint32Builder).Append(r.KPH)
		appendOptional(bld.Field(5).(*array.StringBuilder), r.TimeFlag)
		appendOptional(bld.Field(6).(*array.StringBuilder), r.SpeedFlag)
	}
	rec := bld.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(speedSchema))
	if err := w.Write(rec); err != nil {
		return nil, fmt.Errorf("metric: write speed readings: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("metric: close speed writer: %w", err)
	}
	return buf.Bytes(), nil
}

// DecodeSpeed decodes the Arrow IPC stream of a speed CommittedBatch. A column
// that is missing or has another type is an error wrapping ErrBadEvents.
func DecodeSpeed(ipcBytes []byte) ([]SpeedReading, error) {
	r, err := ipc.NewReader(bytes.NewReader(ipcBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: open stream: %w", ErrBadEvents, err)
	}
	defer r.Release()
	var out []SpeedReading
	for r.Next() {
		rs, err := decodeSpeedRecord(r.RecordBatch())
		if err != nil {
			return nil, err
		}
		out = append(out, rs...)
	}
	if err := r.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: read stream: %w", ErrBadEvents, err)
	}
	return out, nil
}

func decodeSpeedRecord(rec arrow.RecordBatch) ([]SpeedReading, error) {
	sig, err := column[*array.String](rec, "signal_id")
	if err != nil {
		return nil, err
	}
	at, err := column[*array.Timestamp](rec, "event_time")
	if err != nil {
		return nil, err
	}
	det, err := column[*array.String](rec, "detector_id")
	if err != nil {
		return nil, err
	}
	mph, err := column[*array.Uint32](rec, "mph")
	if err != nil {
		return nil, err
	}
	kph, err := column[*array.Uint32](rec, "kph")
	if err != nil {
		return nil, err
	}
	flag, err := column[*array.String](rec, "time_flag")
	if err != nil {
		return nil, err
	}
	speedFlag, err := column[*array.String](rec, "speed_flag")
	if err != nil {
		return nil, err
	}
	unit := at.DataType().(*arrow.TimestampType).Unit
	out := make([]SpeedReading, int(rec.NumRows()))
	for i := range out {
		if sig.IsNull(i) || at.IsNull(i) || det.IsNull(i) || mph.IsNull(i) || kph.IsNull(i) {
			return nil, fmt.Errorf("%w: null in a required column at row %d", ErrBadEvents, i)
		}
		out[i] = SpeedReading{
			SignalID: sig.Value(i), Time: at.Value(i).ToTime(unit).UTC(),
			DetectorID: det.Value(i), MPH: mph.Value(i), KPH: kph.Value(i),
		}
		out[i].TimeFlag = optional(flag, i)
		out[i].SpeedFlag = optional(speedFlag, i)
	}
	return out, nil
}

// appendOptional appends *v, or a null when v is nil.
func appendOptional(b *array.StringBuilder, v *string) {
	if v == nil {
		b.AppendNull()
		return
	}
	b.Append(*v)
}

// optional is row i of a nullable string column: nil for a null.
func optional(col *array.String, i int) *string {
	if col.IsNull(i) {
		return nil
	}
	v := col.Value(i)
	return &v
}
