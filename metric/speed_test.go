package metric_test

import (
	"errors"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
)

func TestSpeedReadingsRoundTrip(t *testing.T) {
	flag, speedFlag := "late", "unit_mismatch"
	in := []metric.SpeedReading{
		{SignalID: "1001", Time: t0, DetectorID: "z1", MPH: 35, KPH: 70, SpeedFlag: &speedFlag},
		{SignalID: "a/b", Time: t0.Add(time.Hour), DetectorID: "", MPH: 0, KPH: 0, TimeFlag: &flag},
	}
	data, err := metric.EncodeSpeed(in)
	if err != nil {
		t.Fatalf("EncodeSpeed: %v", err)
	}
	out, err := metric.DecodeSpeed(data)
	if err != nil {
		t.Fatalf("DecodeSpeed: %v", err)
	}
	if len(out) != 2 || out[0].TimeFlag != nil || out[1].TimeFlag == nil || *out[1].TimeFlag != "late" {
		t.Fatalf("out = %+v", out)
	}
	if out[0].SpeedFlag == nil || *out[0].SpeedFlag != "unit_mismatch" || out[1].SpeedFlag != nil {
		t.Fatalf("speed flags = %v, %v, want unit_mismatch and nil", out[0].SpeedFlag, out[1].SpeedFlag)
	}
	out[1].TimeFlag, in[1].TimeFlag = nil, nil
	out[0].SpeedFlag, in[0].SpeedFlag = nil, nil
	if out[0] != in[0] || out[1] != in[1] {
		t.Fatalf("out = %+v, in = %+v", out, in)
	}
	empty, err := metric.EncodeSpeed(nil)
	if err != nil {
		t.Fatalf("EncodeSpeed(nil): %v", err)
	}
	if rs, err := metric.DecodeSpeed(empty); err != nil || len(rs) != 0 {
		t.Fatalf("DecodeSpeed(empty) = %v, %v", rs, err)
	}
	for name, b := range map[string][]byte{"garbage": []byte("garbage"), "nil": nil} {
		if _, err := metric.DecodeSpeed(b); !errors.Is(err, metric.ErrBadEvents) {
			t.Errorf("DecodeSpeed(%s) = %v", name, err)
		}
	}
}

func TestDecodeSpeedRefusesAWrongSchema(t *testing.T) {
	str := arrow.BinaryTypes.String
	ts := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	u32 := arrow.PrimitiveTypes.Uint32
	full := func(mphType arrow.DataType, drop string) []byte {
		fields := []arrow.Field{
			{Name: "signal_id", Type: str}, {Name: "event_time", Type: ts}, {Name: "detector_id", Type: str},
			{Name: "mph", Type: mphType}, {Name: "kph", Type: u32}, {Name: "time_flag", Type: str, Nullable: true},
			{Name: "speed_flag", Type: str, Nullable: true},
		}
		var kept []arrow.Field
		for _, f := range fields {
			if f.Name != drop {
				kept = append(kept, f)
			}
		}
		return arrowBytes(t, kept, func(b *array.RecordBuilder) {
			for i, f := range kept {
				switch f.Type.ID() {
				case arrow.STRING:
					if f.Nullable {
						b.Field(i).AppendNull()
					} else {
						b.Field(i).(*array.StringBuilder).Append("x")
					}
				case arrow.TIMESTAMP:
					b.Field(i).(*array.TimestampBuilder).Append(0)
				case arrow.UINT32:
					b.Field(i).(*array.Uint32Builder).Append(1)
				case arrow.INT64:
					b.Field(i).(*array.Int64Builder).Append(1)
				}
			}
		})
	}
	if _, err := metric.DecodeSpeed(full(arrow.PrimitiveTypes.Uint32, "")); err != nil {
		t.Fatalf("a good schema failed: %v", err)
	}
	for name, data := range map[string][]byte{
		"mph is int64":   full(arrow.PrimitiveTypes.Int64, ""),
		"no mph":         full(arrow.PrimitiveTypes.Uint32, "mph"),
		"no detector_id": full(arrow.PrimitiveTypes.Uint32, "detector_id"),
		"no kph":         full(arrow.PrimitiveTypes.Uint32, "kph"),
		"no event_time":  full(arrow.PrimitiveTypes.Uint32, "event_time"),
		"no signal_id":   full(arrow.PrimitiveTypes.Uint32, "signal_id"),
		"no time_flag":   full(arrow.PrimitiveTypes.Uint32, "time_flag"),
		"no speed_flag":  full(arrow.PrimitiveTypes.Uint32, "speed_flag"),
	} {
		if _, err := metric.DecodeSpeed(data); !errors.Is(err, metric.ErrBadEvents) {
			t.Errorf("%s: err = %v, want ErrBadEvents", name, err)
		}
	}
}

func TestDecodeSpeedRefusesANullInARequiredColumn(t *testing.T) {
	str := arrow.BinaryTypes.String
	u32 := arrow.PrimitiveTypes.Uint32
	for _, nullCol := range []string{"mph", "kph"} {
		fields := []arrow.Field{
			{Name: "signal_id", Type: str}, {Name: "event_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
			{Name: "detector_id", Type: str}, {Name: "mph", Type: u32, Nullable: true}, {Name: "kph", Type: u32, Nullable: true},
			{Name: "time_flag", Type: str, Nullable: true},
		}
		data := arrowBytes(t, fields, func(b *array.RecordBuilder) {
			b.Field(0).(*array.StringBuilder).Append("x")
			b.Field(1).(*array.TimestampBuilder).Append(0)
			b.Field(2).(*array.StringBuilder).Append("d")
			for i, n := range []string{"mph", "kph"} {
				if n == nullCol {
					b.Field(3 + i).(*array.Uint32Builder).AppendNull()
				} else {
					b.Field(3 + i).(*array.Uint32Builder).Append(1)
				}
			}
			b.Field(5).(*array.StringBuilder).AppendNull()
		})
		if _, err := metric.DecodeSpeed(data); !errors.Is(err, metric.ErrBadEvents) {
			t.Errorf("null %s: err = %v", nullCol, err)
		}
	}
}
