package bus

import (
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	sensorv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/sensor/v1"
)

var speedBase = time.Date(2026, 12, 7, 10, 30, 0, 0, time.UTC)

func speedReadings(n int) []SpeedReading {
	out := make([]SpeedReading, n)
	for i := range out {
		out[i] = SpeedReading{Time: speedBase.Add(time.Duration(i*7) * time.Millisecond), DetectorID: "zone-" + string(rune('A'+i%20)), MPH: uint32(20 + i%60), KPH: uint32(32 + i%90)}
	}
	return out
}

func flattenSpeed(t *testing.T, bs []*sensorv1.SpeedEventBatch) []SpeedReading {
	t.Helper()
	var out []SpeedReading
	for i, b := range bs {
		if len(b.GetEvents()) == 0 {
			t.Fatalf("batch %d has no events", i)
		}
		for _, e := range b.GetEvents() {
			abs := b.GetBaseTimestampNs() + int64(e.GetOffsetMs())*1_000_000
			out = append(out, SpeedReading{Time: time.Unix(0, abs).UTC(), DetectorID: e.GetDetectorId(), MPH: e.GetMph(), KPH: e.GetKph()})
		}
	}
	return out
}

func TestBuildSpeedOfNothingIsNoBatches(t *testing.T) {
	for _, in := range [][]SpeedReading{nil, {}} {
		bs, err := BuildSpeed("0042", in, 1000)
		if err != nil || len(bs) != 0 {
			t.Fatalf("BuildSpeed(%v) = %v, %v", in, bs, err)
		}
	}
}

func TestBuildSpeedSortsByTimeAndKeepsEveryReadingAsObserved(t *testing.T) {
	in := []SpeedReading{
		{Time: speedBase.Add(2 * time.Second), DetectorID: "b", MPH: 200, KPH: 7},
		{Time: speedBase, DetectorID: "", MPH: 0, KPH: 0},
		{Time: speedBase.Add(time.Second), DetectorID: "a", MPH: 35, KPH: 56},
	}
	orig := append([]SpeedReading(nil), in...)
	bs, err := BuildSpeed("0042", in, 1<<20)
	if err != nil {
		t.Fatalf("BuildSpeed: %v", err)
	}
	if len(bs) != 1 || bs[0].GetIntersectionId() != "0042" || bs[0].GetBaseTimestampNs() != speedBase.UnixNano() {
		t.Fatalf("batches = %v", bs)
	}
	want := []SpeedReading{in[1], in[2], in[0]}
	got := flattenSpeed(t, bs)
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("reading %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	for i := range in {
		if in[i] != orig[i] {
			t.Fatal("the caller's slice was reordered")
		}
	}
	if bs[0].GetEvents()[1].GetOffsetMs() != 1000 {
		t.Errorf("offset = %d", bs[0].GetEvents()[1].GetOffsetMs())
	}
}

func TestBuildSpeedSplitsUnderTheLimitWithoutLosingAReading(t *testing.T) {
	in := speedReadings(500)
	const limit = 300
	bs, err := BuildSpeed("0042", in, limit)
	if err != nil {
		t.Fatalf("BuildSpeed: %v", err)
	}
	if len(bs) < 2 {
		t.Fatalf("batches = %d, want a split", len(bs))
	}
	for i, b := range bs {
		if n := proto.Size(b); n > limit {
			t.Errorf("batch %d is %d bytes, over %d", i, n, limit)
		}
	}
	got := flattenSpeed(t, bs)
	if len(got) != len(in) {
		t.Fatalf("readings = %d, want %d", len(got), len(in))
	}
	for i := range in {
		if got[i] != in[i] {
			t.Fatalf("reading %d = %+v, want %+v", i, got[i], in[i])
		}
	}
}

func TestBuildSpeedFillsABatchToItsLimit(t *testing.T) {
	in := speedReadings(500)
	whole, err := BuildSpeed("0042", in, 1<<20)
	if err != nil || len(whole) != 1 {
		t.Fatalf("whole: %v, %v", whole, err)
	}
	size := proto.Size(whole[0])
	bs, err := BuildSpeed("0042", in, size)
	if err != nil || len(bs) != 1 {
		t.Fatalf("a limit equal to the size gave %d batches (%v)", len(bs), err)
	}
	bs, err = BuildSpeed("0042", in, size-1)
	if err != nil || len(bs) != 2 {
		t.Fatalf("a limit one under the size gave %d batches (%v)", len(bs), err)
	}
}

func TestBuildSpeedRefusesALimitThatHoldsNoReading(t *testing.T) {
	_, err := BuildSpeed("0042", speedReadings(1), 3)
	if !errors.Is(err, ErrLimitTooSmall) {
		t.Fatalf("err = %v, want ErrLimitTooSmall", err)
	}
}

func TestBuildSpeedStartsANewBatchWhenAnOffsetWouldOverflow(t *testing.T) {
	edge := speedBase.Add(time.Duration(math.MaxUint32) * time.Millisecond)
	in := []SpeedReading{{Time: speedBase, DetectorID: "a", MPH: 1, KPH: 1}, {Time: edge, DetectorID: "a", MPH: 2, KPH: 3}}
	bs, err := BuildSpeed("0042", in, 1<<20)
	if err != nil || len(bs) != 1 {
		t.Fatalf("an offset of exactly MaxUint32 ms gave %d batches (%v)", len(bs), err)
	}
	in[1].Time = edge.Add(time.Millisecond)
	bs, err = BuildSpeed("0042", in, 1<<20)
	if err != nil || len(bs) != 2 {
		t.Fatalf("an offset one ms over gave %d batches (%v)", len(bs), err)
	}
	if bs[1].GetBaseTimestampNs() != in[1].Time.UnixNano() {
		t.Errorf("the second batch's base = %d", bs[1].GetBaseTimestampNs())
	}
}
