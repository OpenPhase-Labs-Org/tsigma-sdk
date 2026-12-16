package bus

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	sensorv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/sensor/v1"
)

// SpeedReading is one vehicle speed reading to be batched, as the sensor
// reported it: nothing in it is clamped, rounded, derived or dropped. Time is
// the sensor's own clock, or the receive time in UTC for a sensor that does
// not timestamp its readings.
type SpeedReading struct {
	Time       time.Time
	DetectorID string
	MPH        uint32
	KPH        uint32
}

// BuildSpeed groups readings into SpeedEventBatch messages for one signal. The
// readings are sorted by time on a copy; the caller's slice is not changed. Each
// batch carries the signal id and the earliest reading time in it as the base,
// and every reading its whole-millisecond offset from that base. A batch is
// closed when the next reading would push its marshalled size over limit or its
// offset past a uint32. Zero readings give zero batches. A limit too small for
// a single reading returns ErrLimitTooSmall.
func BuildSpeed(signalID string, readings []SpeedReading, limit int) ([]*sensorv1.SpeedEventBatch, error) {
	if len(readings) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(readings)
	slices.SortStableFunc(sorted, func(a, b SpeedReading) int { return cmp.Compare(a.Time.UnixNano(), b.Time.UnixNano()) })

	var (
		batches []*sensorv1.SpeedEventBatch
		cur     *sensorv1.SpeedEventBatch
		base    time.Time
		size    int
	)
	start := func(r SpeedReading) {
		base = r.Time
		cur = &sensorv1.SpeedEventBatch{IntersectionId: signalID, BaseTimestampNs: r.Time.UnixNano()}
		size = proto.Size(cur)
		batches = append(batches, cur)
	}
	for _, r := range sorted {
		if cur != nil && r.Time.Sub(base).Milliseconds() > math.MaxUint32 {
			cur = nil
		}
		if cur == nil {
			start(r)
		}
		e, grow := speedEvent(r, base)
		if size+grow > limit && len(cur.Events) > 0 {
			start(r)
			e, grow = speedEvent(r, base)
		}
		if size+grow > limit {
			return nil, fmt.Errorf("build speed batch for a reading of %s within %d bytes: %w", r.Time.UTC().Format(time.RFC3339Nano), limit, ErrLimitTooSmall)
		}
		cur.Events = append(cur.Events, e)
		size += grow
	}
	return batches, nil
}

// speedEvent converts r relative to base and returns it with the exact number
// of bytes it adds to a marshalled batch.
func speedEvent(r SpeedReading, base time.Time) (*sensorv1.SpeedEvent, int) {
	e := &sensorv1.SpeedEvent{
		OffsetMs:   uint32(r.Time.Sub(base).Milliseconds()),
		DetectorId: r.DetectorID,
		Mph:        r.MPH,
		Kph:        r.KPH,
	}
	return e, proto.Size(&sensorv1.SpeedEventBatch{Events: []*sensorv1.SpeedEvent{e}})
}
