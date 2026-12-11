package bus

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	openphasev1 "github.com/OpenPhase-Labs-Org/tsigma-sdk/gen/openphase/v1"
	"google.golang.org/protobuf/proto"
)

// ErrLimitTooSmall reports a byte limit too small to hold one event.
var ErrLimitTooSmall = errors.New("bus: byte limit too small for one event")

// Event is one decoded controller event to be batched. Time is the
// controller's own clock.
type Event struct {
	Sequence uint64
	Time     time.Time
	Code     uint32
	Param    uint32
}

// Build groups events into CompactEventBatch messages for one signal. The
// events are sorted by time, ties by sequence, on a copy; the caller's slice
// is not changed. Each batch carries the raw signal ID, an unspecified clock
// source and the earliest event time in it as the base; every event carries
// its sequence and its whole-millisecond offset from that base. A batch is
// closed when the next event would push its marshalled size over limit or
// its offset past a uint32. Zero events give zero batches. A limit too
// small for a single event returns ErrLimitTooSmall.
func Build(signalID string, events []Event, limit int) ([]*openphasev1.CompactEventBatch, error) {
	if len(events) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(events)
	slices.SortStableFunc(sorted, func(a, b Event) int {
		if c := a.Time.Compare(b.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Sequence, b.Sequence)
	})

	var (
		batches []*openphasev1.CompactEventBatch
		cur     *openphasev1.CompactEventBatch
		base    time.Time
		size    int
	)
	start := func(e Event) {
		base = e.Time
		cur = &openphasev1.CompactEventBatch{
			IntersectionId:  signalID,
			BaseTimestampNs: e.Time.UnixNano(),
			ClockSource:     openphasev1.ClockSource_CLOCK_SOURCE_UNSPECIFIED,
		}
		size = proto.Size(cur)
		batches = append(batches, cur)
	}

	for _, e := range sorted {
		if cur != nil && e.Time.Sub(base).Milliseconds() > math.MaxUint32 {
			cur = nil
		}
		if cur == nil {
			start(e)
		}
		ce, grow := compactEvent(e, base)
		if size+grow > limit && len(cur.Events) > 0 {
			start(e)
			ce, grow = compactEvent(e, base)
		}
		if size+grow > limit {
			return nil, fmt.Errorf("build batch for sequence %d within %d bytes: %w", e.Sequence, limit, ErrLimitTooSmall)
		}
		cur.Events = append(cur.Events, ce)
		size += grow
	}
	return batches, nil
}

// compactEvent converts e relative to base and returns it with the exact
// number of bytes it adds to a marshalled batch. The size is measured as a
// batch holding only this event, whose other fields are all default and so
// contribute nothing.
func compactEvent(e Event, base time.Time) (*openphasev1.CompactEvent, int) {
	ce := &openphasev1.CompactEvent{
		OffsetMs: uint32(e.Time.Sub(base).Milliseconds()),
		Code:     e.Code,
		Param:    e.Param,
		Sequence: e.Sequence,
	}
	grow := proto.Size(&openphasev1.CompactEventBatch{Events: []*openphasev1.CompactEvent{ce}})
	return ce, grow
}
