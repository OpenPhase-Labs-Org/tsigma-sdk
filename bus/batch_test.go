package bus

// ASSUMPTIONS:
// - The builder is `Build(signalID string, events []Event, limit int) ([]*openphasev1.CompactEventBatch, error)`.
// - The input event type is `bus.Event{Sequence uint64; Time time.Time; Code, Param uint32}`.
// - The sentinel for a limit too small for one event is `ErrLimitTooSmall`, checked with errors.Is.
// - Zero events (nil or empty) return zero batches and a nil error.
// - An offset of exactly math.MaxUint32 ms still fits in the current batch; one ms more starts a new batch.
// - Build does not reorder the caller's slice (it sorts a copy).

import (
	"errors"
	"math"
	"testing"
	"time"

	openphasev1 "github.com/OpenPhase-Labs-Org/tsigma-sdk/gen/openphase/v1"
	"google.golang.org/protobuf/proto"
)

// batchTestBase is a fixed controller-clock instant used by every batch test.
var batchTestBase = time.Date(2026, 12, 7, 10, 30, 0, 0, time.UTC)

// batchTestManyEvents returns n events spaced 7 ms apart, sequences 1..n.
func batchTestManyEvents(n int) []Event {
	evs := make([]Event, 0, n)
	for i := 0; i < n; i++ {
		evs = append(evs, Event{
			Sequence: uint64(i + 1),
			Time:     batchTestBase.Add(time.Duration(i*7) * time.Millisecond),
			Code:     uint32(i % 256),
			Param:    uint32(100000 + i),
		})
	}
	return evs
}

// batchTestFlatten reconstructs absolute events from batches, in batch order.
func batchTestFlatten(t *testing.T, batches []*openphasev1.CompactEventBatch) []Event {
	t.Helper()
	var out []Event
	for i, b := range batches {
		if len(b.GetEvents()) == 0 {
			t.Fatalf("batch %d has no events", i)
		}
		for _, ce := range b.GetEvents() {
			abs := b.GetBaseTimestampNs() + int64(ce.GetOffsetMs())*1_000_000
			out = append(out, Event{
				Sequence: ce.GetSequence(),
				Time:     time.Unix(0, abs).UTC(),
				Code:     ce.GetCode(),
				Param:    ce.GetParam(),
			})
		}
	}
	return out
}

func TestBuildBatchFields(t *testing.T) {
	signalID := "sig/1 x.y*>"
	evs := []Event{
		{Sequence: 10, Time: batchTestBase, Code: 1, Param: 2},
		{Sequence: 11, Time: batchTestBase.Add(1500 * time.Millisecond), Code: 82, Param: 7},
		{Sequence: 12, Time: batchTestBase.Add(2500*time.Millisecond + 900*time.Microsecond), Code: 81, Param: 4294967295},
	}
	batches, err := Build(signalID, evs, 1<<20)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want 1", len(batches))
	}
	b := batches[0]
	if b.GetIntersectionId() != signalID {
		t.Errorf("IntersectionId = %q, want raw %q", b.GetIntersectionId(), signalID)
	}
	if b.GetClockSource() != openphasev1.ClockSource_CLOCK_SOURCE_UNSPECIFIED {
		t.Errorf("ClockSource = %v, want CLOCK_SOURCE_UNSPECIFIED", b.GetClockSource())
	}
	if b.GetBaseTimestampNs() != batchTestBase.UnixNano() {
		t.Errorf("BaseTimestampNs = %d, want %d", b.GetBaseTimestampNs(), batchTestBase.UnixNano())
	}
	want := []struct {
		offset, code, param uint32
		seq                 uint64
	}{
		{0, 1, 2, 10},
		{1500, 82, 7, 11},
		{2500, 81, 4294967295, 12},
	}
	got := b.GetEvents()
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d", len(got), len(want))
	}
	for i, w := range want {
		ce := got[i]
		if ce.GetOffsetMs() != w.offset {
			t.Errorf("event %d OffsetMs = %d, want %d", i, ce.GetOffsetMs(), w.offset)
		}
		if ce.GetCode() != w.code || ce.GetParam() != w.param {
			t.Errorf("event %d code/param = %d/%d, want %d/%d", i, ce.GetCode(), ce.GetParam(), w.code, w.param)
		}
		if ce.GetSequence() != w.seq {
			t.Errorf("event %d Sequence = %d, want %d", i, ce.GetSequence(), w.seq)
		}
	}
}

func TestBuildBaseIsEarliest(t *testing.T) {
	evs := []Event{
		{Sequence: 2, Time: batchTestBase.Add(5 * time.Second), Code: 1},
		{Sequence: 1, Time: batchTestBase.Add(3 * time.Second), Code: 2},
	}
	batches, err := Build("s1", evs, 1<<20)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want 1", len(batches))
	}
	wantBase := batchTestBase.Add(3 * time.Second).UnixNano()
	if batches[0].GetBaseTimestampNs() != wantBase {
		t.Errorf("BaseTimestampNs = %d, want %d", batches[0].GetBaseTimestampNs(), wantBase)
	}
	got := batches[0].GetEvents()
	if len(got) != 2 || got[0].GetOffsetMs() != 0 || got[1].GetOffsetMs() != 2000 {
		t.Errorf("offsets wrong: %v", got)
	}
}

func TestBuildOrdersTimeThenSeq(t *testing.T) {
	t1 := batchTestBase.Add(time.Second)
	evs := []Event{
		{Sequence: 9, Time: t1, Code: 9},
		{Sequence: 5, Time: batchTestBase.Add(2 * time.Second), Code: 5},
		{Sequence: 3, Time: t1, Code: 3},
		{Sequence: 7, Time: batchTestBase, Code: 7},
		{Sequence: 4, Time: t1, Code: 4},
	}
	batches, err := Build("s1", evs, 1<<20)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want 1", len(batches))
	}
	wantSeq := []uint64{7, 3, 4, 9, 5}
	wantOff := []uint32{0, 1000, 1000, 1000, 2000}
	got := batches[0].GetEvents()
	if len(got) != len(wantSeq) {
		t.Fatalf("got %d events, want %d", len(got), len(wantSeq))
	}
	for i := range wantSeq {
		if got[i].GetSequence() != wantSeq[i] || got[i].GetOffsetMs() != wantOff[i] {
			t.Errorf("event %d = seq %d off %d, want seq %d off %d",
				i, got[i].GetSequence(), got[i].GetOffsetMs(), wantSeq[i], wantOff[i])
		}
	}
}

func TestBuildKeepsCallerSlice(t *testing.T) {
	evs := []Event{
		{Sequence: 2, Time: batchTestBase.Add(time.Second)},
		{Sequence: 1, Time: batchTestBase},
	}
	if _, err := Build("s1", evs, 1<<20); err != nil {
		t.Fatalf("Build: %v", err)
	}
	if evs[0].Sequence != 2 || evs[1].Sequence != 1 {
		t.Errorf("caller slice reordered: %v", evs)
	}
}

func TestBuildNoEventsNoBatches(t *testing.T) {
	for _, tc := range []struct {
		name string
		evs  []Event
	}{
		{"nil", nil},
		{"empty", []Event{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batches, err := Build("s1", tc.evs, 1<<20)
			if err != nil {
				t.Fatalf("Build: %v", err)
			}
			if len(batches) != 0 {
				t.Errorf("got %d batches, want 0", len(batches))
			}
		})
	}
}

func TestBuildSplitsWithinLimit(t *testing.T) {
	evs := batchTestManyEvents(300)
	whole, err := Build("s1", evs, 1<<20)
	if err != nil {
		t.Fatalf("Build whole: %v", err)
	}
	if len(whole) != 1 {
		t.Fatalf("got %d batches with a large limit, want 1", len(whole))
	}
	limit := proto.Size(whole[0]) / 4

	batches, err := Build("s1", evs, limit)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) < 4 {
		t.Fatalf("got %d batches, want at least 4", len(batches))
	}
	for i, b := range batches {
		raw, err := proto.Marshal(b)
		if err != nil {
			t.Fatalf("batch %d marshal: %v", i, err)
		}
		if len(raw) > limit {
			t.Errorf("batch %d is %d bytes, limit %d", i, len(raw), limit)
		}
		if b.GetIntersectionId() != "s1" {
			t.Errorf("batch %d IntersectionId = %q", i, b.GetIntersectionId())
		}
		if b.GetClockSource() != openphasev1.ClockSource_CLOCK_SOURCE_UNSPECIFIED {
			t.Errorf("batch %d ClockSource = %v", i, b.GetClockSource())
		}
		if len(b.GetEvents()) > 0 && b.GetEvents()[0].GetOffsetMs() != 0 {
			t.Errorf("batch %d first offset = %d, want 0 (base is earliest)", i, b.GetEvents()[0].GetOffsetMs())
		}
	}
	got := batchTestFlatten(t, batches)
	if len(got) != len(evs) {
		t.Fatalf("got %d events across batches, want %d", len(got), len(evs))
	}
	for i := range evs {
		if got[i].Sequence != evs[i].Sequence || !got[i].Time.Equal(evs[i].Time) ||
			got[i].Code != evs[i].Code || got[i].Param != evs[i].Param {
			t.Errorf("event %d = %+v, want %+v", i, got[i], evs[i])
		}
	}
}

func TestBuildExactLimitFits(t *testing.T) {
	ev := Event{Sequence: 42, Time: batchTestBase, Code: 82, Param: 3}
	exact := &openphasev1.CompactEventBatch{
		IntersectionId:  "s1",
		BaseTimestampNs: batchTestBase.UnixNano(),
		ClockSource:     openphasev1.ClockSource_CLOCK_SOURCE_UNSPECIFIED,
		Events: []*openphasev1.CompactEvent{
			{OffsetMs: 0, Code: 82, Param: 3, Sequence: 42},
		},
	}
	size := proto.Size(exact)
	batches, err := Build("s1", []Event{ev}, size)
	if err != nil {
		t.Fatalf("Build at exact size %d: %v", size, err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want 1", len(batches))
	}
	if !proto.Equal(batches[0], exact) {
		t.Errorf("batch = %v, want %v", batches[0], exact)
	}
}

func TestBuildDeterministic(t *testing.T) {
	evs := batchTestManyEvents(250)
	evs[3], evs[200] = evs[200], evs[3]
	const limit = 512
	a, err := Build("s1", evs, limit)
	if err != nil {
		t.Fatalf("Build first: %v", err)
	}
	b, err := Build("s1", evs, limit)
	if err != nil {
		t.Fatalf("Build second: %v", err)
	}
	if len(a) != len(b) {
		t.Fatalf("batch counts differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			t.Errorf("batch %d differs between runs", i)
		}
	}
}

func TestBuildFarEventNewBatch(t *testing.T) {
	far := batchTestBase.Add(time.Duration(math.MaxUint32+1) * time.Millisecond)
	evs := []Event{
		{Sequence: 1, Time: batchTestBase, Code: 1},
		{Sequence: 2, Time: far, Code: 2},
	}
	batches, err := Build("s1", evs, 1<<20)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) != 2 {
		t.Fatalf("got %d batches, want 2", len(batches))
	}
	if batches[1].GetBaseTimestampNs() != far.UnixNano() {
		t.Errorf("second base = %d, want %d", batches[1].GetBaseTimestampNs(), far.UnixNano())
	}
	got := batchTestFlatten(t, batches)
	if len(got) != 2 || got[0].Sequence != 1 || got[1].Sequence != 2 || !got[1].Time.Equal(far) {
		t.Errorf("events = %+v", got)
	}
}

func TestBuildMaxOffsetSameBatch(t *testing.T) {
	edge := batchTestBase.Add(time.Duration(math.MaxUint32) * time.Millisecond)
	evs := []Event{
		{Sequence: 1, Time: batchTestBase},
		{Sequence: 2, Time: edge},
	}
	batches, err := Build("s1", evs, 1<<20)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want 1", len(batches))
	}
	if off := batches[0].GetEvents()[1].GetOffsetMs(); off != math.MaxUint32 {
		t.Errorf("OffsetMs = %d, want %d", off, uint32(math.MaxUint32))
	}
}

func TestBuildLimitTooSmallErrors(t *testing.T) {
	ev := Event{Sequence: 42, Time: batchTestBase, Code: 82, Param: 3}
	one := &openphasev1.CompactEventBatch{
		IntersectionId:  "s1",
		BaseTimestampNs: batchTestBase.UnixNano(),
		ClockSource:     openphasev1.ClockSource_CLOCK_SOURCE_UNSPECIFIED,
		Events: []*openphasev1.CompactEvent{
			{OffsetMs: 0, Code: 82, Param: 3, Sequence: 42},
		},
	}
	for _, limit := range []int{0, 1, proto.Size(one) - 1} {
		batches, err := Build("s1", []Event{ev}, limit)
		if !errors.Is(err, ErrLimitTooSmall) {
			t.Errorf("limit %d: err = %v, want ErrLimitTooSmall", limit, err)
		}
		if len(batches) != 0 {
			t.Errorf("limit %d: got %d batches with error", limit, len(batches))
		}
	}
}
