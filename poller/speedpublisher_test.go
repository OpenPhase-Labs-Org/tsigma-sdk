package poller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	sensorv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/sensor/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
)

const speedStreamName = "TSIGMA_SPEED_TEST"

var speedProvenance = bus.Provenance{Method: bus.MethodUDPListen, Decoder: "wavetronix"}

func speedStart(t *testing.T, withStream bool) (*pubHarness, *SpeedPublisher) {
	t.Helper()
	h := pubStart(t)
	if withStream {
		ctx, cancel := context.WithTimeout(context.Background(), testWait)
		defer cancel()
		if _, err := h.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: speedStreamName, Subjects: []string{bus.SpeedWildcard}}); err != nil {
			t.Fatalf("CreateOrUpdateStream: %v", err)
		}
	}
	p := NewSpeedPublisher(SpeedPublisherOptions{Provenance: speedProvenance})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if err := p.UseSink(t.Context(), bus.NewJetStreamSink(h.srv.URL())); err != nil {
		t.Fatalf("UseSink: %v", err)
	}
	return h, p
}

func speedMsgs(t *testing.T, h *pubHarness) []*jetstream.RawStreamMsg {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	stream, err := h.js.Stream(ctx, speedStreamName)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	var out []*jetstream.RawStreamMsg
	for seq := uint64(1); seq <= info.State.Msgs; seq++ {
		m, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("GetMsg(%d): %v", seq, err)
		}
		out = append(out, m)
	}
	return out
}

func speedBatchOf(t *testing.T, m *jetstream.RawStreamMsg) *sensorv1.SpeedEventBatch {
	t.Helper()
	var b sensorv1.SpeedEventBatch
	if err := proto.Unmarshal(m.Data, &b); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	return &b
}

func speedAt(sec int, id string, mph uint32) bus.SpeedReading {
	return bus.SpeedReading{Time: time.Date(2026, 3, 2, 15, 0, sec, 0, time.UTC), DetectorID: id, MPH: mph, KPH: mph * 16 / 10}
}

func TestSpeedPublishWithoutASinkIsErrNoSink(t *testing.T) {
	p := NewSpeedPublisher(SpeedPublisherOptions{Provenance: speedProvenance})
	if err := p.Publish(t.Context(), "0042", []bus.SpeedReading{speedAt(1, "z", 30)}); !errors.Is(err, ErrNoSink) {
		t.Fatalf("err = %v, want ErrNoSink", err)
	}
	if err := p.UseSink(t.Context(), nil); !errors.Is(err, bus.ErrBadSink) {
		t.Fatalf("UseSink(nil) = %v, want ErrBadSink", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestSpeedPublishPutsReadingsOnTheSignalsSubjectWithTheHeaders(t *testing.T) {
	h, p := speedStart(t, true)
	in := []bus.SpeedReading{speedAt(2, "b", 41), speedAt(1, "a", 33), speedAt(3, "", 0)}
	if err := p.Publish(t.Context(), "a/b 1", in); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	subj, err := bus.SpeedSubject("a/b 1")
	if err != nil {
		t.Fatalf("SpeedSubject: %v", err)
	}
	msgs := speedMsgs(t, h)
	if len(msgs) != 1 || msgs[0].Subject != subj {
		t.Fatalf("messages = %d on %v, want one on %s", len(msgs), msgs, subj)
	}
	m := msgs[0]
	if got := m.Header.Get(bus.HeaderMethod); got != "udp_listen" {
		t.Errorf("method header = %q", got)
	}
	if got := m.Header.Get(bus.HeaderDecoder); got != "wavetronix" {
		t.Errorf("decoder header = %q", got)
	}
	if got := m.Header.Get(bus.HeaderOpenPhaseVersion); got != bus.OpenPhaseVersion {
		t.Errorf("version header = %q", got)
	}
	if m.Header.Get(bus.HeaderFailure) != "" {
		t.Error("a speed message carries a failure header")
	}
	b := speedBatchOf(t, m)
	if b.GetIntersectionId() != "a/b 1" || len(b.GetEvents()) != 3 {
		t.Fatalf("batch = %v", b)
	}
	if e := b.GetEvents()[2]; e.GetDetectorId() != "" || e.GetMph() != 0 {
		t.Errorf("the empty reading was not carried as observed: %v", e)
	}
}

func TestSpeedPublishSplitsUnderTheServersMaxPayload(t *testing.T) {
	h, p := speedStart(t, true)
	const n = 150000
	in := make([]bus.SpeedReading, n)
	for i := range in {
		in[i] = bus.SpeedReading{Time: time.Date(2026, 3, 2, 15, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Millisecond), DetectorID: "lane-1", MPH: 30, KPH: 48}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*testWait)
	defer cancel()
	if err := p.Publish(ctx, "0042", in); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msgs := speedMsgs(t, h)
	if len(msgs) < 2 {
		t.Fatalf("messages = %d, want a split", len(msgs))
	}
	total := 0
	for _, m := range msgs {
		if len(m.Data) > int(h.nc.MaxPayload())-headerRoom {
			t.Errorf("a message is %d bytes, over the payload less its header room", len(m.Data))
		}
		total += len(speedBatchOf(t, m).GetEvents())
	}
	if total != n {
		t.Fatalf("readings published = %d, want %d", total, n)
	}
}

func TestSpeedPublishOfNothingPublishesNothingAndABadSignalFails(t *testing.T) {
	h, p := speedStart(t, true)
	if err := p.Publish(t.Context(), "0042", nil); err != nil {
		t.Fatalf("Publish(nil): %v", err)
	}
	if err := p.Publish(t.Context(), "", []bus.SpeedReading{speedAt(1, "z", 30)}); err == nil {
		t.Fatal("an empty signal id was published")
	}
	if n := len(speedMsgs(t, h)); n != 0 {
		t.Fatalf("messages = %d", n)
	}
}

func TestSpeedPublishFailsWhenNoStreamAcksIt(t *testing.T) {
	_, p := speedStart(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := p.Publish(ctx, "0042", []bus.SpeedReading{speedAt(1, "z", 30)}); err == nil {
		t.Fatal("a publish nobody acked succeeded")
	}
}

func TestSpeedPublishAddsTheHeadersOfTheHook(t *testing.T) {
	h := pubStart(t)
	ctx0, cancel0 := context.WithTimeout(context.Background(), testWait)
	defer cancel0()
	if _, err := h.js.CreateOrUpdateStream(ctx0, jetstream.StreamConfig{Name: speedStreamName, Subjects: []string{bus.SpeedWildcard}}); err != nil {
		t.Fatalf("CreateOrUpdateStream: %v", err)
	}
	p := NewSpeedPublisher(SpeedPublisherOptions{Provenance: speedProvenance, Headers: func(context.Context) map[string]string {
		return map[string]string{"traceparent": "tp"}
	}})
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if err := p.UseSink(t.Context(), bus.NewJetStreamSink(h.srv.URL())); err != nil {
		t.Fatalf("UseSink: %v", err)
	}
	if err := p.Publish(t.Context(), "0042", []bus.SpeedReading{speedAt(1, "a", 30)}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msgs := speedMsgs(t, h)
	if len(msgs) != 1 || msgs[0].Header.Get("traceparent") != "tp" {
		t.Fatalf("messages = %v", msgs)
	}
}
