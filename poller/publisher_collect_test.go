// ASSUMPTIONS:
//   - testMark(lastFilename) returns a non-nil *methodv1.HighWaterMark that an endpoint carries as
//     its incoming high_water_mark (field HighWaterMark, read back by GetHighWaterMark).
//   - The connection's max payload (h.nc.MaxPayload()) is the embedded server's, so every event
//     batch payload is at most that minus the 4096 bytes kept for headers.
//   - collectManyEvents pubEvents marshal to well over 1 MiB, so they need more than one batch.
//   - On a bustest.Start server with no stream, a JetStream publish is not acked and fails.
package poller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus/bustest"
)

// collectManyEvents is enough events to need more than one batch under a 1 MiB payload.
const collectManyEvents = 200000

// collectManyWait is the Collect deadline for collectManyEvents events.
const collectManyWait = time.Minute

// collectBareSetup returns a publisher whose sink is a server with no stream, so no publish is acked.
func collectBareSetup(t *testing.T, src Source) *Publisher {
	t.Helper()
	srv := bustest.Start(t)
	p := pubNewPublisher(t, src, nil)
	pubUseSink(t, p, srv.URL())
	return p
}

// collectSubjects returns the event and failure subjects for id.
func collectSubjects(t *testing.T, id string) (string, string) {
	t.Helper()
	ev, err := bus.EventSubject(id)
	if err != nil {
		t.Fatalf("EventSubject(%q): %v", id, err)
	}
	fail, err := bus.FailSubject(id)
	if err != nil {
		t.Fatalf("FailSubject(%q): %v", id, err)
	}
	return ev, fail
}

// collectCheckProvenance fails the test unless m carries the publisher's provenance headers.
func collectCheckProvenance(t *testing.T, m *jetstream.RawStreamMsg) {
	t.Helper()
	if got := m.Header.Get(bus.HeaderMethod); got != pubProvenance.Method {
		t.Errorf("%s header %s = %q, want %q", m.Subject, bus.HeaderMethod, got, pubProvenance.Method)
	}
	if got := m.Header.Get(bus.HeaderDecoder); got != pubProvenance.Decoder {
		t.Errorf("%s header %s = %q, want %q", m.Subject, bus.HeaderDecoder, got, pubProvenance.Decoder)
	}
	if got := m.Header.Get(bus.HeaderOpenPhaseVersion); got != bus.OpenPhaseVersion {
		t.Errorf("%s header %s = %q, want %q", m.Subject, bus.HeaderOpenPhaseVersion, got, bus.OpenPhaseVersion)
	}
}

func TestPublisherCollectFetchErrorNoPublish(t *testing.T) {
	const id = "dev-fetch"
	src := newPubSource()
	fetchErr := errors.New("fetch failed: status 503")
	src.script(id, pubResult{fetchErr: fetchErr})
	h, p := pubSetup(t, src)

	mark, err := pubCollect(p, testAssignment(id, time.Minute))
	if !errors.Is(err, fetchErr) {
		t.Fatalf("Collect error = %v, want %v", err, fetchErr)
	}
	if mark != nil {
		t.Errorf("Collect mark = %v, want nil", mark)
	}
	if got := src.fetchCount(id); got != 1 {
		t.Errorf("fetchCount = %d, want 1", got)
	}
	if got := src.decodeCount(id); got != 0 {
		t.Errorf("decodeCount = %d, want 0", got)
	}
	if msgs := pubMsgs(t, h); len(msgs) != 0 {
		t.Errorf("stored %d messages, want 0", len(msgs))
	}
}

func TestPublisherCollectDecodeErrorToFail(t *testing.T) {
	const id = "dev-decode"
	src := newPubSource()
	decodeErr := errors.New("malformed body")
	src.script(id, pubResult{decodeErr: decodeErr})
	h, p := pubSetup(t, src)
	evSubj, failSubj := collectSubjects(t, id)

	mark, err := pubCollect(p, testAssignment(id, time.Minute))
	if !errors.Is(err, decodeErr) {
		t.Fatalf("Collect error = %v, want %v", err, decodeErr)
	}
	if mark != nil {
		t.Errorf("Collect mark = %v, want nil", mark)
	}
	msgs := pubMsgs(t, h)
	fails := pubSubjectMsgs(msgs, failSubj)
	if len(fails) != 1 {
		t.Fatalf("stored %d messages on %s, want 1", len(fails), failSubj)
	}
	if got, want := string(fails[0].Data), "body-"+id; got != want {
		t.Errorf("fail body = %q, want %q", got, want)
	}
	if got := fails[0].Header.Get(bus.HeaderFailure); got != decodeErr.Error() {
		t.Errorf("fail header %s = %q, want %q", bus.HeaderFailure, got, decodeErr.Error())
	}
	if got := pubSubjectMsgs(msgs, evSubj); len(got) != 0 {
		t.Errorf("stored %d messages on %s, want 0", len(got), evSubj)
	}
}

func TestPublisherCollectDecodeErrorJoinsPublishError(t *testing.T) {
	const id = "dev-decode-unacked"
	src := newPubSource()
	decodeErr := errors.New("malformed body")
	src.script(id, pubResult{decodeErr: decodeErr})
	p := collectBareSetup(t, src)

	mark, err := pubCollect(p, testAssignment(id, time.Minute))
	if !errors.Is(err, decodeErr) {
		t.Fatalf("Collect error = %v, want it to wrap %v", err, decodeErr)
	}
	if mark != nil {
		t.Errorf("Collect mark = %v, want nil", mark)
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("Collect error %v (%T) is not a joined error", err, err)
	}
	if got := len(joined.Unwrap()); got < 2 {
		t.Errorf("joined error has %d errors, want the decode and publish errors", got)
	}
	if err.Error() == decodeErr.Error() || !strings.Contains(err.Error(), decodeErr.Error()) {
		t.Errorf("Collect error %q should hold %q plus the publish error", err.Error(), decodeErr.Error())
	}
}

func TestPublisherCollectBadEventsToFail(t *testing.T) {
	const id = "dev-bad-events"
	src := newPubSource()
	failures := []Failure{
		{Raw: "bad-event-1", Reason: "unknown event code"},
		{Raw: "bad-event-2", Reason: "bad timestamp"},
	}
	src.script(id, pubResult{events: pubEvents(3), failures: failures})
	h, p := pubSetup(t, src)
	evSubj, failSubj := collectSubjects(t, id)

	mark, err := pubCollect(p, testAssignment(id, time.Minute))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if mark == nil {
		t.Fatal("Collect mark = nil, want a mark")
	}
	msgs := pubMsgs(t, h)
	if len(msgs) != len(failures)+1 {
		t.Fatalf("stored %d messages, want %d", len(msgs), len(failures)+1)
	}
	for i, f := range failures {
		m := msgs[i]
		if m.Subject != failSubj {
			t.Errorf("message %d subject = %q, want %q", i, m.Subject, failSubj)
		}
		if got := string(m.Data); got != f.Raw {
			t.Errorf("message %d body = %q, want %q", i, got, f.Raw)
		}
		if got := m.Header.Get(bus.HeaderFailure); got != f.Reason {
			t.Errorf("message %d header %s = %q, want %q", i, bus.HeaderFailure, got, f.Reason)
		}
	}
	last := msgs[len(msgs)-1]
	if last.Subject != evSubj {
		t.Errorf("last message subject = %q, want %q", last.Subject, evSubj)
	}
	if got := last.Header.Get(bus.HeaderFailure); got != "" {
		t.Errorf("event batch header %s = %q, want empty", bus.HeaderFailure, got)
	}
}

func TestPublisherCollectNoEventsKeepsMark(t *testing.T) {
	tests := []struct {
		name   string
		result *pubResult
	}{
		{name: "unscripted"},
		{name: "empty events", result: &pubResult{events: []bus.Event{}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			const id = "dev-no-events"
			src := newPubSource()
			if tc.result != nil {
				src.script(id, *tc.result)
			}
			h, p := pubSetup(t, src)
			evSubj, _ := collectSubjects(t, id)
			ep := testAssignment(id, time.Minute)
			want := testMark("incoming-file")
			ep.HighWaterMark = want

			mark, err := pubCollect(p, ep)
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if !proto.Equal(mark, want) {
				t.Errorf("Collect mark = %v, want the incoming %v", mark, want)
			}
			if got := pubSubjectMsgs(pubMsgs(t, h), evSubj); len(got) != 0 {
				t.Errorf("stored %d messages on %s, want 0", len(got), evSubj)
			}
		})
	}
}

func TestPublisherCollectPublishesBatches(t *testing.T) {
	const id = "dev-batches"
	src := newPubSource()
	src.script(id, pubResult{events: pubEvents(collectManyEvents)})
	h, p := pubSetup(t, src)
	evSubj, _ := collectSubjects(t, id)

	// Building and publishing this many events takes several seconds under -race, longer than
	// pubCollect's testWait; the test is about batching, not speed.
	ctx, cancel := context.WithTimeout(context.Background(), collectManyWait)
	defer cancel()
	mark, err := p.Collect(ctx, testAssignment(id, time.Minute))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got := mark.GetLastEventSequence(); got != collectManyEvents {
		t.Errorf("mark last_event_sequence = %d, want %d", got, collectManyEvents)
	}
	msgs := pubMsgs(t, h)
	batches := pubSubjectMsgs(msgs, evSubj)
	if len(batches) < 2 {
		t.Fatalf("stored %d batches on %s, want more than one", len(batches), evSubj)
	}
	if len(batches) != len(msgs) {
		t.Errorf("stored %d messages, %d on %s; want every batch on %s", len(msgs), len(batches), evSubj, evSubj)
	}
	limit := int(h.nc.MaxPayload()) - headerRoom
	for i, m := range batches {
		if len(m.Data) == 0 {
			t.Errorf("batch %d is empty", i)
		}
		if len(m.Data) > limit {
			t.Errorf("batch %d is %d bytes, want at most %d", i, len(m.Data), limit)
		}
	}
}

func TestPublisherCollectReturnsMark(t *testing.T) {
	const id = "dev-mark"
	events := pubEvents(5)
	reversed := make([]bus.Event, len(events))
	for i, e := range events {
		reversed[len(events)-1-i] = e
	}
	src := newPubSource()
	src.script(id, pubResult{events: reversed})
	h, p := pubSetup(t, src)
	evSubj, _ := collectSubjects(t, id)
	ep := testAssignment(id, time.Minute)
	ep.HighWaterMark = testMark("incoming-file")

	mark, err := pubCollect(p, ep)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if mark == nil {
		t.Fatal("Collect mark = nil, want a mark")
	}
	latest := events[len(events)-1]
	if mark.GetLastEventTimestamp() == nil {
		t.Fatal("mark last_event_timestamp is unset")
	}
	if got, want := mark.GetLastEventTimestamp().AsTime(), latest.Time.UTC(); !got.Equal(want) {
		t.Errorf("mark last_event_timestamp = %v, want %v", got, want)
	}
	if got := mark.GetLastEventSequence(); got != latest.Sequence {
		t.Errorf("mark last_event_sequence = %d, want %d", got, latest.Sequence)
	}
	if got := pubSubjectMsgs(pubMsgs(t, h), evSubj); len(got) != 1 {
		t.Errorf("stored %d batches on %s, want 1 acked before the mark", len(got), evSubj)
	}
}

func TestPublisherCollectUnackedErrors(t *testing.T) {
	const id = "dev-unacked"
	src := newPubSource()
	src.script(id, pubResult{events: pubEvents(3)})
	p := collectBareSetup(t, src)

	mark, err := pubCollect(p, testAssignment(id, time.Minute))
	if err == nil {
		t.Fatal("Collect error = nil, want a publish error")
	}
	if mark != nil {
		t.Errorf("Collect mark = %v, want nil", mark)
	}
}

func TestPublisherCollectHeaders(t *testing.T) {
	const id = "dev-headers"
	src := newPubSource()
	src.script(id, pubResult{
		events:   pubEvents(3),
		failures: []Failure{{Raw: "bad-event", Reason: "unknown event code"}},
	})
	h, p := pubSetup(t, src)

	if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	msgs := pubMsgs(t, h)
	if len(msgs) != 2 {
		t.Fatalf("stored %d messages, want 2", len(msgs))
	}
	for _, m := range msgs {
		collectCheckProvenance(t, m)
	}
}

func TestPublisherCollectEncodesDeviceID(t *testing.T) {
	const id = "a.b"
	src := newPubSource()
	src.script(id, pubResult{
		events:   pubEvents(3),
		failures: []Failure{{Raw: "bad-event", Reason: "unknown event code"}},
	})
	h, p := pubSetup(t, src)

	if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	msgs := pubMsgs(t, h)
	for _, subj := range []string{"cel.a%2Eb", "cel_fail.a%2Eb"} {
		if got := pubSubjectMsgs(msgs, subj); len(got) != 1 {
			t.Errorf("stored %d messages on %s, want 1", len(got), subj)
		}
	}
	if len(msgs) != 2 {
		t.Errorf("stored %d messages, want 2", len(msgs))
	}
}
