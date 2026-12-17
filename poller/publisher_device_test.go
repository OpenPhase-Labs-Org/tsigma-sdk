package poller

import (
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
)

// pubDeviceSource is a pubSource that also reports a device from DecodeDevice.
type pubDeviceSource struct {
	*pubSource
	device bus.Device
}

func (s pubDeviceSource) DecodeDevice(body []byte, ep *methodv1.Endpoint, now time.Time) ([]bus.Event, []Failure, bus.Device, error) {
	evs, fails, err := s.Decode(body, ep, now)
	return evs, fails, s.device, err
}

func TestPublisherCollectDeviceHeadersOnEventsOnly(t *testing.T) {
	const id = "dev-device"
	src := newPubSource()
	src.script(id, pubResult{events: pubEvents(3), failures: []Failure{{Raw: "bad", Reason: "unknown code"}}})
	h, p := pubSetup(t, pubDeviceSource{pubSource: src, device: bus.Device{MAC: "00:0a:95:9d:68:16", PhasesInUse: []int{4, 2}}})
	evSubj, failSubj := collectSubjects(t, id)

	if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	msgs := pubMsgs(t, h)
	evs := pubSubjectMsgs(msgs, evSubj)
	if len(evs) != 1 {
		t.Fatalf("stored %d event messages, want 1", len(evs))
	}
	if got := evs[0].Header.Get(bus.HeaderDeviceMAC); got != "00:0A:95:9D:68:16" {
		t.Errorf("event %s = %q", bus.HeaderDeviceMAC, got)
	}
	if got := evs[0].Header.Get(bus.HeaderPhasesInUse); got != "2,4" {
		t.Errorf("event %s = %q", bus.HeaderPhasesInUse, got)
	}
	collectCheckProvenance(t, evs[0])
	fails := pubSubjectMsgs(msgs, failSubj)
	if len(fails) != 1 {
		t.Fatalf("stored %d failure messages, want 1", len(fails))
	}
	if _, ok := fails[0].Header[bus.HeaderDeviceMAC]; ok {
		t.Errorf("failure message carries %s", bus.HeaderDeviceMAC)
	}
	if src.decodeCount(id) != 1 {
		t.Errorf("decoded %d times, want once", src.decodeCount(id))
	}
}

func TestPublisherCollectPlainSourceHasNoDeviceHeaders(t *testing.T) {
	const id = "dev-plain"
	src := newPubSource()
	src.script(id, pubResult{events: pubEvents(2)})
	h, p := pubSetup(t, src)
	if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	for _, m := range pubMsgs(t, h) {
		for _, k := range []string{bus.HeaderDeviceIP, bus.HeaderDeviceMAC, bus.HeaderPhasesInUse} {
			if _, ok := m.Header[k]; ok {
				t.Errorf("%s carries %s", m.Subject, k)
			}
		}
	}
}
