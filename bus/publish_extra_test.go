package bus

import (
	"testing"

	"github.com/nats-io/nats.go"
)

func TestAddExtraNeverReplacesOrAddsEmpty(t *testing.T) {
	h := nats.Header{}
	h.Set(HeaderMethod, "http_pull")
	addExtra(h, map[string]string{
		"traceparent":      "00-a-b-01",
		"tracestate":       "",
		HeaderMethod:       "other",
		"Openphase-Method": "again",
	})
	if got := h.Get("traceparent"); got != "00-a-b-01" {
		t.Errorf("traceparent = %q", got)
	}
	if _, ok := h["Tracestate"]; ok {
		t.Error("an empty value was added")
	}
	if got := h.Get(HeaderMethod); got != "http_pull" {
		t.Errorf("%s = %q, want the original", HeaderMethod, got)
	}
}

func TestAddExtraWithNothingChangesNothing(t *testing.T) {
	h := nats.Header{}
	addExtra(h, nil)
	if len(h) != 0 {
		t.Errorf("headers = %v", h)
	}
}

func TestProvenanceHeadersCarryTheFailureReasonOnlyWhenGiven(t *testing.T) {
	p := Provenance{Method: MethodHTTPPull, Decoder: "d"}
	if got := provenanceHeaders(p, "").Get(HeaderFailure); got != "" {
		t.Errorf("failure header = %q, want none", got)
	}
	if got := provenanceHeaders(p, "bad").Get(HeaderFailure); got != "bad" {
		t.Errorf("failure header = %q", got)
	}
}
