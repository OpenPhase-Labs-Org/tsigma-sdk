package bus

import (
	"errors"
	"reflect"
	"testing"

	"github.com/nats-io/nats.go"
)

func devHeaders(d Device) nats.Header {
	h := nats.Header{}
	d.setHeaders(h)
	return h
}

func TestDeviceHeadersNormalised(t *testing.T) {
	h := devHeaders(Device{IP: " 10.1.2.3 ", MAC: "00-0a-95-9D-68-16", PhasesInUse: []int{6, 2, 4, 2, 8}})
	want := map[string]string{
		HeaderDeviceIP:    "10.1.2.3",
		HeaderDeviceMAC:   "00:0A:95:9D:68:16",
		HeaderPhasesInUse: "2,4,6,8",
	}
	for k, v := range want {
		if got := h.Get(k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
	got, err := DeviceOf(h)
	if err != nil {
		t.Fatalf("DeviceOf: %v", err)
	}
	if !reflect.DeepEqual(got, Device{IP: "10.1.2.3", MAC: "00:0A:95:9D:68:16", PhasesInUse: []int{2, 4, 6, 8}}) {
		t.Errorf("DeviceOf = %+v", got)
	}
}

func TestDeviceHeadersOmitUnknownOrInvalid(t *testing.T) {
	for name, d := range map[string]Device{
		"empty":          {},
		"bad ip":         {IP: "10.1.2"},
		"bad mac":        {MAC: "not-a-mac\r\nX-Injected: 1"},
		"no phases":      {PhasesInUse: []int{}},
		"phase too low":  {PhasesInUse: []int{0}},
		"phase too high": {PhasesInUse: []int{256}},
	} {
		h := devHeaders(d)
		for _, k := range []string{HeaderDeviceIP, HeaderDeviceMAC, HeaderPhasesInUse} {
			if _, ok := h[k]; ok {
				t.Errorf("%s: header %s set to %q, want absent", name, k, h.Get(k))
			}
		}
	}
	h := devHeaders(Device{IP: "fe80::1", PhasesInUse: []int{255, 1}})
	if h.Get(HeaderDeviceIP) != "fe80::1" || h.Get(HeaderPhasesInUse) != "1,255" {
		t.Errorf("valid IPv6 and edge phases = %v", h)
	}
}

func TestDeviceOfAbsentAndBad(t *testing.T) {
	got, err := DeviceOf(nats.Header{})
	if err != nil || !reflect.DeepEqual(got, Device{}) {
		t.Fatalf("no headers = %+v, %v; want zero Device", got, err)
	}
	if got, err := DeviceOf(nil); err != nil || !reflect.DeepEqual(got, Device{}) {
		t.Fatalf("nil headers = %+v, %v", got, err)
	}
	for _, bad := range []nats.Header{
		{HeaderPhasesInUse: {"1,x"}},
		{HeaderPhasesInUse: {"0"}},
		{HeaderPhasesInUse: {"1,,2"}},
		{HeaderDeviceMAC: {"zz"}},
		{HeaderDeviceMAC: {"00:00:00:00:fe:80:00:00"}}, // EUI-64, not a 48-bit MAC
		{HeaderDeviceIP: {"300.1.1.1"}},
	} {
		if _, err := DeviceOf(bad); !errors.Is(err, ErrBadDevice) {
			t.Errorf("DeviceOf(%v) = %v, want ErrBadDevice", bad, err)
		}
	}
}

func TestPublishCarriesDeviceHeaders(t *testing.T) {
	p := Provenance{Method: "m", Decoder: "d", Device: Device{MAC: "00:0a:95:9d:68:16"}}
	h := provenanceHeaders(p, "")
	if h.Get(HeaderDeviceMAC) != "00:0A:95:9D:68:16" || h.Get(HeaderMethod) != "m" {
		t.Errorf("headers = %v", h)
	}
	if _, ok := provenanceHeaders(Provenance{Method: "m"}, "")[HeaderDeviceMAC]; ok {
		t.Errorf("a provenance without a device sets %s", HeaderDeviceMAC)
	}
}
