package bus

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"
)

// ErrBadDevice reports a device header that cannot be read.
var ErrBadDevice = errors.New("bus: bad device header")

// Device header names: what a device's own data says about it. They are set
// only when known and valid.
const (
	// HeaderDeviceIP is the device's IP address as the device reports it.
	HeaderDeviceIP = "Tsigma-Device-Ip"
	// HeaderDeviceMAC is the device's MAC address, upper-case and
	// colon-separated.
	HeaderDeviceMAC = "Tsigma-Device-Mac"
	// HeaderPhasesInUse lists the phases the device reports in use, ascending
	// and comma-separated, e.g. "2,4,6,8".
	HeaderPhasesInUse = "Tsigma-Phases-In-Use"
)

// MaxPhase is the highest phase number a device header may carry.
const MaxPhase = 255

// Device is what a device's own data says about it, for the core's integrity
// checks: its IP and MAC address and the phases it has in use. An empty field
// is unknown. It never carries a software or firmware version.
type Device struct {
	IP          string
	MAC         string
	PhasesInUse []int
}

// setHeaders sets the headers of each known, valid field of d. A field that
// does not parse is left out, so a malformed value never reaches the wire.
func (d Device) setHeaders(h nats.Header) {
	if ip, err := parseIP(d.IP); err == nil && ip != "" {
		h.Set(HeaderDeviceIP, ip)
	}
	if mac, err := parseMAC(d.MAC); err == nil && mac != "" {
		h.Set(HeaderDeviceMAC, mac)
	}
	if phases, err := normalPhases(d.PhasesInUse); err == nil && len(phases) > 0 {
		parts := make([]string, len(phases))
		for i, p := range phases {
			parts[i] = strconv.Itoa(p)
		}
		h.Set(HeaderPhasesInUse, strings.Join(parts, ","))
	}
}

// DeviceOf reads the device headers of h. An absent header leaves its field
// empty; one that does not parse returns an error wrapping ErrBadDevice.
func DeviceOf(h nats.Header) (Device, error) {
	var d Device
	var err error
	if d.IP, err = parseIP(h.Get(HeaderDeviceIP)); err != nil {
		return Device{}, err
	}
	if d.MAC, err = parseMAC(h.Get(HeaderDeviceMAC)); err != nil {
		return Device{}, err
	}
	if v := h.Get(HeaderPhasesInUse); v != "" {
		var phases []int
		for _, part := range strings.Split(v, ",") {
			n, perr := strconv.Atoi(part)
			if perr != nil {
				return Device{}, fmt.Errorf("%w: %s %q", ErrBadDevice, HeaderPhasesInUse, v)
			}
			phases = append(phases, n)
		}
		if d.PhasesInUse, err = normalPhases(phases); err != nil {
			return Device{}, err
		}
	}
	return d, nil
}

// parseIP returns v as a canonical IP address; "" stays "".
func parseIP(v string) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return "", nil
	}
	ip := net.ParseIP(v)
	if ip == nil {
		return "", fmt.Errorf("%w: %s %q", ErrBadDevice, HeaderDeviceIP, v)
	}
	return ip.String(), nil
}

// parseMAC returns v as an upper-case colon-separated 48-bit MAC address;
// "" stays "".
func parseMAC(v string) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return "", nil
	}
	mac, err := net.ParseMAC(v)
	if err != nil || len(mac) != 6 {
		return "", fmt.Errorf("%w: %s %q", ErrBadDevice, HeaderDeviceMAC, v)
	}
	return strings.ToUpper(mac.String()), nil
}

// normalPhases returns phases sorted without repeats, refusing any outside
// 1..MaxPhase.
func normalPhases(phases []int) ([]int, error) {
	for _, p := range phases {
		if p < 1 || p > MaxPhase {
			return nil, fmt.Errorf("%w: phase %d outside 1..%d", ErrBadDevice, p, MaxPhase)
		}
	}
	out := slices.Clone(phases)
	slices.Sort(out)
	return slices.Compact(out), nil
}
