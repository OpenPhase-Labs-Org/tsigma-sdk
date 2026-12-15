package metric

import (
	"fmt"
	"time"
)

// Request is one report call: its params and the zones of the signals it names.
type Request struct {
	// Params is the validated params as decoded JSON (string, float64, bool,
	// []any, map[string]any, nil).
	Params map[string]any
	// TimeZones is the IANA zone of each signal named by a TypeSignalID param.
	TimeZones map[string]string
	// ConfigRevisions is the configuration revision of each signal named by a
	// TypeSignalID param that has one; pass it to Configs.Get.
	ConfigRevisions map[string]string
	// ExportFormat is the requested export format; empty for an interactive run.
	ExportFormat string
}

// String returns the required string param name.
func (r Request) String(name string) (string, error) {
	v, ok := r.Params[name]
	if !ok || v == nil {
		return "", InvalidArgument("param %q is required", name)
	}
	s, ok := v.(string)
	if !ok {
		return "", InvalidArgument("param %q must be a string", name)
	}
	return s, nil
}

// OptString returns the string param name, or def when it is absent.
func (r Request) OptString(name, def string) (string, error) {
	if v, ok := r.Params[name]; !ok || v == nil {
		return def, nil
	}
	return r.String(name)
}

// Time returns the required RFC 3339 time param name.
func (r Request) Time(name string) (time.Time, error) {
	s, err := r.String(name)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, InvalidArgument("param %q is not an RFC 3339 time", name)
	}
	return t.UTC(), nil
}

// Ints returns the integer list param name; an absent or null param is nil.
// Each element must be a whole number.
func (r Request) Ints(name string) ([]int64, error) {
	v, ok := r.Params[name]
	if !ok || v == nil {
		return nil, nil
	}
	list, ok := v.([]any)
	if !ok {
		return nil, InvalidArgument("param %q must be a list", name)
	}
	out := make([]int64, 0, len(list))
	for _, e := range list {
		f, ok := e.(float64)
		if !ok || f != float64(int64(f)) {
			return nil, InvalidArgument("param %q must hold whole numbers", name)
		}
		out = append(out, int64(f))
	}
	return out, nil
}

// Zone returns the location of signal. A signal the host sent no zone for, or a
// zone this process cannot load, is an error.
func (r Request) Zone(signal string) (*time.Location, error) {
	name, ok := r.TimeZones[signal]
	if !ok || name == "" {
		return nil, InvalidArgument("no time zone for signal %q", signal)
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("metric: load zone %q for signal %q: %w", name, signal, err)
	}
	return loc, nil
}
