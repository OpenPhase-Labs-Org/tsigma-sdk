package metric

import (
	"encoding/json"
	"errors"
	"fmt"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
)

// errNoSettings is the answer to Settings sent to a plugin that declared none.
var errNoSettings = errors.New("metric: the plugin declared no settings")

// checkSettings reports why the plugin's settings declaration is unusable, or
// nil. A schema needs a handler, a handler needs a schema (the host never
// sends settings otherwise) and the schema must be a JSON object.
func (p Plugin) checkSettings() error {
	switch {
	case p.SettingsSchema == "" && p.OnSettings == nil:
		return nil
	case p.SettingsSchema == "":
		return fmt.Errorf("%w: OnSettings without a SettingsSchema", ErrBadPlugin)
	case p.OnSettings == nil:
		return fmt.Errorf("%w: SettingsSchema without OnSettings", ErrBadPlugin)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(p.SettingsSchema), &obj); err != nil {
		return fmt.Errorf("%w: SettingsSchema is not a JSON object: %v", ErrBadPlugin, err)
	}
	return nil
}

// handleSettings gives the host's Settings to the plugin and answers the host.
// A handler error is the operator's answer, not a stream failure; only a
// failure to send the answer is returned.
func (s *session) handleSettings(m *metricv1.Settings) error {
	res := &metricv1.SettingsResult{Revision: m.GetRevision(), Ok: true}
	handler := s.c.plugin.OnSettings
	if handler == nil {
		res.Ok, res.Error = false, errNoSettings.Error()
	} else if err := handler(s.ctx, Settings{Values: m.GetValues().AsMap(), Revision: m.GetRevision()}); err != nil {
		res.Ok, res.Error = false, err.Error()
	}
	return s.send(&metricv1.ConnectRequest{Payload: &metricv1.ConnectRequest_SettingsResult{SettingsResult: res}})
}
