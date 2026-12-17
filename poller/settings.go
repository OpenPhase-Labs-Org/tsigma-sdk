package poller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
)

// ErrBadSettings is returned by Run when Options.SettingsSchema and
// Options.OnSettings are not given together, or the schema is not a JSON
// object.
var ErrBadSettings = errors.New("client: Options.SettingsSchema needs Options.OnSettings and must be a JSON object")

// errNoSettings is the answer to Settings sent to a method that declared
// none.
var errNoSettings = errors.New("client: the method declared no settings")

// checkSettings reports why the settings options are unusable, or nil.
func (c *Client) checkSettings() error {
	switch {
	case c.settingsSchema == "" && c.onSettings == nil:
		return nil
	case c.settingsSchema == "":
		return fmt.Errorf("%w: OnSettings without a SettingsSchema", ErrBadSettings)
	case c.onSettings == nil:
		return fmt.Errorf("%w: SettingsSchema without OnSettings", ErrBadSettings)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(c.settingsSchema), &obj); err != nil {
		return fmt.Errorf("%w: %v", ErrBadSettings, err)
	}
	return nil
}

// applySettings gives the core's Settings to OnSettings between
// collections and returns the answer for the core. A handler error is the
// operator's answer, not a stream failure.
func (c *Client) applySettings(ctx context.Context, m *methodv1.Settings) *methodv1.SettingsResult {
	res := &methodv1.SettingsResult{Revision: m.GetRevision(), Ok: true}
	if c.onSettings == nil {
		res.Ok, res.Error = false, errNoSettings.Error()
		return res
	}
	c.applying.Lock()
	err := c.onSettings(ctx, Settings{Values: m.GetValues().AsMap(), Revision: m.GetRevision()})
	c.applying.Unlock()
	if err != nil {
		res.Ok, res.Error = false, err.Error()
	}
	return res
}

// settingsRequest wraps r for the stream.
func settingsRequest(r *methodv1.SettingsResult) *methodv1.ConnectRequest {
	return &methodv1.ConnectRequest{Payload: &methodv1.ConnectRequest_SettingsResult{SettingsResult: r}}
}
