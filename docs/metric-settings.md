# Metric plugin settings

A metric plugin can declare operator-managed settings (Contract ADR-0028, TSIGMA ADR-0046). The
operator edits them in the admin UI; the host sends them to the plugin, which validates and applies
them. The host stores the values and never interprets them.

```go
metric.Plugin{
    ID: "approach-speed",
    SettingsSchema: `{"type":"object","properties":{
        "retention_days":{"type":"integer","minimum":1,"default":30}}}`,
    OnSettings: func(ctx context.Context, s metric.Settings) error {
        days, ok := s.Values["retention_days"].(float64) // JSON numbers are float64
        if !ok || days < 1 {
            return errors.New("retention_days must be a number of at least 1")
        }
        apply(int(days))
        return nil
    },
}
```

## What the host does

- The schema travels in `Hello`. The host seeds revision 1 from the `default` of each property
  and renders the admin form from the schema.
- After `Start`, and before any batch, the host sends the stored values and their revision. It
  does this on **every** connection, so a restarted plugin catches up, and again after each change
  an operator makes. A resend repeats the same revision.
- A plugin with no `SettingsSchema` is never sent settings.

## What the plugin does

- `OnSettings` receives the values (as decoded JSON, numbers are `float64`) and the revision. It
  validates them **and applies them only when they are good**; it returns an error otherwise.
- The client answers the host with a `SettingsResult` for that revision: ok, or not ok with the
  error text, which the operator sees. On an error the plugin keeps the values it had. The error
  must not repeat a secret value.
- `OnSettings` runs on the stream's receive loop, so it finishes before the next message is
  handled and a batch never overtakes the settings sent before it. Keep it quick.
- `Run` refuses (`ErrBadPlugin`) a `SettingsSchema` without `OnSettings`, an `OnSettings` without a
  `SettingsSchema`, and a schema that is not a JSON object.

## Testing

`metrictest.Host` has `SendSettings(t, values, revision)`, `WaitSettingsResult(t, n)` and
`SettingsResults()`.
