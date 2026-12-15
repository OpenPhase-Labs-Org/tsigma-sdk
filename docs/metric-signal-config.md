# Signal configuration in a metric plugin

Some numbers depend on how a signal is configured: which phase an approach is,
where its detectors sit. A plugin asks the host for it with `metric.Configs`.

```go
cfgs := metric.NewConfigs()
plugin := metric.Plugin{ID: "my-plugin", Configs: cfgs, Feed: feed, Reports: reports}
```

The client binds `cfgs` to its connection when it dials, so the call uses the
plugin's token. Before that, `Get` returns `metric.ErrNotConnected`.

Every batch (`Batch.ConfigRevisions`) and every report call
(`Request.ConfigRevisions`) carries the revision of the configuration of each
signal it names. Pass that map to `Get`:

```go
got, err := cfgs.Get(ctx, batch.ConfigRevisions) // map[signalID]*metric.SignalConfig
v := got["0042"].At(event.Time)                  // the version in force then; nil before the first
```

- `Get` fetches only the signals whose cached revision differs, at most
  `metric.MaxConfigIDs` (500) per call to the host, and keeps the answers.
- A signal the host has no versions for is not in `ConfigRevisions` and not in
  the result.
- A version is in force from its `EffectiveFrom` until the next one. A version
  added back in time or deleted changes the revision, so a plugin that derived
  data from older versions recomputes the bins it held events for.
- A host failure is returned as the error (the gRPC status is wrapped).

`metrictest.Host` fakes the call: `SetConfigs`, `FailConfigs`, `ConfigCalls`
and `StartCallRevisions`; put revisions into a batch with `SendRawBatch`.
