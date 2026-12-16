# Speed readings in a metric plugin

A plugin that declares `Scopes: []metric.DeviceScope{metric.ScopeSensor}` receives committed
sensor speed readings instead of controller events. A batch holds one scope.

- `Batch.Scope` is `ScopeSensor` for such a batch and `ScopeController` otherwise.
- `Batch.Speed` holds the decoded `SpeedReading`s (signal id, time, the sensor's detector
  id, mph, kph, optional time flag). `Batch.Events` is empty.
- A speed reading's `DetectorID` equals the `Identifier` of the configured detector it
  belongs to, in the signal-config version in force at the reading's time. Join through
  `Configs.Get` and `SignalConfig.At`; the detector's id and channel are not the join.
- An idempotent write keys on every field but `TimeFlag`.
- A speed batch that fails to decode ends the stream unacknowledged, like an event batch.
- Subjects: `bus.SpeedSubject(id)` and `bus.SpeedWildcard` name the ingest side.
- Tests: `metrictest.Host.SendSpeedBatch`; `metric.EncodeSpeed` / `DecodeSpeed` are the codec.
