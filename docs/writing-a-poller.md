# Writing a poller

A poller collects event logs from one kind of traffic controller and publishes them to TSIGMA.
This guide is for vendors and contributors who want TSIGMA to collect from a controller it does
not support yet.

You write two functions: one that fetches a controller's raw log, and one that decodes it into
events. The SDK does the rest:

- it connects to the TSIGMA host and receives the controllers assigned to you;
- it schedules every collection, with its interval and deadline, and limits how many run at once;
- it publishes the events to NATS JetStream and waits for every acknowledgement;
- it reports to the host where each controller's collection left off;
- it reconnects whenever the connection drops.

The wire protocol is `tsigma.method.v1` from the
[TSIGMA Contract](https://github.com/OpenPhase-Labs-Org/tsigma-contract). In the Contract, a
poller is a *method* and a controller is a *device*. You do not need to read the Contract to
write a poller, but it is the authority if this guide and it ever disagree.

## Status

The SDK is a draft, published as tagged Go module versions. Its module path is
`github.com/OpenPhase-Labs-Org/tsigma-sdk`, and it needs Go 1.26:

```sh
go get github.com/OpenPhase-Labs-Org/tsigma-sdk@latest
```

Two limits apply today:

- `Serve` dials the host without TLS.
- The publisher always records the latest event time as the mark, which suits sources that
  are collected by time. File-based sources, which resume from a file name, are not supported
  yet.

## Start from the template

`cmd/poller-template/main.go` is a complete, runnable poller whose `Fetch` and `Decode` only
return "not written yet". Copy it into your own module and replace those two functions.
Everything else in it is wiring you should not need to change:

1. It loads the settings.
2. It builds a publisher around your source.
3. It stops cleanly on SIGINT or SIGTERM.
4. It calls `poller.Serve`.

## What you write: a `Source`

```go
type Source interface {
    Fetch(ctx context.Context, ep *methodv1.Endpoint, now time.Time) ([]byte, error)
    Decode(body []byte, ep *methodv1.Endpoint, now time.Time) ([]bus.Event, []poller.Failure, error)
}
```

Both functions are given the controller's `Endpoint` and the time of this collection. They are
called once per collection, in that order, and many controllers are collected concurrently.
Keep any state on the `Endpoint` or in the mark, not in your `Source`.

### The `Endpoint`

| Field | What it is |
|---|---|
| `GetDeviceId()` | The controller's id. It is an opaque string; never parse it as a number. |
| `GetConfig()` | The controller's settings as a `structpb.Struct`: its type's defaults with its own settings on top, already resolved and decrypted. Read it into your own typed config. If a key you need is missing or has the wrong type, return an error rather than assume a default. |
| `GetSourceTimezone()` | The IANA zone of the controller's clock, for example `America/New_York`. |
| `GetHighWaterMark()` | Where the last accepted collection left off. It is unset on the first collection. |
| `GetPollInterval()`, `GetPollTimeout()` | How often you are collected and how long one collection may take. The SDK enforces both, so you only need to honour `ctx`. When the host shortens the interval, the next collection is brought forward to at most one new interval away; a longer interval starts after the collection already due. |

The keys in `GetConfig()` are whatever your controller type needs: an address, a port, a path,
credentials. TSIGMA's administrator sets them on the controller type and on individual
controllers. Document the keys your poller reads so the administrator can fill them in.

### `Fetch`

`Fetch` reads the controller's raw log and returns the bytes exactly as received. Use
`ep.GetHighWaterMark().GetLastEventTimestamp()` to ask only for what is new, if your controller
supports that. That time is never later than the poller's own clock: if a controller's clock runs
ahead, the SDK and the host both cap the mark at the current time, so nothing logged after the
clock is corrected is skipped.

- Pass `ctx` to every network call. The SDK cancels it when the collection's deadline passes.
- An error from `Fetch` fails the collection. Nothing is published, `Decode` is not called, and
  the host is told the collection failed.
- If `Fetch` first waits for something it shares with other collections, such as one of a few
  connections allowed to a host, wrap the wait in `resume := poller.PauseDeadline(ctx)` and
  `resume()`. The time spent waiting does not count against the poll timeout; the time before
  and after does.
- If that wait goes on too long, return an error wrapping `poller.ErrBusy`. The collection is
  skipped, not failed: nothing is published, the mark stays, the SDK logs it, and the host is
  not told, so it counts toward none of the controller's errors. The next collection runs on
  schedule.

### `Decode`

`Decode` turns the fetched bytes into events. It returns three things:

- **Events:** `bus.Event{Sequence, Time, Code, Param}`, one per log entry.
  - `Time` must be the real instant. Convert the controller's local time with
    `GetSourceTimezone()`.
  - `Sequence` is the controller's own log number, if it has one, or 0 if it doesn't.
- **Failures:** `poller.Failure{Raw, Reason}`, one for each entry you could not decode, with its
  raw text and why it failed. Return these instead of dropping the entries: TSIGMA never
  discards data it received.
- **Error:** return an error only when the whole body cannot be decoded. The SDK then publishes
  the entire body as one failure and fails the collection.

Returning zero events is not an error. The mark simply stays where it was.

### `DecodeDevice` (optional)

Some formats say what the device is, as the ASC/3 log header does. If yours does, implement
`poller.DeviceDecoder` as well as `Source`:

```go
func (s mySource) DecodeDevice(body []byte, ep *methodv1.Endpoint, now time.Time) ([]bus.Event, []poller.Failure, bus.Device, error)
```

The publisher then calls `DecodeDevice` instead of `Decode`. It sends the `bus.Device{IP, MAC,
PhasesInUse}` you return as the `Tsigma-Device-Ip`, `Tsigma-Device-Mac` and
`Tsigma-Phases-In-Use` headers of each event message. The core compares them with what it
knows of the signal: a new MAC address or a changed set of phases raises an alert. Leave a
field empty when the data does not say. A field that does not parse is not sent. When a body
holds several files, return the device of the newest one. Never put a software or firmware
version in a `Device`.

### `Commit` (optional)

A source that removes or rotates what it read, such as a file poller that deletes the files it
downloaded, must not do it in `Fetch`. If the publish then fails, the data is gone. Implement
`poller.Committer` and do it there instead:

```go
func (s mySource) Commit(ctx context.Context, ep *methodv1.Endpoint, body []byte)
```

The publisher calls `Commit` with the body `Fetch` returned. It does so only after JetStream has
acknowledged every event and failure of the collection, before the mark is reported. It never
calls it when `Fetch`, `Decode` or a publish fails. `Commit` returns nothing: log what you could
not do, since the collection has already succeeded. Data you leave behind is fetched again by a
later collection, so drop the events before the mark in `Decode`.

## What the SDK does with them

`poller.NewPublisher` wraps your `Source`:

```go
pub := poller.NewPublisher(poller.PublisherOptions{
    Source:     mySource{},
    Provenance: bus.Provenance{Method: bus.MethodHTTPPull, Decoder: "acme_v2"},
})
defer pub.Close()
```

`Provenance` is stamped on every message as the `Tsigma-Method` and `Tsigma-Decoder` headers.
`Method` is how you collect; `Decoder` names your log format. Neither may carry a software,
firmware or build version.

For each collection, the publisher does these steps in order:

1. Calls `Fetch`, then `Decode`.
2. Publishes each `Failure` to `cel_fail.<device id>`, with its `Reason` in the `Tsigma-Failure`
   header. If `Decode` returned an error, it publishes the whole body there instead and stops.
3. Packs the events into OpenPhase `CompactEventBatch` messages that fit within the NATS server's
   payload limit, and publishes them to `cel.<device id>`.
4. Waits until JetStream has acknowledged every message.
5. Calls `Commit` if the source is a `poller.Committer`.
6. Returns the new mark: the latest event time and the highest sequence. The SDK reports it to
   the host, which hands it back to you on the next collection.

A device id containing anything other than letters, digits, `_` or `-` is percent-encoded in the
subject, for example `a.b` becomes `a%2Eb`.

The host names the NATS servers to publish to, and can change them at any time. The publisher
connects, reconnects and switches servers on its own.

## Settings

Every poller takes the same settings. Each one can be given as a flag, an environment
variable or a key in a config file. A flag beats an environment variable, which beats the file.

| Flag | Environment | File key | Meaning |
|---|---|---|---|
| `-host` | `TSIGMA_HOST` | `host` | The TSIGMA host's gRPC address. Required. |
| `-token` | `TSIGMA_TOKEN` | `token` | This instance's token. Required. |
| `-method-id` | `TSIGMA_METHOD_ID` | `method_id` | Which poller this is. Required. |
| `-workers` | `TSIGMA_WORKERS` | `workers` | The most collections in flight at once. Default 500. |
| `-config` | `TSIGMA_CONFIG` | | The path of a config file. |
| `-nats-creds` | `TSIGMA_NATS_CREDS` | `nats_creds` | This poller's NATS user credentials file (`.creds`). Empty signs in without credentials. |
| `-nats-ca` | `TSIGMA_NATS_CA` | `nats_ca` | PEM bundle of the CAs that signed the NATS servers' certificates. Empty trusts the system CAs. |

The host names only the NATS servers to publish to, never credentials: each poller signs in to
NATS as itself, with its own `-nats-creds`. Pass `settings.NATSCredsFile` and `NATSCAFile` to
the publisher as `PublisherOptions.NATS` (`bus.NATSAuth`); a file that cannot be read stops the
sink from being used and returns an error wrapping `bus.ErrNATSAuth`. `bustest.StartSecure`
starts a test server that requires both.

The config file may be YAML (`.yaml` or `.yml`), JSON (`.json`) or TOML (`.toml`); its extension
decides which. An unknown key is an error, so a misspelt setting is caught at start-up instead of
being silently ignored.

```yaml
host: tsigma.example.org:50051
method_id: acme_v2
workers: 200
```

`settings.Settings` logs its token as `REDACTED`. Never log the token yourself.

## Collecting on request

An operator can ask for a device's data sooner than its schedule. The host then sends
`CollectNow` for that device, and the SDK calls your `Collect` once at once, from the mark
it holds. If that device is already being collected, that collection is the answer, so
your `Collect` never runs twice at a time for one device. The result is reported as usual,
and the device's schedule does not move. You write nothing for this.

## Operator settings

The four settings above start the process. A poller can also declare settings the operator
changes while it runs, such as a request timeout. TSIGMA stores them, shows them on its plugin
settings page and sends them to the poller (Contract ADR-0028).

Declare them with a JSON Schema object and a handler, in `poller.Info` for `Serve` or in
`poller.Options`:

```go
info := poller.Info{
	Description:    "acme poller",
	Version:        "1.2.0",
	SettingsSchema: `{"type":"object","properties":{"timeout_s":{"type":"integer","default":5}}}`,
	OnSettings: func(ctx context.Context, s poller.Settings) error {
		v, ok := s.Values["timeout_s"].(float64) // JSON numbers are float64
		if !ok || v < 1 || v > 60 {
			return errors.New("timeout_s must be 1 to 60")
		}
		src.SetTimeout(time.Duration(v) * time.Second)
		return nil
	},
}
```

- The host sends the stored values when the poller connects and again after each change.
  On the first connection they are the defaults your schema names.
- `OnSettings` runs between collections. No `Collect` is in flight while it runs, and none
  starts until it returns, so keep it quick.
- Return an error to refuse the values. The poller keeps the values it had, and the host shows
  your error to the operator. Never put a secret value in that error.
- A schema without `OnSettings`, `OnSettings` without a schema, or a schema that is not a JSON
  object makes `Run` return `ErrBadSettings` before it dials.

## Identity: the method id and the token

Both values come from TSIGMA's administrator, never from your code.

- **The method id** names your poller to TSIGMA, for example `acme_v2`. The administrator links
  it to the controller types it collects, and TSIGMA assigns you only controllers whose method
  id is yours. The id is a plain name: you do not need a prefix to make it unique, because the
  administrator resolves any clash.
- **The token** names one running instance and is bound to one method id. Every instance you
  run gets its own token. If the method id you start with is not the one your token is bound
  to, the host refuses the connection.

To collect from more controllers, run more instances with the same method id and their own
tokens. The host spreads that method id's controllers across them.

One poller serves exactly one kind of controller. If two firmware versions of a controller need
different decoders, that is two pollers with two method ids. TSIGMA never assigns a controller to
two pollers at once.

## Testing your poller

Test your `Source` on its own, with logs captured from a real controller and a fixed `now`.
Most of your poller's correctness lives in `Decode`.

To run a whole poller in a test, `bus/bustest` starts an embedded NATS JetStream server:

```go
srv := bustest.Start(t)        // stopped when the test ends
sink := bus.NewJetStreamSink(srv.URL())
```

Give `sink` to your publisher with `UseSink`, call `Collect` with an `Endpoint` you build, and
read back what was stored on `cel.<device id>` and `cel_fail.<device id>`. The SDK's own
`poller/serve_test.go` runs a poller end to end against a fake host.

## Using the client directly

`Serve` covers the usual case. If you need something it does not give you (a different dial,
TLS, your own clock), build the client yourself with `poller.New(poller.Options{...})`:

- Any `Collector` works; it does not have to be a `Publisher`.
- If it also implements `SinkUser`, it is given the host's sink before any collection starts.
- `Run` returns `ErrNoMethodID`, `ErrNoDial` or `ErrNoCollector` (or `ErrCollectorAndListener`) before it dials if a required
  option is missing, and `ErrBadSettings` for unusable settings options.

## A listener method

A method whose devices send to it (a roadside speed sensor sending UDP, say) does not poll. Give
`poller.New` a `Listener` in `Options.Listener` instead of a `Collector`; exactly one of the two
is required (`Run` returns `ErrCollectorAndListener` for both, `ErrNoCollector` for neither).

- Hello says `EXECUTION_MODE_LISTENER`. The token, backoff and reconnects work as for a poller.
- Nothing is scheduled and nothing is collected. After each `FullAssignment` and each
  `AssignmentChange` the client calls `Listener.Assign(ctx, poller.Assignment)` with the whole
  current state: `Endpoints` (sorted by device id), the `Sink` and the `listener_config` `Config`.
  `Assign` is idempotent: keep a receiver that is already open and open or close the rest. It runs
  on the receive goroutine, so it returns promptly. An error is logged and the stream stays up.
- The held endpoints survive a dropped stream; the next `FullAssignment` replaces them.
- `Client.ReportFailure(deviceID, reason)` and `Client.ReportMark(deviceID, mark)` go on the open
  stream, or are held while it is down. A mark is sent only after the sink has acknowledged every
  event it covers. TSIGMA's core currently ignores both from a listener session, and sends a new
  `FullAssignment` (never an `AssignmentChange`) when a listener's endpoint set changes.

### Publishing speed readings

`poller.NewSpeedPublisher` publishes roadside speed readings to the sink:

```go
sp := poller.NewSpeedPublisher(poller.SpeedPublisherOptions{
    Provenance: bus.Provenance{Method: bus.MethodUDPListen, Decoder: "wavetronix"},
})
// in Listener.Assign: sp.UseSink(ctx, a.Sink)
err := sp.Publish(ctx, signalID, []bus.SpeedReading{{Time: rx.UTC(), DetectorID: tag, MPH: mph, KPH: kph}})
```

`Publish` splits the readings into `SpeedEventBatch` messages that fit the server's max payload
(`bus.BuildSpeed`), publishes each to `bus.SpeedSubject(signalID)` with the provenance headers and
returns once every one is acknowledged. Readings are carried as the sensor reported them: never
clamped, derived or dropped. A sensor that sends no time is stamped with the receive time in UTC.
With no usable sink `Publish` returns `ErrNoSink`.
