// Package metric is the plugin side of tsigma.metric.v1: a metric plugin is fed
// the committed events it declared, derives data into its own tables, and serves
// reports read from them (Contract ADR-0025 and ADR-0027).
//
// A plugin declares itself in a Plugin value: the event codes it wants, the
// reports it serves, and a Feed that receives each batch of events. Serve dials
// the host, keeps one Connect stream open, calls Feed for every committed batch and
// acknowledges a position after its final part was handled, and runs the report a
// host asks for.
//
// Rules the client keeps:
//   - the plugin dials the host with "authorization: Bearer <token>" and sends
//     Hello first; the token is never logged;
//   - batches reach Feed.Handle one at a time in the order the host sent them; a
//     position is acknowledged only after Handle returned nil for its final part;
//   - a Handle error, an undecodable batch or a host protocol breach ends the
//     stream without an acknowledgement; the client reconnects with backoff and the
//     host resumes after the last acknowledged position, so Handle may see a
//     position again and must be idempotent (see Batch);
//   - a report call runs concurrently with the feed and with other calls, bounded
//     by Options.MaxCalls; its replies are a view-model, row batches and one end;
//   - a failed call ends with a status code and never ends the stream.
package metric

import (
	"context"
	"errors"
	"fmt"
	"time"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
)

// Errors a report may wrap to choose the code of its end.
var (
	// ErrInvalidArgument marks a call whose params are bad (gRPC code 3).
	ErrInvalidArgument = errors.New("metric: invalid argument")
)

// Event is one committed event, as the host stored it (TYPES.md, "Committed
// events").
type Event struct {
	SignalID string
	Time     time.Time
	Code     uint32
	Param    uint32
	Sequence uint64
	// TimeFlag is set when the host flagged the event's time; nil otherwise.
	TimeFlag *string
}

// Batch is one part of one committed position.
//
// A position may be sent more than once, from part 0, until it is
// acknowledged, so a Feed makes its writes idempotent: either keyed on all of
// (SignalID, Sequence, Time, Code, Param), or by recording (Position, Part) in
// the same transaction as the writes and skipping a part it has recorded.
type Batch struct {
	Position    string
	Part        uint32
	Final       bool
	CommittedAt time.Time
	// Scope is what the batch holds: controller events in Events, or sensor
	// speed readings in Speed. A batch holds one scope.
	Scope  DeviceScope
	Events []Event
	// Speed is set for a ScopeSensor batch.
	Speed []SpeedReading
	// SignalTimeZones is the IANA zone of each signal in the batch.
	SignalTimeZones map[string]string
	// ConfigRevisions is the configuration revision of each signal in the batch
	// that has one; pass it to Configs.Get.
	ConfigRevisions map[string]string
}

// Feed receives the committed batches.
type Feed interface {
	// Handle durably writes what the plugin derives from b, then returns. An
	// error ends the stream and nothing is acknowledged.
	Handle(ctx context.Context, b Batch) error
}

// FeedFunc adapts a function to a Feed.
type FeedFunc func(ctx context.Context, b Batch) error

// Handle calls f.
func (f FeedFunc) Handle(ctx context.Context, b Batch) error { return f(ctx, b) }

// Selector names an event code and, optionally, the parameters wanted for it.
type Selector struct {
	Code   uint32
	Params []uint32
}

// ParamType, ReportCategory, EstimatedTime and DeviceScope are the Contract's
// enums, so a plugin need not import the generated package for them.
type (
	ParamType      = metricv1.ParamType
	ReportCategory = metricv1.ReportCategory
	EstimatedTime  = metricv1.EstimatedTime
	DeviceScope    = metricv1.DeviceScope
)

// The Contract's enum values a plugin uses most.
const (
	TypeString   = metricv1.ParamType_PARAM_TYPE_STRING
	TypeInt      = metricv1.ParamType_PARAM_TYPE_INT
	TypeFloat    = metricv1.ParamType_PARAM_TYPE_FLOAT
	TypeBool     = metricv1.ParamType_PARAM_TYPE_BOOL
	TypeDateTime = metricv1.ParamType_PARAM_TYPE_DATETIME
	// TypeSignalID is a signal id; the host sends the zone of each one named.
	TypeSignalID = metricv1.ParamType_PARAM_TYPE_SIGNAL_ID

	CategoryDashboard = metricv1.ReportCategory_REPORT_CATEGORY_DASHBOARD
	CategoryStandard  = metricv1.ReportCategory_REPORT_CATEGORY_STANDARD
	CategoryDetailed  = metricv1.ReportCategory_REPORT_CATEGORY_DETAILED

	TimeFast   = metricv1.EstimatedTime_ESTIMATED_TIME_FAST
	TimeMedium = metricv1.EstimatedTime_ESTIMATED_TIME_MEDIUM
	TimeSlow   = metricv1.EstimatedTime_ESTIMATED_TIME_SLOW

	ScopeController = metricv1.DeviceScope_DEVICE_SCOPE_CONTROLLER
	ScopeSensor     = metricv1.DeviceScope_DEVICE_SCOPE_SENSOR
)

// Param describes one report parameter.
type Param struct {
	Name        string
	Type        ParamType
	Required    bool
	Description string
	// Default is the plugin's own default, in its natural JSON type (a string,
	// float64, bool or int); nil means none.
	Default any
	// Enum lists the allowed values of an enumerated param.
	Enum []string
	// List marks the value as a JSON array of Type.
	List bool
}

// Report is one report a plugin serves.
type Report struct {
	Name        string
	Description string
	Category    ReportCategory
	Time        EstimatedTime
	// Export lists the export formats beyond the default csv and json.
	Export []string
	Params []Param
	// Charts says how a host draws the result; empty means a table only.
	// Each names an x column and at least one series column of the Table.
	Charts []*Chart
	// Run answers one call from the plugin's own data. Wrap ErrInvalidArgument
	// (or use InvalidArgument) for bad params; any other error ends the call
	// with INTERNAL and is logged, never sent.
	Run func(ctx context.Context, req Request) (*Table, error)
}

// Plugin is everything the host needs to know about a metric plugin.
type Plugin struct {
	// ID is the plugin id the operator bound the token to; Serve fills it from
	// the settings' method id when empty.
	ID          string
	Description string
	Version     string
	// Scopes defaults to controller events.
	Scopes []DeviceScope
	// Events lists the events wanted; empty means every event.
	Events []Selector
	// Feed receives the batches; nil acknowledges them unread.
	Feed    Feed
	Reports []Report
	// Health reports the plugin's readiness (for example, that its database
	// answers); nil means always healthy. A non-nil error is unhealthy.
	Health func(ctx context.Context) error
	// Configs, when set, fetches signal configuration over the plugin's own
	// connection; the client binds it when it dials.
	Configs *Configs
	// SettingsSchema is a JSON Schema object, as JSON text, declaring the
	// plugin's operator-managed settings (Contract ADR-0028). With it the
	// host seeds the defaults the schema names, renders an admin form and
	// sends the stored values to OnSettings after Start on every connection
	// and after each change. Empty: the plugin has no settings.
	SettingsSchema string
	// OnSettings takes the settings the host sends. It must validate them,
	// apply them only when they are good and return an error otherwise, which
	// is sent to the operator: the plugin keeps the values it had, and the
	// error must not repeat a secret value. It is required with
	// SettingsSchema and refused without it. It runs on the stream's receive
	// loop, so the next message waits for it; keep it quick.
	OnSettings func(ctx context.Context, s Settings) error
}

// Settings is one set of settings the host sent: the values, as decoded from
// JSON (numbers are float64), and their revision.
type Settings struct {
	Values   map[string]any
	Revision uint64
}

// InvalidArgument wraps err so a report's end carries INVALID_ARGUMENT.
func InvalidArgument(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
}
