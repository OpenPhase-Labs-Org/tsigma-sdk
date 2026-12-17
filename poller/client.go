// Package client is the poller's side of the coordination stream
// (ADR-0008, ADR-0009).
//
// Rules:
//   - the client connects with "authorization: Bearer <token>" and sends
//     Hello first, carrying its identity (MethodID, EXECUTION_MODE_POLLING,
//     Description and Version) and every mark it holds; Run refuses an
//     empty MethodID before dialing;
//   - the FullAssignment that follows replaces the held assignment, and
//     AssignmentChange messages add, update and remove signals;
//   - each assigned signal is collected every poll interval on the
//     injected clock; the first collects of the signals added together
//     that share an interval are spread evenly across it (index i of n
//     starts at i*interval/n), so the first of them starts at once;
//   - a bounded worker pool (Workers) limits the collects in flight, and a
//     signal whose previous collect is still running when its next
//     interval comes due skips that interval (counted by Skipped);
//   - each collect has a deadline of the endpoint's poll_timeout, or
//     DefaultPollTimeout when it carries no positive one, timed on the
//     injected clock (decision 18);
//   - a successful collect's mark, its last event time capped at the
//     client's clock, is kept for the signal's next collect and reported as
//     a MarkReport for its device; a
//     failed collect, or one whose deadline passed, is reported as a
//     CollectFailure carrying the error text;
//   - while no stream has delivered its FullAssignment the client keeps
//     collecting its last assignment and holds the marks and the latest
//     failure per signal it cannot send; held marks are cleared only once
//     a FullAssignment arrives, and held failures are sent after it;
//   - a dropped stream is retried after a backoff that starts at
//     MinBackoff, doubles, caps at MaxBackoff and resets once a
//     FullAssignment arrives;
//   - when the Collector also implements SinkUser, each FullAssignment's
//     sink, nil included, is handed to UseSink before its controllers are
//     applied; an error is logged without the sink and the assignment is
//     still applied;
//   - a client given a Listener instead of a Collector is a LISTENER method: Hello
//     says EXECUTION_MODE_LISTENER, nothing is scheduled or collected, and the
//     Listener gets the whole current assignment after every FullAssignment and
//     AssignmentChange;
//   - a CollectNow from the core starts one collect of an assigned signal
//     at once, unless one is running, and leaves its schedule unchanged;
//   - with Options.SettingsSchema, Hello declares the method's settings;
//     each Settings the core sends is given to OnSettings between
//     collections and answered with a SettingsResult, which a stream that
//     ends first drops (the core sends the settings again on the next);
//   - the token is never logged (decision 9).
package poller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

const (
	// DefaultWorkers is the most collects in flight at once (decision 11).
	DefaultWorkers = settings.DefaultWorkers
	// DefaultMinBackoff is the first reconnect wait (decision 5).
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff caps the reconnect wait (decision 5).
	DefaultMaxBackoff = 30 * time.Second
	// DefaultPollInterval is used for an assignment that carries no
	// positive poll interval (decision 3).
	DefaultPollInterval = 300 * time.Second
	// DefaultPollTimeout is the deadline of a collect whose endpoint
	// carries no positive poll_timeout (decision 14).
	DefaultPollTimeout = 10 * time.Second
)

// ErrNoDial is returned by Run when Options.Dial is nil.
var ErrNoDial = errors.New("client: Options.Dial is required")

// ErrNoCollector is returned by Run when Options.Collector is nil.
var ErrNoCollector = errors.New("client: Options.Collector is required")

// ErrNoMethodID is returned by Run when Options.MethodID is empty.
var ErrNoMethodID = errors.New("client: Options.MethodID is required")

// ErrCollectorAndListener is returned by Run when Options has both a Collector
// and a Listener.
var ErrCollectorAndListener = errors.New("client: Options.Collector and Options.Listener are exclusive")

// Collector collects one assigned signal.
type Collector interface {
	Collect(ctx context.Context, a *methodv1.Endpoint) (*methodv1.HighWaterMark, error)
}

// SinkUser is implemented by a Collector that publishes to the sink the
// core names in each FullAssignment. UseSink is called with every
// FullAssignment's sink, nil included, before that assignment's
// controllers are applied, so no collect for it starts before UseSink
// returns.
type SinkUser interface {
	UseSink(ctx context.Context, s *methodv1.Sink) error
}

// Options configures a Client.
type Options struct {
	// Dial opens the connection to the core; required. Run calls it once,
	// and again only after a failed dial.
	Dial func(ctx context.Context) (grpc.ClientConnInterface, error)
	// Token is the poller's bearer token; it is never logged.
	Token string
	// Collector collects each assigned signal, making the client a POLLING
	// method. Exactly one of Collector and Listener is required.
	Collector Collector
	// Listener receives the assignment of a LISTENER method: Hello says
	// EXECUTION_MODE_LISTENER and nothing is scheduled or collected.
	Listener Listener
	// Clock times poll intervals and backoff; nil means clock.Real().
	Clock clock.Clock
	// Workers is the most collects in flight at once; zero or negative
	// means DefaultWorkers.
	Workers int
	// MinBackoff is the first reconnect wait; zero or negative means
	// DefaultMinBackoff.
	MinBackoff time.Duration
	// MaxBackoff caps the reconnect wait; zero or negative means
	// DefaultMaxBackoff. A value below MinBackoff is raised to it.
	MaxBackoff time.Duration
	// MethodID is the operator-set method id sent in Hello; required.
	MethodID string
	// Description is the method description sent in Hello.
	Description string
	// Version is the method build version sent in Hello.
	Version string
	// SettingsSchema is a JSON Schema object, as JSON text, declaring the
	// method's operator-managed settings (Contract ADR-0028), sent in
	// Hello. With it the core seeds the defaults the schema names and sends
	// the stored values to OnSettings on every stream and after each
	// change. Empty: the method has no settings.
	SettingsSchema string
	// OnSettings takes the settings the core sends. It must validate them,
	// apply them only when they are good and return an error otherwise,
	// which is sent to the operator: the method keeps the values it had,
	// and the error must not repeat a secret value. It is required with
	// SettingsSchema and refused without it. It runs between collections:
	// no Collect is in flight while it runs, and none starts until it
	// returns.
	OnSettings func(ctx context.Context, s Settings) error
}

// Settings is one set of settings the core sent: the values, as decoded
// from JSON (numbers are float64), and their revision.
type Settings struct {
	Values   map[string]any
	Revision uint64
}

// Client is the poller's coordination client.
type Client struct {
	dial      func(ctx context.Context) (grpc.ClientConnInterface, error)
	token     string
	collector Collector
	sinkUser  SinkUser
	listener  Listener
	// listening is the held assignment of a Listener; guarded by mu.
	listening  listenerState
	clock      clock.Clock
	workers    chan struct{}
	minBackoff time.Duration
	maxBackoff time.Duration
	// methodID, description and version are the identity sent in every
	// Hello.
	methodID    string
	description string
	version     string
	// settingsSchema and onSettings are Options.SettingsSchema and
	// Options.OnSettings.
	settingsSchema string
	onSettings     func(ctx context.Context, s Settings) error
	// applying is held for writing while OnSettings runs and for reading
	// by every Collect, so settings change only between collections.
	applying sync.RWMutex

	// wg counts signal loops and collects, so Run returns only after all
	// of them have.
	wg sync.WaitGroup

	mu      sync.Mutex
	signals map[string]*signalState
	// held is the latest unsent mark per signal id.
	held map[string]*methodv1.MarkReport
	// heldFailures is the latest unsent failure per signal id.
	heldFailures map[string]*methodv1.CollectFailure
	// out is the send queue of the stream that has its FullAssignment;
	// nil while there is none.
	out     *outbox
	skipped int
}

// New returns a Client configured by opts, with zero values replaced by
// the documented defaults.
func New(opts Options) *Client {
	if opts.Clock == nil {
		opts.Clock = clock.Real()
	}
	if opts.Workers <= 0 {
		opts.Workers = DefaultWorkers
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = DefaultMinBackoff
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = DefaultMaxBackoff
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = opts.MinBackoff
	}
	sinkUser, _ := opts.Collector.(SinkUser)
	return &Client{
		dial:           opts.Dial,
		token:          opts.Token,
		collector:      opts.Collector,
		listener:       opts.Listener,
		listening:      listenerState{endpoints: map[string]*methodv1.Endpoint{}},
		sinkUser:       sinkUser,
		clock:          opts.Clock,
		workers:        make(chan struct{}, opts.Workers),
		minBackoff:     opts.MinBackoff,
		maxBackoff:     opts.MaxBackoff,
		methodID:       opts.MethodID,
		description:    opts.Description,
		version:        opts.Version,
		settingsSchema: opts.SettingsSchema,
		onSettings:     opts.OnSettings,
		signals:        map[string]*signalState{},
		held:           map[string]*methodv1.MarkReport{},
		heldFailures:   map[string]*methodv1.CollectFailure{},
	}
}

// Run connects to the core and collects the assigned signals until ctx
// ends; it then stops collecting, closes the stream and returns nil once
// every collect has returned.
func (c *Client) Run(ctx context.Context) error {
	if c.dial == nil {
		return ErrNoDial
	}
	if c.collector != nil && c.listener != nil {
		return ErrCollectorAndListener
	}
	if c.collector == nil && c.listener == nil {
		return ErrNoCollector
	}
	if c.methodID == "" {
		return ErrNoMethodID
	}
	if err := c.checkSettings(); err != nil {
		return err
	}
	defer c.wg.Wait()

	var cc grpc.ClientConnInterface
	defer func() {
		if closer, ok := cc.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				slog.Warn("client: close core connection", "err", err)
			}
		}
	}()

	backoff := c.minBackoff
	for {
		if cc == nil {
			conn, err := c.dial(ctx)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("client: dial core failed", "err", err)
				}
			} else {
				cc = conn
			}
		}
		if cc != nil && c.stream(ctx, cc) {
			backoff = c.minBackoff
		}
		if !c.wait(ctx, backoff) {
			return nil
		}
		backoff = min(backoff*2, c.maxBackoff)
	}
}

// wait blocks for d on the injected clock; it reports false if ctx ended
// first.
func (c *Client) wait(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := c.clock.NewTimer(d)
	defer func() { timer.Stop() }()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// Assignment returns the signal ids currently held.
func (c *Client) Assignment() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listener != nil {
		ids := make([]string, 0, len(c.listening.endpoints))
		for id := range c.listening.endpoints {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		return ids
	}
	ids := make([]string, 0, len(c.signals))
	for id := range c.signals {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Skipped returns how many intervals came due while the signal's previous
// collect was still running, and so were skipped.
func (c *Client) Skipped() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.skipped
}
