package metric

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

const (
	// DefaultMinBackoff is the first reconnect wait.
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff caps the reconnect wait.
	DefaultMaxBackoff = 30 * time.Second
	// DefaultMaxCalls is the most report calls in flight at once.
	DefaultMaxCalls = 8
	// DefaultHealthInterval is how often Plugin.Health is checked.
	DefaultHealthInterval = 30 * time.Second
)

// Errors returned by Run before it dials.
var (
	ErrNoDial   = errors.New("metric: Options.Dial is required")
	ErrNoPlugin = errors.New("metric: Plugin.ID is required")
	// ErrBadPlugin reports a Plugin whose reports are unnamed, duplicated,
	// have no Run or declare a chart a host could not draw.
	ErrBadPlugin = errors.New("metric: bad plugin declaration")
)

// Options configures a Client.
type Options struct {
	// Dial opens the connection to the host; required. Run calls it once, and
	// again only after a failed dial.
	Dial func(ctx context.Context) (grpc.ClientConnInterface, error)
	// Token is the plugin's bearer token; it is never logged.
	Token string
	// Plugin is what the client serves; Plugin.ID is required.
	Plugin Plugin
	// Clock times backoff and health checks; nil means clock.Real().
	Clock clock.Clock
	// MinBackoff is the first reconnect wait; zero or negative means
	// DefaultMinBackoff.
	MinBackoff time.Duration
	// MaxBackoff caps the reconnect wait; zero or negative means
	// DefaultMaxBackoff. A value below MinBackoff is raised to it.
	MaxBackoff time.Duration
	// MaxCalls is the most report calls in flight at once; zero or negative
	// means DefaultMaxCalls. A call over the limit ends UNAVAILABLE.
	MaxCalls int
	// HealthInterval is how often Plugin.Health is checked; zero or negative
	// means DefaultHealthInterval.
	HealthInterval time.Duration
}

// Client is a metric plugin's connection to the host.
type Client struct {
	dial           func(ctx context.Context) (grpc.ClientConnInterface, error)
	token          string
	plugin         Plugin
	reports        map[string]Report
	clock          clock.Clock
	minBackoff     time.Duration
	maxBackoff     time.Duration
	maxCalls       int
	healthInterval time.Duration
}

// New returns a Client configured by opts, with zero values replaced by the
// documented defaults.
func New(opts Options) *Client {
	if opts.Clock == nil {
		opts.Clock = clock.Real()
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
	if opts.MaxCalls <= 0 {
		opts.MaxCalls = DefaultMaxCalls
	}
	if opts.HealthInterval <= 0 {
		opts.HealthInterval = DefaultHealthInterval
	}
	reports := make(map[string]Report, len(opts.Plugin.Reports))
	for _, r := range opts.Plugin.Reports {
		reports[r.Name] = r
	}
	return &Client{
		dial:           opts.Dial,
		token:          opts.Token,
		plugin:         opts.Plugin,
		reports:        reports,
		clock:          opts.Clock,
		minBackoff:     opts.MinBackoff,
		maxBackoff:     opts.MaxBackoff,
		maxCalls:       opts.MaxCalls,
		healthInterval: opts.HealthInterval,
	}
}

// check validates the plugin declaration.
func (c *Client) check() error {
	if c.dial == nil {
		return ErrNoDial
	}
	if c.plugin.ID == "" {
		return ErrNoPlugin
	}
	if err := c.plugin.checkSettings(); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, r := range c.plugin.Reports {
		if r.Name == "" || r.Run == nil || seen[r.Name] {
			return fmt.Errorf("%w: report %q is unnamed, repeated or has no Run", ErrBadPlugin, r.Name)
		}
		seen[r.Name] = true
		if err := checkCharts(r); err != nil {
			return err
		}
	}
	return nil
}

// Run connects to the host and serves until ctx ends; it then closes the stream
// and returns nil once every call has returned. It returns an error only for a
// bad Options or Plugin, before dialing.
func (c *Client) Run(ctx context.Context) error {
	if err := c.check(); err != nil {
		return err
	}
	var cc grpc.ClientConnInterface
	defer func() {
		if closer, ok := cc.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				slog.Warn("metric: close host connection", "err", err)
			}
		}
	}()
	backoff := c.minBackoff
	for {
		if cc == nil {
			conn, err := c.dial(ctx)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("metric: dial host failed", "err", err)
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

// wait blocks for d on the injected clock; it reports false if ctx ended first.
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

// hello builds the Hello message.
func (c *Client) hello() (*metricv1.Hello, error) {
	p := c.plugin
	h := &metricv1.Hello{
		PluginId:    p.ID,
		Description: p.Description,
		Version:     p.Version,
		Scopes:      p.Scopes,

		SettingsSchema: p.SettingsSchema,
	}
	for _, e := range p.Events {
		h.Events = append(h.Events, &metricv1.EventSelector{Code: e.Code, Params: e.Params})
	}
	for _, r := range p.Reports {
		rep := &metricv1.Report{
			Name:           r.Name,
			Description:    r.Description,
			Category:       r.Category,
			EstimatedTime:  r.Time,
			SupportsExport: true,
			ExportFormats:  append([]string{"csv", "json"}, r.Export...),
			Charts:         r.Charts,
		}
		for _, f := range r.Params {
			pf := &metricv1.ParamField{
				Name: f.Name, Type: f.Type, Required: f.Required, Description: f.Description,
				EnumValues: f.Enum, List: f.List,
			}
			if f.Default != nil {
				v, err := structpb.NewValue(f.Default)
				if err != nil {
					return nil, fmt.Errorf("metric: report %q param %q default: %w", r.Name, f.Name, err)
				}
				pf.Default = v
			}
			rep.Params = append(rep.Params, pf)
		}
		h.Reports = append(h.Reports, rep)
	}
	return h, nil
}

// authorizationKey and bearerPrefix carry the token in call metadata.
const (
	authorizationKey = "authorization"
	bearerPrefix     = "Bearer "
)

// session is one Connect stream.
type session struct {
	c      *Client
	ctx    context.Context
	stream grpc.BidiStreamingClient[metricv1.ConnectRequest, metricv1.ConnectResponse]

	sendMu sync.Mutex

	mu    sync.Mutex
	calls map[string]context.CancelFunc

	slots chan struct{}
	wg    sync.WaitGroup
}

// send sends one message; sends are serialized.
func (s *session) send(m *metricv1.ConnectRequest) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(m)
}

// stream runs one Connect stream until it ends or ctx does, and reports whether
// it made progress (the host started it and a position was acknowledged).
func (c *Client) stream(ctx context.Context, cc grpc.ClientConnInterface) bool {
	sctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, authorizationKey, bearerPrefix+c.token))
	defer cancel()

	if c.plugin.Configs != nil {
		c.plugin.Configs.bind(cc, c.token)
	}
	stream, err := metricv1.NewMetricHostServiceClient(cc).Connect(sctx)
	if err != nil {
		c.logEnd(ctx, err)
		return false
	}
	hello, err := c.hello()
	if err != nil {
		slog.Error("metric: build hello", "err", err)
		return false
	}
	s := &session{c: c, ctx: sctx, stream: stream, calls: map[string]context.CancelFunc{}, slots: make(chan struct{}, c.maxCalls)}
	defer func() {
		cancel()
		s.wg.Wait()
	}()
	if err := s.send(&metricv1.ConnectRequest{Payload: &metricv1.ConnectRequest_Hello{Hello: hello}}); err != nil {
		// The stream's real status comes from Recv.
		_, err = stream.Recv()
		c.logEnd(ctx, err)
		return false
	}

	progressed := false
	healthStarted := false
	for {
		msg, err := stream.Recv()
		if err != nil {
			c.logEnd(ctx, err)
			return progressed
		}
		switch p := msg.GetPayload().(type) {
		case *metricv1.ConnectResponse_Start:
			slog.Info("metric: host started the stream", "resume_after", p.Start.GetResumeAfter())
			if !healthStarted {
				healthStarted = true
				s.wg.Add(1)
				go s.healthLoop()
			}
		case *metricv1.ConnectResponse_Batch:
			acked, err := s.handleBatch(p.Batch)
			if err != nil {
				slog.Warn("metric: batch not handled; ending the stream", "position", p.Batch.GetPosition(), "part", p.Batch.GetPart(), "err", err)
				return progressed
			}
			progressed = progressed || acked
		case *metricv1.ConnectResponse_GenerateCall:
			if err := s.startCall(p.GenerateCall); err != nil {
				slog.Warn("metric: bad report call; ending the stream", "err", err)
				return progressed
			}
		case *metricv1.ConnectResponse_Settings:
			if err := s.handleSettings(p.Settings); err != nil {
				slog.Warn("metric: send settings result; ending the stream", "err", err)
				return progressed
			}
		case *metricv1.ConnectResponse_CancelGenerate:
			s.cancelCall(p.CancelGenerate.GetCallId())
		}
	}
}

// logEnd logs why a stream ended, unless Run is shutting down.
func (c *Client) logEnd(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	slog.Warn("metric: stream ended", "err", err)
}

// handleBatch decodes b, hands it to the Feed and, for a final part, sends the
// acknowledgement. It reports whether an acknowledgement was sent.
func (s *session) handleBatch(b *metricv1.CommittedBatch) (bool, error) {
	if feed := s.c.plugin.Feed; feed != nil {
		batch := Batch{
			Position:        b.GetPosition(),
			Part:            b.GetPart(),
			Final:           b.GetFinal(),
			SignalTimeZones: b.GetSignalTimezones(),
			ConfigRevisions: b.GetSignalConfigRevisions(),
		}
		if at := b.GetCommittedAt(); at != nil {
			batch.CommittedAt = at.AsTime()
		}
		if b.GetScope() == ScopeSensor {
			speed, err := DecodeSpeed(b.GetEventsArrowIpc())
			if err != nil {
				return false, err
			}
			batch.Scope, batch.Speed = ScopeSensor, speed
		} else {
			events, err := DecodeEvents(b.GetEventsArrowIpc())
			if err != nil {
				return false, err
			}
			batch.Scope, batch.Events = ScopeController, events
		}
		if err := feed.Handle(s.ctx, batch); err != nil {
			return false, fmt.Errorf("feed: %w", err)
		}
	}
	if !b.GetFinal() {
		return false, nil
	}
	ack := &metricv1.ConnectRequest{Payload: &metricv1.ConnectRequest_Ack{Ack: &metricv1.Ack{Position: b.GetPosition()}}}
	if err := s.send(ack); err != nil {
		return false, fmt.Errorf("send ack: %w", err)
	}
	return true, nil
}

// healthLoop sends Health at start and, for a plugin with a Health check,
// whenever it changes; a plugin without one is healthy and sends it once.
func (s *session) healthLoop() {
	defer s.wg.Done()
	var last *metricv1.Health
	for {
		h := s.checkHealth()
		if last == nil || last.GetHealthy() != h.GetHealthy() || last.GetDetail() != h.GetDetail() {
			if err := s.send(&metricv1.ConnectRequest{Payload: &metricv1.ConnectRequest_Health{Health: h}}); err != nil {
				return
			}
			last = h
		}
		if s.c.plugin.Health == nil {
			return
		}
		if !s.c.wait(s.ctx, s.c.healthInterval) {
			return
		}
	}
}

// checkHealth runs Plugin.Health.
func (s *session) checkHealth() *metricv1.Health {
	fn := s.c.plugin.Health
	if fn == nil {
		return &metricv1.Health{Healthy: true}
	}
	if err := fn(s.ctx); err != nil {
		return &metricv1.Health{Healthy: false, Detail: err.Error()}
	}
	return &metricv1.Health{Healthy: true}
}
