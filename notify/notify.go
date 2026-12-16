// Package notify is the plugin side of Contract notify.v1: a notification
// provider dials the host, says which severities it wants, and delivers each
// notification the host sends it to its own channel (email, chat, pager).
//
// A provider writes one function, Provider.Deliver. The Client keeps the
// connection: it sends Hello, calls Deliver for each notification in the order
// they arrive, reports each outcome to the host, and reconnects with backoff
// when the stream ends. The provider's channel settings (SMTP server, webhook
// URL and their secrets) are its own configuration; the host never sends them.
package notify

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	notifyv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/notify/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock"
)

const (
	// DefaultMinBackoff is the first reconnect wait.
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff caps the reconnect wait.
	DefaultMaxBackoff = 30 * time.Second
	// DefaultDeliverTimeout bounds one Deliver call.
	DefaultDeliverTimeout = 30 * time.Second
)

// Errors returned by Run before it dials.
var (
	ErrNoDial     = errors.New("notify: Options.Dial is required")
	ErrNoProvider = errors.New("notify: Provider.ID and Provider.Deliver are required")
)

// Severity is a notification's level, ordered Info < Warning < Critical.
type Severity int

// The severities. The zero value means Warning where a minimum is asked for.
const (
	Info Severity = iota + 1
	Warning
	Critical
)

// String returns "info", "warning", "critical" or "unspecified".
func (s Severity) String() string {
	switch s {
	case Info:
		return "info"
	case Warning:
		return "warning"
	case Critical:
		return "critical"
	}
	return "unspecified"
}

func (s Severity) wire() notifyv1.Severity {
	switch s {
	case Info:
		return notifyv1.Severity_SEVERITY_INFO
	case Warning:
		return notifyv1.Severity_SEVERITY_WARNING
	case Critical:
		return notifyv1.Severity_SEVERITY_CRITICAL
	}
	return notifyv1.Severity_SEVERITY_UNSPECIFIED
}

func fromWire(s notifyv1.Severity) Severity {
	switch s {
	case notifyv1.Severity_SEVERITY_INFO:
		return Info
	case notifyv1.Severity_SEVERITY_WARNING:
		return Warning
	case notifyv1.Severity_SEVERITY_CRITICAL:
		return Critical
	}
	return 0
}

// Notification is one alert to deliver.
type Notification struct {
	Subject   string
	Message   string
	Severity  Severity
	AlertType string
	RaisedAt  time.Time
	// Metadata is the alert's structured data, nil when it has none.
	Metadata map[string]any
}

// Provider is what a notification plugin delivers to.
type Provider struct {
	// ID is the plugin id the operator bound the token to; required.
	ID          string
	Description string
	Version     string
	// MinSeverity is the lowest severity the host sends; zero means Warning.
	MinSeverity Severity
	// Deliver sends n to the provider's channel; required. An error is
	// reported to the host, which logs it; the notification is not retried.
	Deliver func(ctx context.Context, n Notification) error
}

// Options configures a Client.
type Options struct {
	// Dial opens the connection to the host; required. Run calls it once, and
	// again only after a failed dial.
	Dial func(ctx context.Context) (grpc.ClientConnInterface, error)
	// Token is the plugin's bearer token; it is never logged.
	Token    string
	Provider Provider
	// Clock times backoff; nil means clock.Real().
	Clock clock.Clock
	// MinBackoff and MaxBackoff bound the reconnect wait; zero or negative
	// means the defaults, and a MaxBackoff below MinBackoff is raised to it.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// DeliverTimeout bounds one Deliver call; zero or negative means
	// DefaultDeliverTimeout.
	DeliverTimeout time.Duration
	// Log receives connection and delivery records; nil means slog.Default().
	Log *slog.Logger
}

// Client is a notification plugin's connection to the host.
type Client struct {
	opts Options
	log  *slog.Logger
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
	opts.MaxBackoff = max(opts.MaxBackoff, opts.MinBackoff)
	if opts.DeliverTimeout <= 0 {
		opts.DeliverTimeout = DefaultDeliverTimeout
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	return &Client{opts: opts, log: log}
}

// Run connects to the host and delivers until ctx ends, reconnecting with
// backoff; it then returns nil. It returns an error only for bad Options,
// before dialing.
func (c *Client) Run(ctx context.Context) error {
	if c.opts.Dial == nil {
		return ErrNoDial
	}
	if c.opts.Provider.ID == "" || c.opts.Provider.Deliver == nil {
		return ErrNoProvider
	}
	var cc grpc.ClientConnInterface
	defer func() {
		if closer, ok := cc.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				c.log.Warn("notify: close host connection", "err", err)
			}
		}
	}()
	backoff := c.opts.MinBackoff
	for {
		if cc == nil {
			conn, err := c.opts.Dial(ctx)
			if err != nil {
				if ctx.Err() == nil {
					c.log.Warn("notify: dial host failed", "err", err)
				}
			} else {
				cc = conn
			}
		}
		if cc != nil {
			delivered, err := c.stream(ctx, cc)
			if ctx.Err() != nil {
				return nil
			}
			c.log.Warn("notify: stream ended", "err", err)
			if delivered {
				backoff = c.opts.MinBackoff
			}
		}
		if !c.wait(ctx, backoff) {
			return nil
		}
		backoff = min(backoff*2, c.opts.MaxBackoff)
	}
}

// wait blocks for d on the clock; it reports false if ctx ended first.
func (c *Client) wait(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := c.opts.Clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// stream serves one Connect stream until it ends. delivered reports whether
// the host sent at least one notification, which resets the backoff.
func (c *Client) stream(ctx context.Context, cc grpc.ClientConnInterface) (delivered bool, err error) {
	sctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.opts.Token))
	defer cancel()
	st, err := notifyv1.NewNotifyHostServiceClient(cc).Connect(sctx)
	if err != nil {
		return false, err
	}
	p := c.opts.Provider
	hello := &notifyv1.Hello{PluginId: p.ID, Description: p.Description, Version: p.Version, MinSeverity: p.MinSeverity.wire()}
	if err := st.Send(&notifyv1.ConnectRequest{Payload: &notifyv1.ConnectRequest_Hello{Hello: hello}}); err != nil {
		return false, recvCause(st, err)
	}
	for {
		msg, err := st.Recv()
		if err != nil {
			return delivered, err
		}
		n := msg.GetNotification()
		if n == nil {
			continue
		}
		delivered = true
		res := &notifyv1.Result{Id: n.GetId(), Ok: true}
		if err := c.deliver(ctx, n); err != nil {
			res.Ok, res.Error = false, err.Error()
			c.log.Warn("notify: delivery failed", "alert_type", n.GetAlertType(), "err", err)
		}
		if err := st.Send(&notifyv1.ConnectRequest{Payload: &notifyv1.ConnectRequest_Result{Result: res}}); err != nil {
			return delivered, recvCause(st, err)
		}
	}
}

// deliver calls Provider.Deliver under DeliverTimeout, turning a panic into
// an error so one bad notification cannot end the plugin.
func (c *Client) deliver(ctx context.Context, n *notifyv1.Notification) (err error) {
	dctx, cancel := context.WithTimeout(ctx, c.opts.DeliverTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("notify: Deliver panicked: %v", r)
		}
	}()
	note := Notification{
		Subject:   n.GetSubject(),
		Message:   n.GetMessage(),
		Severity:  fromWire(n.GetSeverity()),
		AlertType: n.GetAlertType(),
		RaisedAt:  n.GetRaisedAt().AsTime(),
	}
	if n.GetMetadata() != nil {
		note.Metadata = n.GetMetadata().AsMap()
	}
	return c.opts.Provider.Deliver(dctx, note)
}

// recvCause returns the stream's status when Send failed with io.EOF, which
// only says the host ended the stream.
func recvCause(st notifyv1.NotifyHostService_ConnectClient, err error) error {
	if !errors.Is(err, io.EOF) {
		return err
	}
	if _, rerr := st.Recv(); rerr != nil {
		return rerr
	}
	return err
}
