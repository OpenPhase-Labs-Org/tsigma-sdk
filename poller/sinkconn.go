package poller

import (
	"context"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
)

// sinkConn is the connection to the JetStream sink the core names, shared by
// the publishers. Its zero value has no sink.
type sinkConn struct {
	// auth is this process's own NATS sign-in, set once before the first
	// UseSink; the sink the core names never carries one.
	auth bus.NATSAuth

	mu   sync.Mutex
	urls string
	nc   *nats.Conn
	js   jetstream.JetStream
}

// UseSink connects to the NATS URLs the sink names, signing in with the
// process's own bus.NATSAuth (never anything from the sink). The same URLs keep the
// current connection; different URLs replace it and close the old one. A
// bad sink clears the current sink and returns an error wrapping
// bus.ErrBadSink. An unreachable server is not an error: the connection
// keeps retrying.
func (p *sinkConn) UseSink(_ context.Context, s *methodv1.Sink) error {
	urls, err := bus.SinkURLs(s)
	if err != nil {
		p.setConn("", nil, nil)
		return err
	}
	p.mu.Lock()
	same := p.nc != nil && p.urls == urls
	p.mu.Unlock()
	if same {
		return nil
	}
	opts, err := p.auth.Options()
	if err != nil {
		p.setConn("", nil, nil)
		return fmt.Errorf("poller: connect sink: %w", err)
	}
	nc, err := nats.Connect(urls, append(opts, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))...)
	if err != nil {
		p.setConn("", nil, nil)
		return fmt.Errorf("poller: connect sink: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		p.setConn("", nil, nil)
		return fmt.Errorf("poller: jetstream: %w", err)
	}
	p.setConn(urls, nc, js)
	return nil
}

// setConn installs a connection, closing the one it replaces.
func (p *sinkConn) setConn(urls string, nc *nats.Conn, js jetstream.JetStream) {
	p.mu.Lock()
	old := p.nc
	p.urls, p.nc, p.js = urls, nc, js
	p.mu.Unlock()
	if old != nil && old != nc {
		old.Close()
	}
}

// Close closes the sink connection, if any. A second Close is safe.
func (p *sinkConn) Close() error {
	p.setConn("", nil, nil)
	return nil
}

// conn returns the current connection and its JetStream, both nil without a sink.
func (p *sinkConn) conn() (*nats.Conn, jetstream.JetStream) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nc, p.js
}
