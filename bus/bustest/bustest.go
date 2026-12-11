// Package bustest provides an embedded NATS server with JetStream for tests.
//
// It is a non-test package imported only by _test.go files. It imports
// neither internal/core/ nor internal/poller/, so any package may use it.
package bustest

import (
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// readyTimeout bounds how long Start waits for the server to accept clients.
const readyTimeout = 10 * time.Second

// Server is an embedded NATS server with JetStream enabled, bound to
// 127.0.0.1 on a random port and storing its data in a test temp dir.
type Server struct {
	ns   *server.Server
	once sync.Once
}

// Start starts an embedded JetStream-enabled NATS server for t. It fails the
// test if the server cannot start, and stops the server when t ends.
func Start(t testing.TB) *Server {
	t.Helper()
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("bustest: new nats server: %v", err)
	}
	s := &Server{ns: ns}
	ns.Start()
	if !ns.ReadyForConnections(readyTimeout) {
		s.Stop()
		t.Fatalf("bustest: nats server not ready within %v", readyTimeout)
	}
	t.Cleanup(s.Stop)
	return s
}

// URL returns the client URL of the server, e.g. nats://127.0.0.1:port.
func (s *Server) URL() string {
	return s.ns.ClientURL()
}

// Stop shuts the server down and waits until it has stopped. It is safe to
// call more than once; tests call it mid-test to make NATS unreachable.
func (s *Server) Stop() {
	s.once.Do(func() {
		s.ns.Shutdown()
		s.ns.WaitForShutdown()
	})
}
