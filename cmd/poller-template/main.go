// Command poller-template is the starting point for a method author: it loads
// its settings, builds a publisher around a Source and serves the host. Its
// Source is a stub; replace Fetch and Decode with the method's own.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/poller"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

// errNotWritten is what the stub Source returns until it is written.
var errNotWritten = errors.New("poller-template: source not written yet")

// stubSource is the Source a method author replaces.
type stubSource struct{}

// Fetch is not written yet.
func (stubSource) Fetch(context.Context, *methodv1.Endpoint, time.Time) ([]byte, error) {
	return nil, errNotWritten
}

// Decode is not written yet.
func (stubSource) Decode([]byte, *methodv1.Endpoint, time.Time) ([]bus.Event, []poller.Failure, error) {
	return nil, nil, errNotWritten
}

func main() {
	os.Exit(run())
}

// run holds the work of main so deferred cleanup runs before the process
// exits; it returns the exit code.
func run() int {
	s, err := settings.Load(os.Args[1:], os.LookupEnv)
	if err != nil {
		slog.Error("poller-template: load settings", "err", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pub := poller.NewPublisher(poller.PublisherOptions{
		Source:     stubSource{},
		Provenance: bus.Provenance{Method: bus.MethodHTTPPull, Decoder: "template"},
	})
	defer func() {
		if err := pub.Close(); err != nil {
			slog.Error("poller-template: close publisher", "err", err)
		}
	}()

	slog.Info("poller-template: starting", "settings", s)
	if err := poller.Serve(ctx, s, pub, poller.Info{Description: "poller template", Version: "0.0.0"}); err != nil {
		slog.Error("poller-template: serve failed", "err", err)
		return 1
	}
	return 0
}
