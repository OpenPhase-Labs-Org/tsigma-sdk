package bus_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/bus/bustest"
)

// natTestConnect connects to url with a's options and a short timeout.
func natTestConnect(t *testing.T, url string, a bus.NATSAuth) (*nats.Conn, error) {
	t.Helper()
	opts, err := a.Options()
	if err != nil {
		t.Fatalf("Options: %v", err)
	}
	return nats.Connect(url, append(opts, nats.Timeout(5*time.Second), nats.MaxReconnects(0))...)
}

func TestNATSAuthSignsInAndChecksTheServer(t *testing.T) {
	srv, sec := bustest.StartSecure(t)
	nc, err := natTestConnect(t, srv.URL(), bus.NATSAuth{CredsFile: sec.CredsFile, CAFile: sec.CAFile})
	if err != nil {
		t.Fatalf("connect with creds and CA: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "NATTEST", Subjects: []string{"nattest.>"}}); err != nil {
		t.Fatalf("CreateStream as the signed-in user: %v", err)
	}
	if _, err := js.Publish(t.Context(), "nattest.a", []byte("x")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestNATSAuthWithoutCredsOrCAIsRefused(t *testing.T) {
	srv, sec := bustest.StartSecure(t)
	for name, a := range map[string]bus.NATSAuth{
		"no credentials": {CAFile: sec.CAFile},
		"no CA":          {CredsFile: sec.CredsFile},
		"nothing":        {},
	} {
		t.Run(name, func(t *testing.T) {
			nc, err := natTestConnect(t, srv.URL(), a)
			if err == nil {
				nc.Close()
				t.Fatal("connected; want the secure server to refuse")
			}
		})
	}
}

func TestNATSAuthNamesAMissingFileNotItsContents(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.creds")
	for name, a := range map[string]bus.NATSAuth{
		"creds": {CredsFile: missing},
		"CA":    {CAFile: missing},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := a.Options()
			if !errors.Is(err, bus.ErrNATSAuth) || !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), missing) {
				t.Fatalf("Options = %v, want ErrNATSAuth naming %s", err, missing)
			}
		})
	}
	if opts, err := (bus.NATSAuth{}).Options(); err != nil || len(opts) != 0 {
		t.Fatalf("zero NATSAuth = %d options, %v; want none", len(opts), err)
	}
}
