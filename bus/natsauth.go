package bus

import (
	"errors"
	"fmt"
	"os"

	"github.com/nats-io/nats.go"
)

// ErrNATSAuth wraps a NATS credentials or CA file that cannot be used.
var ErrNATSAuth = errors.New("bus: nats auth")

// NATSAuth is how one TSIGMA part signs in to NATS and checks the server it
// reached. Each part reads its own from local settings: the core never sends
// one down the stream, so a poller's credentials are its own, not the
// core's. The zero value connects without credentials and trusts the system
// CAs.
type NATSAuth struct {
	// CredsFile is a NATS user credentials file (.creds: a user JWT and its
	// nkey seed). Empty signs in with no credentials.
	CredsFile string
	// CAFile is a PEM bundle of the CAs that sign the NATS servers'
	// certificates, for servers using TLS. Empty trusts the system CAs.
	CAFile string
}

// Options returns the nats.Connect options for a. A file that is named but
// cannot be read returns an error wrapping ErrNATSAuth that names the file,
// never its contents, so a bad path fails at startup, not at the first
// connect.
func (a NATSAuth) Options() ([]nats.Option, error) {
	var opts []nats.Option
	if a.CredsFile != "" {
		if err := readable(a.CredsFile); err != nil {
			return nil, fmt.Errorf("%w: credentials file: %w", ErrNATSAuth, err)
		}
		opts = append(opts, nats.UserCredentials(a.CredsFile))
	}
	if a.CAFile != "" {
		if err := readable(a.CAFile); err != nil {
			return nil, fmt.Errorf("%w: CA file: %w", ErrNATSAuth, err)
		}
		opts = append(opts, nats.RootCAs(a.CAFile))
	}
	return opts, nil
}

// readable opens path and closes it, so an unreadable file is found early.
func readable(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return f.Close()
}
