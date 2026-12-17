package poller

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

// Info describes the running method to the host in its Hello.
type Info struct {
	Description, Version string
	// SettingsSchema and OnSettings are the method's operator settings;
	// see Options.SettingsSchema and Options.OnSettings.
	SettingsSchema string
	OnSettings     func(ctx context.Context, s Settings) error
}

// Serve dials s.Host with insecure transport credentials and runs a Client
// with s's token, method id and workers, the collector c and info, until ctx
// is cancelled. It returns nil once ctx is cancelled; Client.Run validates
// the options and closes the connection.
func Serve(ctx context.Context, s settings.Settings, c Collector, info Info) error {
	client := New(Options{
		Dial: func(context.Context) (grpc.ClientConnInterface, error) {
			conn, err := grpc.NewClient(s.Host, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, fmt.Errorf("poller: dial host %s: %w", s.Host, err)
			}
			return conn, nil
		},
		Token:       s.Token,
		Collector:   c,
		Workers:     s.Workers,
		MethodID:    s.MethodID,
		Description: info.Description,
		Version:     info.Version,

		SettingsSchema: info.SettingsSchema,
		OnSettings:     info.OnSettings,
	})
	return client.Run(ctx)
}
