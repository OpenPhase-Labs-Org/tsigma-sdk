package metric

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/settings"
)

// Serve dials s.Host with insecure transport credentials and runs a Client with
// s's token and p until ctx is cancelled. The plugin id is p.ID, or s.MethodID
// when p.ID is empty. It returns nil once ctx is cancelled; Client.Run validates
// the plugin and closes the connection.
func Serve(ctx context.Context, s settings.Settings, p Plugin) error {
	if p.ID == "" {
		p.ID = s.MethodID
	}
	client := New(Options{
		Dial: func(context.Context) (grpc.ClientConnInterface, error) {
			conn, err := grpc.NewClient(s.Host, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, fmt.Errorf("metric: dial host %s: %w", s.Host, err)
			}
			return conn, nil
		},
		Token:  s.Token,
		Plugin: p,
	})
	return client.Run(ctx)
}
