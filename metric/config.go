package metric

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
)

// The Contract's signal configuration messages, so a plugin need not import the
// generated package for them.
type (
	SignalVersion = metricv1.SignalVersion
	Approach      = metricv1.Approach
	Detector      = metricv1.Detector
)

// MaxConfigIDs is the most signals one GetSignalConfig call may name; Configs
// asks for more in several calls.
const MaxConfigIDs = 500

// ErrNotConnected is returned by Configs.Get before the client has dialed the
// host.
var ErrNotConnected = errors.New("metric: not connected to the host")

// SignalConfig is the whole version history of one signal's configuration.
type SignalConfig struct {
	SignalID string
	// Revision changes whenever a version is added, backdated or deleted.
	Revision string
	// Versions is sorted by EffectiveFrom, oldest first.
	Versions []*SignalVersion
}

// At returns the version in force at t: the last one whose EffectiveFrom is not
// after t. It is nil when t is before the first version.
func (c *SignalConfig) At(t time.Time) *SignalVersion {
	i := sort.Search(len(c.Versions), func(i int) bool {
		return c.Versions[i].GetEffectiveFrom().AsTime().After(t)
	})
	if i == 0 {
		return nil
	}
	return c.Versions[i-1]
}

// Configs fetches signal configuration from the host and keeps what it fetched
// until a signal's revision changes. Set it as Plugin.Configs; the client binds
// it to its connection. It is safe for concurrent use.
type Configs struct {
	mu    sync.Mutex
	conn  grpc.ClientConnInterface
	token string
	cache map[string]*SignalConfig
}

// NewConfigs returns an empty Configs.
func NewConfigs() *Configs {
	return &Configs{cache: map[string]*SignalConfig{}}
}

// bind points c at the host connection of the running client.
func (c *Configs) bind(cc grpc.ClientConnInterface, token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn = cc
	c.token = token
}

// Get returns the configuration of the signals in revisions, a map of signal id
// to the revision the host sent with a batch or a report call
// (Batch.ConfigRevisions, Request.ConfigRevisions). A signal whose cached
// revision is the one asked for is not fetched again. A signal the host does not
// know any more is left out of the result.
func (c *Configs) Get(ctx context.Context, revisions map[string]string) (map[string]*SignalConfig, error) {
	var stale []string
	c.mu.Lock()
	conn, token := c.conn, c.token
	for id, rev := range revisions {
		if have, ok := c.cache[id]; !ok || have.Revision != rev {
			stale = append(stale, id)
		}
	}
	c.mu.Unlock()
	slices.Sort(stale)
	if len(stale) > 0 {
		if conn == nil {
			return nil, ErrNotConnected
		}
		if err := c.fetch(ctx, conn, token, stale); err != nil {
			return nil, err
		}
	}
	out := make(map[string]*SignalConfig, len(revisions))
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range revisions {
		if cfg, ok := c.cache[id]; ok {
			out[id] = cfg
		}
	}
	return out, nil
}

// fetch asks the host for ids, MaxConfigIDs at a time, and caches the answers.
func (c *Configs) fetch(ctx context.Context, conn grpc.ClientConnInterface, token string, ids []string) error {
	// A call made from a report already carries the token of the stream; set it
	// rather than add a second one.
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set(authorizationKey, bearerPrefix+token)
	ctx = metadata.NewOutgoingContext(ctx, md)
	client := metricv1.NewMetricHostServiceClient(conn)
	for chunk := range slices.Chunk(ids, MaxConfigIDs) {
		resp, err := client.GetSignalConfig(ctx, &metricv1.GetSignalConfigRequest{SignalIds: chunk})
		if err != nil {
			return fmt.Errorf("metric: get signal config: %w", err)
		}
		got := make(map[string]*SignalConfig, len(resp.GetSignals()))
		for _, s := range resp.GetSignals() {
			got[s.GetSignalId()] = &SignalConfig{SignalID: s.GetSignalId(), Revision: s.GetRevision(), Versions: s.GetVersions()}
		}
		c.mu.Lock()
		for _, id := range chunk {
			if cfg, ok := got[id]; ok {
				c.cache[id] = cfg
			} else {
				delete(c.cache, id)
			}
		}
		c.mu.Unlock()
	}
	return nil
}
