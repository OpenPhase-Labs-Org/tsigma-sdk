package poller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"
)

// commitSource is a pubSource that is also a Committer. It records each
// Commit's body and runs onCommit, when set, inside Commit.
type commitSource struct {
	*pubSource
	mu       sync.Mutex
	bodies   []string
	seen     any
	onCommit func()
}

// commitCtxKey is a context key whose value Commit records.
type commitCtxKey struct{}

func (c *commitSource) Commit(ctx context.Context, _ *methodv1.Endpoint, body []byte) {
	if c.onCommit != nil {
		c.onCommit()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bodies = append(c.bodies, string(body))
	c.seen = ctx.Value(commitCtxKey{})
}

func (c *commitSource) seenValue() any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen
}

func (c *commitSource) committed() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.bodies...)
}

var _ Committer = (*commitSource)(nil)

func TestPublisherCommitsAfterEveryPublishIsAcked(t *testing.T) {
	const id = "dev-commit"
	src := &commitSource{pubSource: newPubSource()}
	src.script(id, pubResult{
		body:     []byte("the-files"),
		events:   pubEvents(3),
		failures: []Failure{{Raw: "bad", Reason: "unknown"}},
	})
	h, p := pubSetup(t, src)
	stored := -1
	src.onCommit = func() { stored = len(pubMsgs(t, h)) }

	if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got := src.committed(); len(got) != 1 || got[0] != "the-files" {
		t.Fatalf("committed %q, want one commit of the fetched body", got)
	}
	if stored != 2 {
		t.Fatalf("%d messages stored when Commit ran, want the event batch and the failure", stored)
	}
}

func TestPublisherCommitsACollectionWithNoEvents(t *testing.T) {
	src := &commitSource{pubSource: newPubSource()}
	src.script("dev-none", pubResult{})
	src.script("dev-fail-only", pubResult{failures: []Failure{{Raw: "bad", Reason: "unknown"}}})
	_, p := pubSetup(t, src)
	for _, id := range []string{"dev-none", "dev-fail-only"} {
		if _, err := pubCollect(p, testAssignment(id, time.Minute)); err != nil {
			t.Fatalf("%s: Collect: %v", id, err)
		}
	}
	if got := src.committed(); len(got) != 2 {
		t.Fatalf("committed %q, want both collections", got)
	}
}

func TestPublisherNeverCommitsAFailedCollection(t *testing.T) {
	src := &commitSource{pubSource: newPubSource()}
	src.script("dev-fetch", pubResult{fetchErr: errors.New("fetch failed")})
	src.script("dev-decode", pubResult{decodeErr: errors.New("decode failed")})
	_, p := pubSetup(t, src)
	for _, id := range []string{"dev-fetch", "dev-decode"} {
		if _, err := pubCollect(p, testAssignment(id, time.Minute)); err == nil {
			t.Fatalf("%s: Collect error = nil", id)
		}
	}

	unacked := &commitSource{pubSource: newPubSource()}
	unacked.script("dev-unacked", pubResult{events: pubEvents(3)})
	bare := collectBareSetup(t, unacked)
	if _, err := pubCollect(bare, testAssignment("dev-unacked", time.Minute)); err == nil {
		t.Fatal("unacked: Collect error = nil")
	}
	unackedFail := &commitSource{pubSource: newPubSource()}
	unackedFail.script("dev-unacked-fail", pubResult{failures: []Failure{{Raw: "bad", Reason: "unknown"}}})
	bareFail := collectBareSetup(t, unackedFail)
	if _, err := pubCollect(bareFail, testAssignment("dev-unacked-fail", time.Minute)); err == nil {
		t.Fatal("unacked failure: Collect error = nil")
	}

	if got := append(append(src.committed(), unacked.committed()...), unackedFail.committed()...); len(got) != 0 {
		t.Fatalf("committed %q after failed collections", got)
	}
}

func TestPublisherCommitGetsTheCollectionsContext(t *testing.T) {
	src := &commitSource{pubSource: newPubSource()}
	src.script("dev-ctx", pubResult{events: pubEvents(1)})
	_, p := pubSetup(t, src)
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), commitCtxKey{}, "v"), testWait)
	defer cancel()
	if _, err := p.Collect(ctx, testAssignment("dev-ctx", time.Minute)); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got := src.seenValue(); got != "v" {
		t.Fatalf("Commit context value = %v, want the collection's", got)
	}
}
