package poller

// ASSUMPTIONS:
// - helloCount() returns an integer type comparable with an untyped constant.
// - testWait is a time.Duration usable as a context timeout.
// - startTestClient registers its own t.Cleanup that stops the client, so the tests do not call run.stop(t).
// - fakeCore.drop(t) ends the current stream and the client reconnects after its backoff, as in TestClientClearsHeldMarks.
// - New(opts) returns a *Client whose Run(ctx) returns an error, as the brief states.

import (
	"context"
	"errors"
	"testing"
	"time"

	methodv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/method/v1"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/clock/clocktest"
)

// assertHelloIdentity checks the identity fields a Hello must carry.
func assertHelloIdentity(t *testing.T, hello *methodv1.Hello, methodID, description, version string) {
	t.Helper()
	if hello == nil {
		t.Fatal("hello is nil")
	}
	if got := hello.GetMethodId(); got != methodID {
		t.Errorf("Hello.MethodId = %q, want %q", got, methodID)
	}
	if got := hello.GetExecutionMode(); got != methodv1.ExecutionMode_EXECUTION_MODE_POLLING {
		t.Errorf("Hello.ExecutionMode = %v, want %v", got, methodv1.ExecutionMode_EXECUTION_MODE_POLLING)
	}
	if got := hello.GetDescription(); got != description {
		t.Errorf("Hello.Description = %q, want %q", got, description)
	}
	if got := hello.GetVersion(); got != version {
		t.Errorf("Hello.Version = %q, want %q", got, version)
	}
}

func TestClientRunRequiresMethodID(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()

	opts := testClientOptions(core, coll, clk)
	opts.MethodID = ""

	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()

	err := New(opts).Run(ctx)
	if err == nil {
		t.Fatal("Run with empty MethodID returned nil error, want ErrNoMethodID")
	}
	if !errors.Is(err, ErrNoMethodID) {
		t.Fatalf("Run error = %v, want errors.Is(err, ErrNoMethodID)", err)
	}

	settle()
	if got := core.attemptCount(); got != 0 {
		t.Errorf("dial attempts = %d, want 0 when MethodID is empty", got)
	}
}

func TestClientHelloCarriesIdentity(t *testing.T) {
	tests := []struct {
		name        string
		methodID    string
		description string
		version     string
	}{
		{name: "harness default method id", methodID: "test_method", description: "MaxTime poller", version: "1.2.3"},
		{name: "operator set method id", methodID: "poller-maxtime", description: "another method", version: "v0.0.1-dev"},
		{name: "empty description and version", methodID: "plain", description: "", version: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			core := newFakeCore(t)
			coll := newFakeCollector()
			clk := clocktest.NewFake()

			opts := testClientOptions(core, coll, clk)
			opts.MethodID = tc.methodID
			opts.Description = tc.description
			opts.Version = tc.version

			startTestClient(t, opts)

			waitFor(t, "first Hello", func() bool { return core.helloCount() >= 1 })

			hellos := core.helloList()
			if len(hellos) < 1 {
				t.Fatalf("helloList has %d entries, want at least 1", len(hellos))
			}
			assertHelloIdentity(t, hellos[0], tc.methodID, tc.description, tc.version)
		})
	}
}

func TestClientHarnessOptionsSetMethodID(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()

	opts := testClientOptions(core, coll, clk)
	if opts.MethodID != "test_method" {
		t.Fatalf("testClientOptions MethodID = %q, want %q", opts.MethodID, "test_method")
	}
}

func TestClientReconnectHelloCarriesIdentity(t *testing.T) {
	core := newFakeCore(t)
	coll := newFakeCollector()
	clk := clocktest.NewFake()

	opts := testClientOptions(core, coll, clk)
	opts.MethodID = "reconnect_method"
	opts.Description = "reconnecting poller"
	opts.Version = "2.0.0"

	startTestClient(t, opts)

	waitFor(t, "first Hello", func() bool { return core.helloCount() == 1 })

	core.drop(t)
	advanceUntil(t, clk, time.Second, "second Hello", func() bool { return core.helloCount() == 2 })

	hellos := core.helloList()
	if len(hellos) < 2 {
		t.Fatalf("helloList has %d entries, want at least 2", len(hellos))
	}
	assertHelloIdentity(t, hellos[0], "reconnect_method", "reconnecting poller", "2.0.0")
	assertHelloIdentity(t, hellos[1], "reconnect_method", "reconnecting poller", "2.0.0")
}
