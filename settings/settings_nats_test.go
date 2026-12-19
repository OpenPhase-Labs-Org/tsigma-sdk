package settings

import (
	"log/slog"
	"strings"
	"testing"
)

const stnBase = "host: h:1\ntoken: t\nmethod_id: m\n"

// The NATS credentials and CA files take the flag, else the environment,
// else the config file, like every other key; neither is required.
func TestLoadNATSFilesPrecedence(t *testing.T) {
	file := settingsWriteFile(t, "s.yaml", stnBase+"nats_creds: /file/user.creds\nnats_ca: /file/ca.pem\n")
	for _, c := range []struct {
		name            string
		args            []string
		env             map[string]string
		wantCreds, want string
	}{
		{"file", []string{"-config", file}, nil, "/file/user.creds", "/file/ca.pem"},
		{"env beats file", []string{"-config", file},
			map[string]string{"TSIGMA_NATS_CREDS": "/env/user.creds", "TSIGMA_NATS_CA": "/env/ca.pem"}, "/env/user.creds", "/env/ca.pem"},
		{"flag beats env", []string{"-config", file, "-nats-creds", "/flag/user.creds", "-nats-ca", "/flag/ca.pem"},
			map[string]string{"TSIGMA_NATS_CREDS": "/env/user.creds", "TSIGMA_NATS_CA": "/env/ca.pem"}, "/flag/user.creds", "/flag/ca.pem"},
		{"none", []string{"-host", "h:1", "-token", "t", "-method-id", "m"}, nil, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Load(c.args, settingsEnv(c.env))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got.NATSCredsFile != c.wantCreds || got.NATSCAFile != c.want {
				t.Fatalf("NATS files = %q, %q; want %q, %q", got.NATSCredsFile, got.NATSCAFile, c.wantCreds, c.want)
			}
		})
	}
}

// LogValue shows the NATS file paths, which are not secrets, and still
// never the token.
func TestLogValueShowsNATSFilesNotTheToken(t *testing.T) {
	var b strings.Builder
	slog.New(slog.NewTextHandler(&b, nil)).Info("s", "settings",
		Settings{Host: "h:1", Token: "YOUR_API_KEY", MethodID: "m", Workers: 1, NATSCredsFile: "/etc/tsigma/poller.creds", NATSCAFile: "/etc/tsigma/nats-ca.pem"})
	out := b.String()
	if strings.Contains(out, "YOUR_API_KEY") {
		t.Fatalf("token logged: %s", out)
	}
	if !strings.Contains(out, "nats_creds=/etc/tsigma/poller.creds") || !strings.Contains(out, "nats_ca=/etc/tsigma/nats-ca.pem") {
		t.Fatalf("NATS files not logged: %s", out)
	}
}
