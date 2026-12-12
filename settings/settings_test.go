package settings

// ASSUMPTIONS:
// - The missing-setting error names keys by their file key, flag or env form
//   (host, method_id / method-id, token); matching is case-insensitive, and all
//   three forms sort in the same order: host < method_id < token.
// - Integer workers in a config file are written as a native integer (workers: 7).
// - Errors about a config file contain the path string exactly as passed in.
// - A config file with an unsupported extension exists on disk; the format check
//   is still expected to fail with ErrConfigFormat.

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func settingsEnv(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func settingsWriteFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

const (
	settingsYAML = "host: file.example:443\ntoken: tok-file\nmethod_id: method-file\nworkers: 7\n"
	settingsJSON = `{"host": "file.example:443", "token": "tok-file", "method_id": "method-file", "workers": 7}`
	settingsTOML = "host = \"file.example:443\"\ntoken = \"tok-file\"\nmethod_id = \"method-file\"\nworkers = 7\n"
)

var settingsFromFile = Settings{Host: "file.example:443", Token: "tok-file", MethodID: "method-file", Workers: 7}

func TestLoadFromFlags(t *testing.T) {
	args := []string{"-host", "flag.example:443", "-token", "tok-flag", "-method-id", "method-flag", "-workers", "12"}
	got, err := Load(args, settingsEnv(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Settings{Host: "flag.example:443", Token: "tok-flag", MethodID: "method-flag", Workers: 12}
	if got != want {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

func TestLoadFromEnv(t *testing.T) {
	env := settingsEnv(map[string]string{
		"TSIGMA_HOST":      "env.example:443",
		"TSIGMA_TOKEN":     "tok-env",
		"TSIGMA_METHOD_ID": "method-env",
		"TSIGMA_WORKERS":   "9",
	})
	got, err := Load(nil, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Settings{Host: "env.example:443", Token: "tok-env", MethodID: "method-env", Workers: 9}
	if got != want {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

func TestLoadFromConfigFlag(t *testing.T) {
	p := settingsWriteFile(t, "settings.yaml", settingsYAML)
	got, err := Load([]string{"-config", p}, settingsEnv(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != settingsFromFile {
		t.Fatalf("Load = %+v, want %+v", got, settingsFromFile)
	}
}

func TestLoadFromConfigEnv(t *testing.T) {
	p := settingsWriteFile(t, "settings.yaml", settingsYAML)
	got, err := Load(nil, settingsEnv(map[string]string{"TSIGMA_CONFIG": p}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != settingsFromFile {
		t.Fatalf("Load = %+v, want %+v", got, settingsFromFile)
	}
}

func TestLoadPrecedenceFlagEnvFile(t *testing.T) {
	p := settingsWriteFile(t, "settings.yaml", settingsYAML)
	args := []string{"-config", p, "-host", "flag.example:443"}
	env := settingsEnv(map[string]string{
		"TSIGMA_HOST":    "env.example:443",
		"TSIGMA_TOKEN":   "tok-env",
		"TSIGMA_WORKERS": "3",
	})
	got, err := Load(args, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Settings{Host: "flag.example:443", Token: "tok-env", MethodID: "method-file", Workers: 3}
	if got != want {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

func TestLoadFlagBeatsEnvForEveryKey(t *testing.T) {
	args := []string{"-host", "flag.example:443", "-token", "tok-flag", "-method-id", "method-flag", "-workers", "12"}
	env := settingsEnv(map[string]string{
		"TSIGMA_HOST":      "env.example:443",
		"TSIGMA_TOKEN":     "tok-env",
		"TSIGMA_METHOD_ID": "method-env",
		"TSIGMA_WORKERS":   "9",
	})
	got, err := Load(args, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Settings{Host: "flag.example:443", Token: "tok-flag", MethodID: "method-flag", Workers: 12}
	if got != want {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

func TestLoadEnvBeatsFileForEveryKey(t *testing.T) {
	p := settingsWriteFile(t, "settings.json", settingsJSON)
	env := settingsEnv(map[string]string{
		"TSIGMA_CONFIG":    p,
		"TSIGMA_HOST":      "env.example:443",
		"TSIGMA_TOKEN":     "tok-env",
		"TSIGMA_METHOD_ID": "method-env",
		"TSIGMA_WORKERS":   "9",
	})
	got, err := Load(nil, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Settings{Host: "env.example:443", Token: "tok-env", MethodID: "method-env", Workers: 9}
	if got != want {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

func TestLoadSameSettingsFromEveryFormat(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"settings.yaml", settingsYAML},
		{"settings.yml", settingsYAML},
		{"settings.json", settingsJSON},
		{"settings.toml", settingsTOML},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := settingsWriteFile(t, tc.name, tc.content)
			got, err := Load([]string{"-config", p}, settingsEnv(nil))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got != settingsFromFile {
				t.Fatalf("Load = %+v, want %+v", got, settingsFromFile)
			}
		})
	}
}

func TestLoadUnsupportedExtensionIsConfigFormatError(t *testing.T) {
	for _, name := range []string{"settings.ini", "settings.txt", "settings"} {
		t.Run(name, func(t *testing.T) {
			p := settingsWriteFile(t, name, settingsYAML)
			_, err := Load([]string{"-config", p}, settingsEnv(nil))
			if err == nil {
				t.Fatal("Load: want error, got nil")
			}
			if !errors.Is(err, ErrConfigFormat) {
				t.Fatalf("Load error = %v, want errors.Is ErrConfigFormat", err)
			}
		})
	}
}

func TestLoadUnknownKeyNamesPath(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"settings.yaml", settingsYAML + "colour: red\n"},
		{"settings.json", `{"host": "file.example:443", "token": "tok-file", "method_id": "method-file", "colour": "red"}`},
		{"settings.toml", settingsTOML + "colour = \"red\"\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := settingsWriteFile(t, tc.name, tc.content)
			_, err := Load([]string{"-config", p}, settingsEnv(nil))
			if err == nil {
				t.Fatal("Load: want error for unknown key, got nil")
			}
			if !strings.Contains(err.Error(), p) {
				t.Fatalf("Load error = %q, want it to name %q", err, p)
			}
		})
	}
}

func TestLoadParseErrorNamesPath(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"settings.yaml", "host: [unclosed\n"},
		{"settings.json", "{"},
		{"settings.toml", "host = \"unterminated\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := settingsWriteFile(t, tc.name, tc.content)
			_, err := Load([]string{"-config", p}, settingsEnv(nil))
			if err == nil {
				t.Fatal("Load: want parse error, got nil")
			}
			if !strings.Contains(err.Error(), p) {
				t.Fatalf("Load error = %q, want it to name %q", err, p)
			}
		})
	}
}

func TestLoadMissingFileNamesPath(t *testing.T) {
	p := filepath.Join(t.TempDir(), "absent.yaml")
	_, err := Load([]string{"-config", p}, settingsEnv(nil))
	if err == nil {
		t.Fatal("Load: want error for missing file, got nil")
	}
	if !strings.Contains(err.Error(), p) {
		t.Fatalf("Load error = %q, want it to name %q", err, p)
	}
}

// settingsKeyIndex finds a key in a lowercased message under any of its
// accepted spellings, returning -1 if absent.
func settingsKeyIndex(msg, key string) int {
	forms := []string{key}
	if key == "method_id" {
		forms = append(forms, "method-id")
	}
	for _, f := range forms {
		if i := strings.Index(msg, f); i >= 0 {
			return i
		}
	}
	return -1
}

func TestLoadMissingSettingsNamedSorted(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		missing []string
		present []string
	}{
		{"all", map[string]string{}, []string{"host", "method_id", "token"}, nil},
		{"token only", map[string]string{"TSIGMA_HOST": "h:1", "TSIGMA_METHOD_ID": "m"}, []string{"token"}, []string{"host", "method_id"}},
		{"host and method", map[string]string{"TSIGMA_TOKEN": "tok-x"}, []string{"host", "method_id"}, []string{"token"}},
		{"host only", map[string]string{"TSIGMA_TOKEN": "tok-x", "TSIGMA_METHOD_ID": "m"}, []string{"host"}, []string{"method_id", "token"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(nil, settingsEnv(tc.env))
			if err == nil {
				t.Fatal("Load: want error, got nil")
			}
			if !errors.Is(err, ErrMissingSetting) {
				t.Fatalf("Load error = %v, want errors.Is ErrMissingSetting", err)
			}
			msg := strings.ToLower(err.Error())
			prev := -1
			for _, k := range tc.missing {
				i := settingsKeyIndex(msg, k)
				if i < 0 {
					t.Fatalf("Load error = %q, want it to name %q", err, k)
				}
				if i <= prev {
					t.Fatalf("Load error = %q, want missing keys sorted", err)
				}
				prev = i
			}
			for _, k := range tc.present {
				if settingsKeyIndex(msg, k) >= 0 {
					t.Fatalf("Load error = %q, names %q which is set", err, k)
				}
			}
		})
	}
}

func TestLoadWorkersDefault(t *testing.T) {
	env := settingsEnv(map[string]string{"TSIGMA_HOST": "h:1", "TSIGMA_TOKEN": "tok-x", "TSIGMA_METHOD_ID": "m"})
	got, err := Load(nil, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Workers != DefaultWorkers {
		t.Fatalf("Workers = %d, want %d", got.Workers, DefaultWorkers)
	}
}

func TestLoadWorkersDefaultFromFileWithoutWorkers(t *testing.T) {
	p := settingsWriteFile(t, "settings.yaml", "host: h:1\ntoken: tok-x\nmethod_id: m\n")
	got, err := Load([]string{"-config", p}, settingsEnv(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Workers != DefaultWorkers {
		t.Fatalf("Workers = %d, want %d", got.Workers, DefaultWorkers)
	}
}

func TestLoadWorkersInvalidFlagOrEnv(t *testing.T) {
	base := map[string]string{"TSIGMA_HOST": "h:1", "TSIGMA_TOKEN": "tok-x", "TSIGMA_METHOD_ID": "m"}
	for _, v := range []string{"abc", "1.5", "0", "-1"} {
		t.Run("flag="+strconv.Quote(v), func(t *testing.T) {
			_, err := Load([]string{"-workers", v}, settingsEnv(base))
			if err == nil {
				t.Fatalf("Load with -workers %q: want error, got nil", v)
			}
		})
		t.Run("env="+strconv.Quote(v), func(t *testing.T) {
			env := map[string]string{"TSIGMA_WORKERS": v}
			for k, val := range base {
				env[k] = val
			}
			_, err := Load(nil, settingsEnv(env))
			if err == nil {
				t.Fatalf("Load with TSIGMA_WORKERS=%q: want error, got nil", v)
			}
		})
	}
}

func TestLoadWorkersInvalidInFile(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"settings.yaml", "host: h:1\ntoken: tok-x\nmethod_id: m\nworkers: 0\n"},
		{"settings.yml", "host: h:1\ntoken: tok-x\nmethod_id: m\nworkers: -4\n"},
		{"settings.json", `{"host": "h:1", "token": "tok-x", "method_id": "m", "workers": 0}`},
		{"settings.toml", "host = \"h:1\"\ntoken = \"tok-x\"\nmethod_id = \"m\"\nworkers = -2\n"},
		{"bad.yaml", "host: h:1\ntoken: tok-x\nmethod_id: m\nworkers: abc\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := settingsWriteFile(t, tc.name, tc.content)
			_, err := Load([]string{"-config", p}, settingsEnv(nil))
			if err == nil {
				t.Fatalf("Load %s: want error for invalid workers, got nil", tc.name)
			}
		})
	}
}

func TestSettingsLogValueHidesToken(t *testing.T) {
	const secret = "super-secret-token-value"
	s := Settings{Host: "h.example:443", Token: secret, MethodID: "m", Workers: 5}

	var lv slog.LogValuer = s
	if got := lv.LogValue().Resolve().String(); strings.Contains(got, secret) {
		t.Fatalf("LogValue = %q, contains the token", got)
	}

	var jsonBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("settings", "settings", s)
	if strings.Contains(jsonBuf.String(), secret) {
		t.Fatalf("JSON log = %q, contains the token", jsonBuf.String())
	}

	var textBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&textBuf, nil)).Info("settings", "settings", s)
	if strings.Contains(textBuf.String(), secret) {
		t.Fatalf("text log = %q, contains the token", textBuf.String())
	}
}

func TestLoadReadsNoProcessEnvironment(t *testing.T) {
	t.Setenv("TSIGMA_HOST", "process.example:443")
	t.Setenv("TSIGMA_TOKEN", "tok-process")
	t.Setenv("TSIGMA_METHOD_ID", "method-process")
	_, err := Load(nil, settingsEnv(nil))
	if !errors.Is(err, ErrMissingSetting) {
		t.Fatalf("Load error = %v, want errors.Is ErrMissingSetting (process env must not be read)", err)
	}
}
