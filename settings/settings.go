// Package settings loads a poller's runtime settings from flags, environment
// and an optional config file.
//
// Each key takes the flag's value if set, else the environment's, else the
// config file's. The config file is chosen by -config or TSIGMA_CONFIG and its
// format comes from its extension: .yaml/.yml, .json or .toml. Load reads no
// process state; the arguments and the environment lookup are parameters.
package settings

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"go.yaml.in/yaml/v3"
)

// DefaultWorkers is the worker count used when no source sets one. The poller
// package takes its own DefaultWorkers from this constant.
const DefaultWorkers = 500

// ErrConfigFormat reports a config file whose extension is not a supported format.
var ErrConfigFormat = errors.New("settings: unsupported config file format")

// ErrMissingSetting reports one or more required settings that were not given.
var ErrMissingSetting = errors.New("settings: missing required setting")

// Environment variable names (decision 6).
const (
	envHost      = "TSIGMA_HOST"
	envToken     = "TSIGMA_TOKEN"
	envMethodID  = "TSIGMA_METHOD_ID"
	envWorkers   = "TSIGMA_WORKERS"
	envConfig    = "TSIGMA_CONFIG"
	envNATSCreds = "TSIGMA_NATS_CREDS"
	envNATSCA    = "TSIGMA_NATS_CA"
)

// redacted is what LogValue shows in place of a non-empty token.
const redacted = "REDACTED"

// Settings holds the resolved runtime settings.
type Settings struct {
	Host, Token, MethodID string
	Workers               int
	// NATSCredsFile and NATSCAFile are this poller's own NATS user
	// credentials file and the CA bundle of the NATS servers' certificates,
	// used for the sink the core names (bus.NATSAuth). Empty means none.
	// The core never sends either: each part signs in to NATS as itself.
	NATSCredsFile, NATSCAFile string
}

// fileSettings is the config file's shape. Workers is a pointer so an absent
// key is told apart from an explicit 0.
type fileSettings struct {
	Host      string `json:"host" yaml:"host" toml:"host"`
	Token     string `json:"token" yaml:"token" toml:"token"`
	MethodID  string `json:"method_id" yaml:"method_id" toml:"method_id"`
	Workers   *int   `json:"workers" yaml:"workers" toml:"workers"`
	NATSCreds string `json:"nats_creds" yaml:"nats_creds" toml:"nats_creds"`
	NATSCA    string `json:"nats_ca" yaml:"nats_ca" toml:"nats_ca"`
}

// flagValues holds the raw flag strings; an empty string means "not set".
type flagValues struct {
	host, token, methodID, workers, config string
	natsCreds, natsCA                      string
}

// Load resolves Settings from args, the environment lookup and an optional
// config file. It returns an error wrapping ErrMissingSetting naming every
// missing required key, sorted, and an error wrapping ErrConfigFormat for an
// unsupported config file extension.
func Load(args []string, lookupEnv func(string) (string, bool)) (Settings, error) {
	fv, err := parseFlags(args)
	if err != nil {
		return Settings{}, err
	}
	env := func(key string) string {
		v, ok := lookupEnv(key)
		if !ok {
			return ""
		}
		return v
	}

	var file fileSettings
	if path := first(fv.config, env(envConfig)); path != "" {
		file, err = readFile(path)
		if err != nil {
			return Settings{}, err
		}
	}

	s := Settings{
		Host:     first(fv.host, env(envHost), file.Host),
		Token:    first(fv.token, env(envToken), file.Token),
		MethodID: first(fv.methodID, env(envMethodID), file.MethodID),

		NATSCredsFile: first(fv.natsCreds, env(envNATSCreds), file.NATSCreds),
		NATSCAFile:    first(fv.natsCA, env(envNATSCA), file.NATSCA),
	}

	s.Workers, err = resolveWorkers(fv.workers, env(envWorkers), file.Workers)
	if err != nil {
		return Settings{}, err
	}

	if err := checkRequired(s); err != nil {
		return Settings{}, err
	}
	return s, nil
}

// parseFlags parses args on a private FlagSet. Every flag is a string so
// "set" is simply non-empty and workers goes through one integer check.
func parseFlags(args []string) (flagValues, error) {
	var fv flagValues
	fs := flag.NewFlagSet("settings", flag.ContinueOnError)
	fs.StringVar(&fv.host, "host", "", "TSIGMA core address (env "+envHost+")")
	fs.StringVar(&fv.token, "token", "", "this instance's token (env "+envToken+")")
	fs.StringVar(&fv.methodID, "method-id", "", "the method id (env "+envMethodID+")")
	fs.StringVar(&fv.workers, "workers", "", "most collects in flight (env "+envWorkers+")")
	fs.StringVar(&fv.config, "config", "", "config file: .yaml, .yml, .json or .toml (env "+envConfig+")")
	fs.StringVar(&fv.natsCreds, "nats-creds", "", "this poller's NATS user credentials file (env "+envNATSCreds+")")
	fs.StringVar(&fv.natsCA, "nats-ca", "", "CA bundle of the NATS servers' certificates (env "+envNATSCA+")")
	if err := fs.Parse(args); err != nil {
		return flagValues{}, fmt.Errorf("settings: %w", err)
	}
	return fv, nil
}

// first returns the first non-empty value.
func first(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// resolveWorkers applies flag > env > file to workers, defaulting to
// DefaultWorkers, and rejects a non-integer or non-positive value.
func resolveWorkers(flagValue, envValue string, fileValue *int) (int, error) {
	var (
		n      int
		source string
	)
	switch {
	case flagValue != "" || envValue != "":
		raw, src := flagValue, "-workers"
		if raw == "" {
			raw, src = envValue, envWorkers
		}
		v, err := strconv.Atoi(raw)
		if err != nil {
			return 0, fmt.Errorf("settings: %s %q is not an integer: %w", src, raw, err)
		}
		n, source = v, src
	case fileValue != nil:
		n, source = *fileValue, "config file workers"
	default:
		return DefaultWorkers, nil
	}
	if n <= 0 {
		return 0, fmt.Errorf("settings: %s must be positive, got %d", source, n)
	}
	return n, nil
}

// checkRequired returns one error naming every missing required key, sorted.
func checkRequired(s Settings) error {
	var missing []string
	if s.Host == "" {
		missing = append(missing, "host")
	}
	if s.Token == "" {
		missing = append(missing, "token")
	}
	if s.MethodID == "" {
		missing = append(missing, "method_id")
	}
	if len(missing) == 0 {
		return nil
	}
	slices.Sort(missing)
	return fmt.Errorf("%w: %s", ErrMissingSetting, strings.Join(missing, ", "))
}

// readFile reads and decodes the config file at path, rejecting unknown keys.
// Every error names the path.
func readFile(path string) (fileSettings, error) {
	decode, err := decoderFor(path)
	if err != nil {
		return fileSettings{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fileSettings{}, fmt.Errorf("settings: %s: %w", path, err)
	}
	var fs fileSettings
	if err := decode(data, &fs); err != nil {
		return fileSettings{}, fmt.Errorf("settings: %s: %w", path, err)
	}
	return fs, nil
}

// decoderFor picks the decoder from the file's extension.
func decoderFor(path string) (func([]byte, *fileSettings) error, error) {
	switch ext := strings.ToLower(filepath.Ext(path)); ext {
	case ".yaml", ".yml":
		return decodeYAML, nil
	case ".json":
		return decodeJSON, nil
	case ".toml":
		return decodeTOML, nil
	default:
		return nil, fmt.Errorf("%w: %s: extension %q (want .yaml, .yml, .json or .toml)", ErrConfigFormat, path, ext)
	}
}

// decodeYAML decodes strictly; an empty document sets no keys.
func decodeYAML(data []byte, fs *fileSettings) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(fs); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// decodeJSON decodes strictly; an empty document sets no keys.
func decodeJSON(data []byte, fs *fileSettings) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(fs); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// decodeTOML decodes strictly.
func decodeTOML(data []byte, fs *fileSettings) error {
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(fs)
}

// LogValue implements slog.LogValuer so the token is never logged: a
// non-empty token is shown as REDACTED.
func (s Settings) LogValue() slog.Value {
	token := ""
	if s.Token != "" {
		token = redacted
	}
	return slog.GroupValue(
		slog.String("host", s.Host),
		slog.String("token", token),
		slog.String("method_id", s.MethodID),
		slog.Int("workers", s.Workers),
		slog.String("nats_creds", s.NATSCredsFile),
		slog.String("nats_ca", s.NATSCAFile),
	)
}
