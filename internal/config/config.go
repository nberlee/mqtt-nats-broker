// Package config defines the runtime configuration for the MQTT-NATS broker and
// parses it from flags and environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Config is the full runtime configuration of the broker frontend.
type Config struct {
	// NATS backend.
	NATSURLs   string        // comma-separated NATS URLs (service connection)
	NATSCreds  string        // path to a NATS .creds file for the service connection
	NATSUser   string        // username for the service connection (user/password auth)
	NATSPass   string        // password for the service connection (user/password auth)
	NATSName   string        // connection name reported to NATS
	JSDomain   string        // optional JetStream domain; a single subject token (see validateJSDomain)
	JSTimeout  time.Duration // JetStream API request timeout
	StreamReps int           // JetStream stream replicas: required, the JetStream cluster size (1 for a single server)
	// NATSEmbeddedConfig, when set, is a native nats-server configuration file: the
	// broker runs that server in-process and reaches it without a URL, so NATSURLs does
	// not apply and an explicit one is refused.
	NATSEmbeddedConfig string

	// MQTT listener.
	MQTTHost string
	MQTTPort int
	// PlainPort, when nonzero, adds a plaintext MQTT listener on MQTTHost beside the TLS
	// one on MQTTPort, so one broker serves 1883 and 8883 together. It exists only beside
	// TLS: without TLS, MQTTPort is already the plaintext listener.
	PlainPort int
	MaxConns  int
	// ConnectTimeout bounds how long an accepted connection may hold a socket, a
	// registration and a readLoop without having sent a CONNECT. Fail-closed:
	// there is no value that disables the bound, so 0 and negative are refused
	// rather than read as "unlimited".
	ConnectTimeout time.Duration
	// MaxAckPending is the push window of every QoS 1/2 consumer the broker creates: how many
	// deliveries JetStream sends without an acknowledgement, and the session's in-flight cap.
	// It is also what scales the decoded backlog the client library holds per subscription.
	// A consumer keeps the window it was created with; a changed value applies to consumers
	// created from then on (docs/CONFIGURATION.md).
	MaxAckPending int

	// Shutdown.
	// DrainDelay is the grace period after SIGTERM before the broker disconnects
	// MQTT clients. /readyz answers 503 immediately; the delay lets a
	// load balancer / k8s Service deregister this instance before existing
	// connections are cut. 0 = drain immediately (correct for single-instance and
	// non-orchestrated deploys).
	DrainDelay time.Duration

	// MQTT 5.0 knobs.
	// KeepAliveMax caps the client-requested Keep Alive: when a v5 client requests
	// 0 or a value above this, the broker overrides it and returns the cap in a
	// CONNACK Server Keep Alive property. 0 = no override.
	KeepAliveMax int
	// ResponseInfo is the base response topic returned in a CONNACK Response
	// Information property when a v5 client sets Request Response Information = 1.
	// Empty = never sent.
	ResponseInfo string

	// Auth passthrough.
	// When true, MQTT username/password are used to dial a per-client NATS
	// connection so NATS enforces per-client authorization for SUBSCRIBE
	// admission, and so the broker can discover that client's account and
	// permissions and enforce them itself on everything that rides the service
	// connection. When a client connects without credentials,
	// DefaultUser/DefaultPass (if set) are used.
	//
	// The identity is discovered with $SYS.REQ.USER.INFO on the client's own
	// connection, so the MQTT identity must be permitted to publish that subject
	// and receive its reply.
	AuthPassthrough bool
	DefaultUser     string
	DefaultPass     string

	// TLS (MQTT listener).
	TLSCert string
	TLSKey  string
	TLSCA   string
	// TLSReloadInterval is how often the TLS files are re-read; a valid
	// replacement serves new handshakes from then on (internal/tlsreload).
	TLSReloadInterval time.Duration

	// MQTT over WebSocket listener. WSPort 0 disables it; the other settings are refused
	// without it (mqtt.ValidateOptions). It serves TLS from the MQTT listener's material
	// unless WSNoTLS.
	WSHost             string // empty = MQTTHost
	WSPort             int
	WSPath             string // request path; empty = /mqtt
	WSHandshakeTimeout time.Duration
	WSNoTLS            bool   // plaintext WebSocket beside a TLS MQTT listener (TLS-terminating ingress)
	WSAllowedOrigins   string // comma-separated scheme://host[:port]; empty = same-origin

	// Observability.
	LogLevel string // debug|info|warn|error
	HTTPAddr string // health endpoint bind address (empty = disabled)
	// PprofAddr serves net/http/pprof on its own listener when set; a literal loopback IP and
	// port only (validatePprofAddr). Empty = disabled.
	PprofAddr string
}

// Default returns a Config populated with sensible defaults.
func Default() *Config {
	return &Config{
		NATSURLs:           "nats://127.0.0.1:4222",
		NATSName:           "mqtt-nats-broker",
		JSTimeout:          5 * time.Second,
		MQTTHost:           "0.0.0.0",
		MQTTPort:           1883,
		MaxConns:           0,
		ConnectTimeout:     5 * time.Second,
		MaxAckPending:      1024,
		AuthPassthrough:    true,
		TLSReloadInterval:  10 * time.Second,
		WSHandshakeTimeout: 5 * time.Second,
		LogLevel:           "info",
		HTTPAddr:           ":8080",
	}
}

// setting is one operator setting: its command-line flag, its environment variable, and the
// Config field both write. The settings table is the configuration surface's one definition:
// the flags, the environment pass, Surface and every check of the surface read it.
type setting struct {
	flag  string
	env   string
	usage string
	field func(*Config) any // *string, *int, *bool or *time.Duration
}

// settings is the configuration surface, in the order docs/CONFIGURATION.md lists it. Its
// names, kinds and built-in defaults are pinned by testdata/surface.txt.
var settings = []setting{
	{"nats", "MQTTNB_NATS_URLS", "comma-separated NATS server URLs", func(c *Config) any { return &c.NATSURLs }},
	{"nats-embedded-config", "MQTTNB_NATS_EMBEDDED_CONFIG", "run an embedded nats-server from this native configuration file instead of connecting to -nats", func(c *Config) any { return &c.NATSEmbeddedConfig }},
	{"nats-creds", "MQTTNB_NATS_CREDS", "path to NATS .creds file", func(c *Config) any { return &c.NATSCreds }},
	{"nats-user", "MQTTNB_NATS_USER", "NATS username for the service connection", func(c *Config) any { return &c.NATSUser }},
	{"nats-pass", "MQTTNB_NATS_PASS", "NATS password for the service connection", func(c *Config) any { return &c.NATSPass }},
	{"nats-name", "MQTTNB_NATS_NAME", "NATS connection name", func(c *Config) any { return &c.NATSName }},
	{"js-domain", "MQTTNB_JS_DOMAIN", "JetStream domain, a single subject token (optional; empty=the connected server's domain)", func(c *Config) any { return &c.JSDomain }},
	{"stream-replicas", "MQTTNB_STREAM_REPLICAS", "JetStream replicas of the broker's streams (required): the JetStream cluster size, 1 for a single server; every existing broker-owned stream must have exactly this count", func(c *Config) any { return &c.StreamReps }},
	{"host", "MQTTNB_HOST", "MQTT listen host", func(c *Config) any { return &c.MQTTHost }},
	{"port", "MQTTNB_PORT", "MQTT listen port", func(c *Config) any { return &c.MQTTPort }},
	{"max-conns", "MQTTNB_MAX_CONNS", "max concurrent MQTT clients (0=unlimited)", func(c *Config) any { return &c.MaxConns }},
	{"connect-timeout", "MQTTNB_CONNECT_TIMEOUT", "how long an accepted connection may send no CONNECT before it is closed (must be > 0)", func(c *Config) any { return &c.ConnectTimeout }},
	{"drain-delay", "MQTTNB_DRAIN_DELAY", "grace period after SIGTERM before disconnecting MQTT clients (0=immediate; set behind a load balancer / k8s)", func(c *Config) any { return &c.DrainDelay }},
	{"auth-passthrough", "MQTTNB_AUTH_PASSTHROUGH", "dial per-client NATS connection using MQTT credentials", func(c *Config) any { return &c.AuthPassthrough }},
	{"max-ack-pending", "MQTTNB_MAX_ACK_PENDING", "QoS 1/2 consumer push window: deliveries sent without an acknowledgement, 1-65535; applies to consumers created from then on", func(c *Config) any { return &c.MaxAckPending }},
	{"default-user", "MQTTNB_DEFAULT_USER", "NATS user for anonymous MQTT clients", func(c *Config) any { return &c.DefaultUser }},
	{"default-pass", "MQTTNB_DEFAULT_PASS", "NATS password for anonymous MQTT clients", func(c *Config) any { return &c.DefaultPass }},
	{"keepalive-max", "MQTTNB_KEEPALIVE_MAX", "MQTT 5.0 Server Keep Alive cap in seconds (0=no override)", func(c *Config) any { return &c.KeepAliveMax }},
	{"response-info", "MQTTNB_RESPONSE_INFO", "MQTT 5.0 Response Information base topic (empty=never sent)", func(c *Config) any { return &c.ResponseInfo }},
	{"tls-cert", "MQTTNB_TLS_CERT", "TLS certificate file for the MQTT listener", func(c *Config) any { return &c.TLSCert }},
	{"tls-key", "MQTTNB_TLS_KEY", "TLS key file for the MQTT listener", func(c *Config) any { return &c.TLSKey }},
	{"plain-port", "MQTTNB_PLAIN_PORT", "additional plaintext MQTT listen port beside the TLS -port (0=disabled; requires -tls-cert/-tls-key)", func(c *Config) any { return &c.PlainPort }},
	{"tls-ca", "MQTTNB_TLS_CA", "TLS client-CA file (enables mTLS)", func(c *Config) any { return &c.TLSCA }},
	{"tls-reload-interval", "MQTTNB_TLS_RELOAD_INTERVAL", "how often the TLS files are re-read for a replacement (must be > 0)", func(c *Config) any { return &c.TLSReloadInterval }},
	{"ws-port", "MQTTNB_WS_PORT", "MQTT over WebSocket listen port (0=disabled)", func(c *Config) any { return &c.WSPort }},
	{"ws-host", "MQTTNB_WS_HOST", "MQTT over WebSocket listen host (empty=the -host value)", func(c *Config) any { return &c.WSHost }},
	{"ws-path", "MQTTNB_WS_PATH", "MQTT over WebSocket request path (empty=/mqtt)", func(c *Config) any { return &c.WSPath }},
	{"ws-handshake-timeout", "MQTTNB_WS_HANDSHAKE_TIMEOUT", "how long the WebSocket opening handshake may take (must be > 0)", func(c *Config) any { return &c.WSHandshakeTimeout }},
	{"ws-no-tls", "MQTTNB_WS_NO_TLS", "serve plaintext WebSocket although TLS is configured (TLS terminated by an ingress; drops client-certificate verification for WebSocket clients)", func(c *Config) any { return &c.WSNoTLS }},
	{"ws-allowed-origins", "MQTTNB_WS_ALLOWED_ORIGINS", "comma-separated browser origins allowed on the WebSocket listener, scheme://host[:port] (empty=same-origin only)", func(c *Config) any { return &c.WSAllowedOrigins }},
	{"log-level", "MQTTNB_LOG_LEVEL", "log level: debug|info|warn|error", func(c *Config) any { return &c.LogLevel }},
	{"http-addr", "MQTTNB_HTTP_ADDR", "health endpoint bind address, /healthz and /readyz (empty=disabled)", func(c *Config) any { return &c.HTTPAddr }},
	{"pprof-addr", "MQTTNB_PPROF_ADDR", "serve net/http/pprof on this loopback IP:port, e.g. 127.0.0.1:6060 (empty=disabled)", func(c *Config) any { return &c.PprofAddr }},
}

// Setting describes one entry of the configuration surface: its flag (without the dash), its
// environment variable, its kind (string, int, bool or duration) and its built-in default as
// the usage text prints it.
type Setting struct {
	Flag, Env, Kind, Default string
}

// Surface returns the configuration surface, in the settings table's order.
func Surface() []Setting {
	builtIn := flag.NewFlagSet("", flag.ContinueOnError)
	registerFlags(builtIn, Default())
	out := make([]Setting, 0, len(settings))
	for _, s := range settings {
		var kind string
		switch s.field(Default()).(type) {
		case *string:
			kind = "string"
		case *int:
			kind = "int"
		case *bool:
			kind = "bool"
		case *time.Duration:
			kind = "duration"
		}
		out = append(out, Setting{Flag: s.flag, Env: s.env, Kind: kind, Default: builtIn.Lookup(s.flag).DefValue})
	}
	return out
}

// readEnv writes a present variable into its field. Every kind is read strictly: a value that
// does not parse, the empty string included for the non-string kinds, is refused rather than
// replaced by the default, which would be a setting the operator did not choose.
func (s setting) readEnv(c *Config) error {
	v, ok := os.LookupEnv(s.env)
	if !ok {
		return nil
	}
	var err error
	switch p := s.field(c).(type) {
	case *string:
		*p = v
	case *int:
		if *p, err = strconv.Atoi(v); err != nil {
			return fmt.Errorf("invalid %s: %q is not an integer", s.env, v)
		}
	case *bool:
		if *p, err = strconv.ParseBool(v); err != nil {
			return fmt.Errorf("invalid %s: %q is not a boolean", s.env, v)
		}
	case *time.Duration:
		if *p, err = time.ParseDuration(v); err != nil {
			return fmt.Errorf("invalid %s: %w", s.env, err)
		}
	}
	return nil
}

// Load parses configuration from environment variables (MQTTNB_* prefix) first,
// then overlays any explicitly-provided command-line flags. Flags win over env.
func Load(args []string) (*Config, error) {
	c := Default()

	// The environment is read in full before any flag, so a malformed variable is refused
	// even when its flag is also given.
	_, natsURLsExplicit := os.LookupEnv("MQTTNB_NATS_URLS")
	for _, s := range settings {
		if err := s.readEnv(c); err != nil {
			return nil, err
		}
	}

	fs := flag.NewFlagSet("mqtt-nats-broker", flag.ContinueOnError)
	registerFlags(fs, c)
	// The usage text (-h, or any parse error) prints each flag's default, and the defaults
	// registered above are the environment's values, so it would print MQTTNB_NATS_PASS,
	// MQTTNB_DEFAULT_PASS or a credential in MQTTNB_NATS_URLS before anything is validated.
	// It shows the built-in defaults instead; parsing reads only the flags' values.
	builtIn := flag.NewFlagSet("", flag.ContinueOnError)
	registerFlags(builtIn, Default())
	fs.VisitAll(func(f *flag.Flag) { f.DefValue = builtIn.Lookup(f.Name).DefValue })
	// The flag package's own diagnostics quote the argument they reject, value included
	// ("bad flag syntax: ---nats-pass=...", "invalid value ... for flag"), so they are
	// discarded and the error is restated without it. The usage text is safe to print.
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		fs.SetOutput(os.Stderr)
		fs.Usage()
		if errors.Is(err, flag.ErrHelp) {
			return nil, err
		}
		return nil, commandLineError(fs, err)
	}
	// The broker takes no arguments other than flags. The flag package stops at the first
	// one, so it and every flag after it would go unread: `-auth-passthrough false` is the
	// boolean set true followed by a stray "false", and the flags after it would be lost.
	// Refused before anything is validated, and not repeated: it may be a credential.
	if fs.NArg() != 0 {
		fs.SetOutput(os.Stderr)
		fs.Usage()
		return nil, errors.New("invalid command line: unexpected argument")
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "nats" {
			natsURLsExplicit = true
		}
	})
	// NATSURLs has a default, so only an operator's own value says which server they
	// meant; with an embedded server it would be silently ignored.
	if c.NATSEmbeddedConfig != "" && natsURLsExplicit {
		return nil, fmt.Errorf("nats (MQTTNB_NATS_URLS) does not apply with nats-embedded-config: the embedded server is reached in-process")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// commandLineError restates a flag parse error without any argument text: the kind of
// failure, and the flag's name only when it is one fs defines (an undefined "name" may
// be a mistyped value).
func commandLineError(fs *flag.FlagSet, err error) error {
	msg := err.Error()
	for _, kind := range []string{
		"bad flag syntax", "flag provided but not defined", "flag needs an argument",
		"invalid boolean value", "invalid boolean flag", "invalid value",
	} {
		if !strings.HasPrefix(msg, kind) {
			continue
		}
		if i := strings.LastIndex(msg, " -"); i >= 0 {
			name, _, _ := strings.Cut(msg[i+2:], ":")
			if fs.Lookup(name) != nil {
				return fmt.Errorf("invalid command line: %s (-%s)", kind, name)
			}
		}
		return fmt.Errorf("invalid command line: %s", kind)
	}
	return errors.New("invalid command line")
}

// registerFlags defines every setting's flag on fs, each defaulting to and writing into c.
func registerFlags(fs *flag.FlagSet, c *Config) {
	for _, s := range settings {
		switch p := s.field(c).(type) {
		case *string:
			fs.StringVar(p, s.flag, *p, s.usage)
		case *int:
			fs.IntVar(p, s.flag, *p, s.usage)
		case *bool:
			fs.BoolVar(p, s.flag, *p, s.usage)
		case *time.Duration:
			fs.DurationVar(p, s.flag, *p, s.usage)
		default:
			panic(fmt.Sprintf("config: setting %s has an unsupported field kind %T", s.flag, p))
		}
	}
}

// Validate checks the configuration for internal consistency.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.NATSURLs) == "" {
		return fmt.Errorf("at least one NATS URL is required")
	}
	if err := validateNATSURLs(c.NATSURLs); err != nil {
		return err
	}
	if c.MQTTPort <= 0 || c.MQTTPort > 65535 {
		return fmt.Errorf("invalid MQTT port %d", c.MQTTPort)
	}
	if c.DrainDelay < 0 {
		return fmt.Errorf("invalid drain-delay %s (must be >= 0)", c.DrainDelay)
	}
	// The CONNECT bound is fail-closed, so "disabled" is not expressible: a 0 or
	// negative value would otherwise read as unlimited and restore exactly the
	// unbounded pre-CONNECT connection this bound exists to close.
	if c.ConnectTimeout <= 0 {
		return fmt.Errorf("invalid connect-timeout %s (must be > 0)", c.ConnectTimeout)
	}
	if err := validateJSDomain(c.JSDomain); err != nil {
		return err
	}
	// The broker cannot see the JetStream cluster's size, so there is no default that is right
	// for a cluster: an unset count would leave every stream on one server (issue #171).
	if c.StreamReps < 1 {
		return fmt.Errorf("stream-replicas (MQTTNB_STREAM_REPLICAS) is required: set it to the JetStream cluster size, 1 for a single server (got %d)", c.StreamReps)
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return fmt.Errorf("tls-cert and tls-key must be set together")
	}
	// A client CA on its own expresses mTLS intent but produces no TLS listener,
	// so accepting it would serve plaintext while the operator believes client
	// certificates are being verified.
	if c.TLSCA != "" && !c.TLSEnabled() {
		return fmt.Errorf("tls-ca requires tls-cert and tls-key")
	}
	// time.NewTicker panics on a nonpositive interval, and there is no "never
	// reload" setting to express with one.
	if c.TLSReloadInterval <= 0 {
		return fmt.Errorf("invalid tls-reload-interval %s (must be > 0)", c.TLSReloadInterval)
	}
	// The core reads -1 as an ephemeral port, which is not an operator setting.
	if c.PlainPort < 0 || c.PlainPort > 65535 {
		return fmt.Errorf("invalid plain-port %d (0 disables, else 1-65535)", c.PlainPort)
	}
	if c.PlainPort != 0 && !c.TLSEnabled() {
		return fmt.Errorf("plain-port requires tls-cert and tls-key: without TLS, port is already the plaintext listener")
	}
	if c.PlainPort != 0 && c.PlainPort == c.MQTTPort {
		return fmt.Errorf("plain-port %d is the TLS listener's port", c.PlainPort)
	}
	if c.WSPort < 0 || c.WSPort > 65535 {
		return fmt.Errorf("invalid ws-port %d (0 disables, else 1-65535)", c.WSPort)
	}
	// The core reads a nonpositive timeout as its default; a configured one must mean itself.
	if c.WSHandshakeTimeout <= 0 {
		return fmt.Errorf("invalid ws-handshake-timeout %s (must be > 0)", c.WSHandshakeTimeout)
	}
	// Only an enabled listener's settings reach the core, so without one they would be
	// dropped silently.
	if c.WSPort == 0 && (c.WSHost != "" || c.WSPath != "" || c.WSNoTLS || c.WSAllowedOrigins != "" ||
		c.WSHandshakeTimeout != Default().WSHandshakeTimeout) {
		return fmt.Errorf("ws-host, ws-path, ws-handshake-timeout, ws-no-tls and ws-allowed-origins require ws-port")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid log level %q", c.LogLevel)
	}
	// The core's field is a uint16 and reads 0 as its default, so the range is checked here,
	// before any conversion could wrap or silently substitute a value.
	if c.MaxAckPending < 1 || c.MaxAckPending > 65535 {
		return fmt.Errorf("invalid max-ack-pending %d (must be 1-65535)", c.MaxAckPending)
	}
	if err := validatePprofAddr(c.PprofAddr); err != nil {
		return err
	}
	return nil
}

// validatePprofAddr accepts an empty address (disabled) or a literal loopback IP with a port.
// Profiles expose process memory, and the health listener is reachable from the cluster
// network, so the profiler binds loopback only; a host name, localhost included, is refused
// so the bound address never depends on name resolution.
func validatePprofAddr(addr string) error {
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid pprof-addr %q: want a loopback IP and port, e.g. 127.0.0.1:6060", addr)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("invalid pprof-addr %q: the host must be a literal loopback IP (127.0.0.0/8 or ::1)", addr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 0 || p > 65535 {
		return fmt.Errorf("invalid pprof-addr %q: bad port", addr)
	}
	return nil
}

// validateNATSURLs refuses a WebSocket NATS URL and a NATS URL holding userinfo (user:password,
// or a token). nats.go presents a URL's userinfo in place of any credentials passed as
// options, and every per-client auth-passthrough connection dials these same URLs, so a
// credential here would authenticate every MQTT client as that one identity. It would
// also be inherited by every server the cluster advertises. The service identity is
// given by nats-user/nats-pass or nats-creds instead.
//
// Each entry is judged as nats.go reads it: split on commas, trimmed, a trailing slash
// dropped, and a scheme assumed when "://" is absent, since a scheme-less
// "user:pass@host:4222" still carries userinfo there. Errors name the entry by position,
// never by content: url.Parse's error quotes the whole URL, credential included.
func validateNATSURLs(urls string) error {
	const flags = "nats (MQTTNB_NATS_URLS)"
	n := 0
	for _, entry := range strings.Split(urls, ",") {
		entry = strings.TrimSuffix(strings.TrimSpace(entry), "/")
		if entry == "" {
			continue
		}
		n++
		if !strings.Contains(entry, "://") {
			entry = "nats://" + entry
		}
		u, err := url.Parse(entry)
		if err != nil {
			return fmt.Errorf("%s URL #%d does not parse as a URL", flags, n)
		}
		if u.User != nil {
			return fmt.Errorf("%s URL #%d (%s://%s) carries credentials, which would replace every "+
				"auth-passthrough client's own; give the service identity with nats-user/nats-pass "+
				"(MQTTNB_NATS_USER/MQTTNB_NATS_PASS) or nats-creds (MQTTNB_NATS_CREDS)", flags, n, u.Scheme, u.Host)
		}
		// nats.go frames WebSocket above the connection the account fence reads
		// (internal/backend, accountBinding), so the fence could not see who it was bound to.
		if u.Scheme == "ws" || u.Scheme == "wss" {
			return fmt.Errorf("%s URL #%d (%s://%s) is a WebSocket URL, which the broker does not support; "+
				"use nats:// or tls://", flags, n, u.Scheme, u.Host)
		}
	}
	return nil
}

// validateJSDomain checks that a JetStream domain is usable as a single subject
// token. The value is interpolated into the JetStream API subjects
// ($JS.<domain>.API.*) and into the persisted MQTT session subject, so a bad one
// produces unroutable requests and a session namespace that can never be found
// again -- both of which fail silently and long after startup.
//
// This is deliberately narrower than the NATS server, which rejects ".", "*" and
// ">" but would accept a domain containing invisible whitespace or control
// characters. Such a domain looks correct in config and logs while not being
// what anyone typed. Ordinary non-ASCII is accepted, so a legitimate Unicode
// domain the server would take is not refused here.
func validateJSDomain(d string) error {
	if d == "" {
		return nil
	}
	const flags = "js-domain (MQTTNB_JS_DOMAIN)"
	if !utf8.ValidString(d) {
		return fmt.Errorf("invalid %s %q: must be valid UTF-8", flags, d)
	}
	for _, r := range d {
		switch {
		case r == '.' || r == '*' || r == '>':
			return fmt.Errorf("invalid %s %q: must be a single subject token, so it may not contain %q", flags, d, string(r))
		case unicode.IsSpace(r):
			return fmt.Errorf("invalid %s %q: may not contain whitespace (found %U)", flags, d, r)
		case unicode.IsControl(r):
			return fmt.Errorf("invalid %s %q: may not contain control characters (found %U)", flags, d, r)
		}
	}
	return nil
}

// TLSEnabled reports whether the MQTT listener should serve TLS.
func (c *Config) TLSEnabled() bool { return c.TLSCert != "" && c.TLSKey != "" }

// WSAllowedOriginList returns the configured WebSocket origin allowlist as a slice.
func (c *Config) WSAllowedOriginList() []string {
	var out []string
	for _, p := range strings.Split(c.WSAllowedOrigins, ",") {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// NATSURLList returns the configured NATS URLs as a slice.
func (c *Config) NATSURLList() []string {
	parts := strings.Split(c.NATSURLs, ",")
	out := parts[:0]
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}
