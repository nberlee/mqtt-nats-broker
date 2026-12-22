package backend

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// A NATS connection is bound to ONE account for its whole life, reconnects included, and the
// binding is checked where it cannot be raced: on the physical connection, before nats.go may
// write anything but its handshake (issue #87).
//
// nats.go re-authenticates on every reconnect, and the operator may have moved the user or
// replaced the .creds file meanwhile. It then resends its subscriptions and flushes its
// reconnect buffer, and only afterwards runs a callback, so no check above it can keep a write
// authorized in one account out of another. nats-server names the account in the INFO it writes
// right after the PONG that answers a connection's first PING, and nats.go sends nothing else
// before it has read that PONG. The fence withholds the PONG until it has read that INFO, and
// fails the handshake when the account is not the bound one. A failed handshake costs nothing:
// nats.go keeps the reconnect buffer and tries again. (Failing a WRITE instead would lose it:
// nats.go resets the buffer when flushing it fails.)
//
// One check per physical connection is enough because a live connection never changes account: a
// NATS configuration reload that moves a user closes its connections, and the setting that names
// an account for a connection without credentials, no_auth_user, cannot be reloaded
// (TestAccountChangeAlwaysClosesTheConnection).
type accountBinding struct {
	mu      sync.Mutex
	account string // empty until the first connection is admitted, then constant
	refusal string // the last refusal, while no connection has been admitted since
}

// accountRefusedError is a handshake refused because the server put the connection in another
// account, or named none.
type accountRefusedError struct {
	bound, offered string
	// repeated: the previous attempt was refused for the same reason.
	repeated bool
}

func (e *accountRefusedError) Error() string {
	if e.offered == "" {
		return "the NATS server did not name the account the connection is bound to"
	}
	return fmt.Sprintf("the NATS server bound the connection to account %q, but this connection belongs to account %q", e.offered, e.bound)
}

// serverAnnouncement is what connectedServerMeetsFloor judges a server on.
type serverAnnouncement struct {
	Version    string `json:"version"`
	Headers    bool   `json:"headers"`
	MaxPayload int64  `json:"max_payload"`
}

// accountUnnamedError is a handshake that ended without the server naming an account. A server
// far below the floor never does, so it carries what the server announced for Connect to judge.
type accountUnnamedError struct {
	server serverAnnouncement
	err    error
}

func (e *accountUnnamedError) Error() string {
	return fmt.Sprintf("nats-server %s: %v", e.server.Version, e.err)
}
func (e *accountUnnamedError) Unwrap() error { return e.err }

// admit binds the first account offered and refuses every other one from then on.
func (b *accountBinding) admit(offered string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if offered != "" && (b.account == "" || b.account == offered) {
		b.account, b.refusal = offered, ""
		return nil
	}
	e := &accountRefusedError{bound: b.account, offered: offered}
	e.repeated = b.refusal == e.Error()
	b.refusal = e.Error()
	return e
}

// accountBoundOptions are the options that put the fence on every physical connection of ONE
// nats.Conn: on the embedded server's in-process route when inProcess is set, else on every
// dialed one. Each call makes a new binding, so the options are never shared between connections.
func accountBoundOptions(urls string, inProcess nats.InProcessConnProvider) []nats.Option {
	binding := &accountBinding{}
	if inProcess != nil {
		return []nats.Option{nats.InProcessServer(&accountBoundInProcess{InProcessConnProvider: inProcess, binding: binding})}
	}
	// SkipHostLookup hands the dialer the host name, which the certificate is verified against.
	return []nats.Option{nats.SetCustomDialer(newAccountBoundDialer(urls, binding)), nats.SkipHostLookup()}
}

// testNATSRoots replaces the system's trust store. Nil in production.
var testNATSRoots *x509.CertPool

// maxHandshakeBytes bounds one handshake line, counted while it is read, and what is held while
// the account INFO is awaited. An INFO grows with the cluster's connect_urls.
const maxHandshakeBytes = 1 << 20

var errHandshakeTooLong = errors.New("the NATS server's handshake exceeds 1 MiB")

// readHandshakeLine reads one protocol line, terminator included.
func readHandshakeLine(br *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		part, err := br.ReadSlice('\n')
		if len(line)+len(part) > limit {
			return nil, errHandshakeTooLong
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// infoArgs returns the JSON of an INFO line, and whether the line is one.
func infoArgs(line []byte) ([]byte, bool) {
	op, args, ok := bytes.Cut(bytes.TrimSpace(line), []byte(" "))
	return args, ok && bytes.EqualFold(op, []byte("INFO"))
}

// accountBoundConn is a server connection carrying the fence. nats.go reads it under its own lock
// during the handshake and then from the one read loop it starts afterwards, so the state below
// needs no lock.
type accountBoundConn struct {
	net.Conn
	binding *accountBinding
	br      *bufio.Reader
	ready   []byte // handshake bytes nats.go may read
	// admitted: the account was checked; from here on the connection is plain.
	admitted bool
	// handshakeBy, when set, bounds the whole handshake. The dialer has spent part of it before
	// nats.go sets a deadline of its own.
	handshakeBy time.Time
	onAdmitted  func()
	// announced is what the server's first INFO said about it.
	announced serverAnnouncement
}

func (c *accountBoundConn) Read(p []byte) (int, error) {
	for len(c.ready) == 0 {
		if c.admitted {
			if c.br.Buffered() > 0 {
				return c.br.Read(p)
			}
			return c.Conn.Read(p)
		}
		if err := c.readHandshake(); err != nil {
			// nats.go drops a connection whose handshake failed without closing it.
			_ = c.Close()
			return 0, err
		}
	}
	n := copy(p, c.ready)
	c.ready = c.ready[n:]
	return n, nil
}

// readHandshake makes the next handshake line readable: at once, or for the PONG together with
// everything up to the INFO that names the account, once that account is admitted.
func (c *accountBoundConn) readHandshake() error {
	line, err := readHandshakeLine(c.br, maxHandshakeBytes)
	if err != nil {
		return err
	}
	if !bytes.EqualFold(bytes.TrimSpace(line), []byte("PONG")) {
		if args, ok := infoArgs(line); ok {
			_ = json.Unmarshal(args, &c.announced) // nats.go refuses one that does not decode
		}
		c.ready = line
		return nil
	}
	held := line
	for {
		line, err := readHandshakeLine(c.br, maxHandshakeBytes-len(held))
		if err != nil {
			return &accountUnnamedError{c.announced, fmt.Errorf("reading the account it bound the connection to: %w", err)}
		}
		held = append(held, line...)
		args, ok := infoArgs(line)
		if !ok {
			if bytes.HasPrefix(line, []byte("-ERR")) {
				return fmt.Errorf("the NATS server refused the connection before naming its account: %s", bytes.TrimSpace(line))
			}
			continue // a PING, answered by nats.go once released
		}
		var info struct {
			ConnectInfo   bool   `json:"connect_info"`
			RemoteAccount string `json:"remote_account"`
		}
		if err := json.Unmarshal(args, &info); err != nil {
			return fmt.Errorf("the NATS server's INFO does not decode: %w", err)
		}
		if !info.ConnectInfo {
			continue // a topology update that overtook the one awaited
		}
		if err := c.binding.admit(info.RemoteAccount); err != nil {
			if info.RemoteAccount == "" {
				return &accountUnnamedError{c.announced, err}
			}
			return err
		}
		c.ready, c.admitted = held, true
		if c.onAdmitted != nil {
			c.onAdmitted()
		}
		return nil
	}
}

// SetDeadline keeps the handshake inside its budget: nats.go starts a full timeout of its own
// once the dialer returns.
func (c *accountBoundConn) SetDeadline(t time.Time) error {
	if !c.admitted && !c.handshakeBy.IsZero() && t.After(c.handshakeBy) {
		t = c.handshakeBy
	}
	return c.Conn.SetDeadline(t)
}

// accountBoundInProcess hands out an embedded server's connections with the fence on them.
type accountBoundInProcess struct {
	nats.InProcessConnProvider
	binding *accountBinding
}

func (p *accountBoundInProcess) InProcessConn() (net.Conn, error) {
	conn, err := p.InProcessConnProvider.InProcessConn()
	if err != nil {
		return nil, err
	}
	return &accountBoundConn{Conn: conn, binding: p.binding, br: bufio.NewReader(conn)}, nil
}

// accountBoundDialer dials a configured or discovered NATS server and puts the fence on the
// connection. nats.go would layer TLS ABOVE the dialed connection, where the fence would see
// ciphertext, so the dialer negotiates TLS itself and says so (SkipTLSHandshake), by nats.go's
// rules: TLS when a configured URL is tls:// or the server requires it, started after the
// server's first INFO.
type accountBoundDialer struct {
	binding *accountBinding
	timeout time.Duration
	// secure: a configured URL asks for TLS, which makes every connection TLS.
	secure bool
	// roots is the trusted authorities; nil means the system's.
	roots *x509.CertPool
	// configured is every configured endpoint, host:port as nats.go's server pool keys them: the
	// cluster can advertise another server on the same address.
	configured map[string]struct{}

	mu sync.Mutex
	// names are the host names a server advertised as a bare IP may prove itself by: the
	// configured ones, and those a server was admitted under.
	names map[string]struct{}
	// lastName is the host name last admitted, sent as the TLS server name to a bare IP.
	lastName string
}

func newAccountBoundDialer(urls string, binding *accountBinding) *accountBoundDialer {
	d := &accountBoundDialer{
		binding: binding, timeout: nats.DefaultTimeout, roots: testNATSRoots,
		configured: map[string]struct{}{}, names: map[string]struct{}{},
	}
	for _, entry := range strings.Split(urls, ",") {
		entry = strings.TrimSpace(entry)
		if !strings.Contains(entry, "://") {
			entry = "nats://" + entry
		}
		u, err := url.Parse(entry)
		if err != nil || u.Hostname() == "" {
			continue // nats.Connect refuses or replaces it
		}
		d.secure = d.secure || u.Scheme == "tls"
		port := u.Port()
		if port == "" {
			port = strconv.Itoa(nats.DefaultPort)
		}
		d.configured[net.JoinHostPort(u.Hostname(), port)] = struct{}{}
		if net.ParseIP(u.Hostname()) == nil {
			d.names[u.Hostname()] = struct{}{}
		}
	}
	return d
}

// SkipTLSHandshake tells nats.go that Dial returns the plaintext side of the connection.
func (d *accountBoundDialer) SkipTLSHandshake() bool { return true }

// Dial connects to address, whose host is a name when the URL has one (SkipHostLookup), so the
// certificate can be verified against it. Each of the name's addresses is tried in random order.
func (d *accountBoundDialer) Dial(network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs := []string{host}
	if net.ParseIP(host) == nil {
		// A failed lookup leaves the name for the dial to report.
		if found, lerr := net.LookupHost(host); lerr == nil && len(found) > 0 {
			addrs = found
		}
	}
	rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	dialer := &net.Dialer{Timeout: d.timeout / time.Duration(len(addrs))}
	var raw net.Conn
	for _, addr := range addrs {
		if raw, err = dialer.Dial(network, net.JoinHostPort(addr, port)); err == nil {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	conn, err := d.handshake(raw, host, port)
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	return conn, nil
}

func (d *accountBoundDialer) handshake(raw net.Conn, host, port string) (*accountBoundConn, error) {
	c := &accountBoundConn{
		Conn: raw, binding: d.binding, br: bufio.NewReader(raw),
		handshakeBy: time.Now().Add(d.timeout),
		onAdmitted:  func() { d.admittedAs(host) },
	}
	if err := raw.SetDeadline(c.handshakeBy); err != nil {
		return nil, err
	}
	line, err := readHandshakeLine(c.br, maxHandshakeBytes)
	if err != nil {
		return nil, err
	}
	c.ready = line
	args, ok := infoArgs(line)
	if !ok {
		return c, nil // not an INFO: nats.go refuses it
	}
	var info struct {
		serverAnnouncement
		TLSRequired  bool `json:"tls_required"`
		TLSAvailable bool `json:"tls_available"`
	}
	if err := json.Unmarshal(args, &info); err != nil {
		return nil, fmt.Errorf("the NATS server's INFO does not decode: %w", err)
	}
	c.announced = info.serverAnnouncement
	if !info.TLSRequired && (!d.secure || !info.TLSAvailable) {
		return c, nil // nats.go refuses a server that offers no TLS when a URL asks for it
	}
	// This INFO is not authenticated, so nats.go must not learn servers from it. The one after
	// the PONG comes inside TLS and names them.
	if c.ready, err = withoutConnectURLs(args); err != nil {
		return nil, err
	}
	tc := tls.Client(raw, d.tlsConfig(host, port))
	if err := tc.Handshake(); err != nil {
		return nil, fmt.Errorf("%w: %w", nats.ErrTLS, err)
	}
	// A new reader: bytes the peer sent ahead of the handshake are not the server's.
	c.Conn, c.br = tc, bufio.NewReader(tc)
	return c, nil
}

func withoutConnectURLs(args []byte) ([]byte, error) {
	var info map[string]json.RawMessage
	if err := json.Unmarshal(args, &info); err != nil {
		return nil, fmt.Errorf("the NATS server's INFO does not decode: %w", err)
	}
	delete(info, "connect_urls")
	delete(info, "ws_connect_urls")
	b, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "INFO %s\r\n", b), nil
}

func (d *accountBoundDialer) admittedAs(host string) {
	if net.ParseIP(host) != nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.names[host] = struct{}{}
	d.lastName = host
}

// tlsConfig verifies the server as host. A bare IP the cluster advertised is the exception
// nats.go makes too: such a certificate usually names the cluster's host name. nats.go verifies
// it against the name of the server that advertised it, which a dialer cannot see, so any of the
// names in d.names is accepted. That set holds every name nats.go would have used, and only
// names the operator configured or a verified server was reached by.
func (d *accountBoundDialer) tlsConfig(host, port string) *tls.Config {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: d.roots, ServerName: host}
	if _, configured := d.configured[net.JoinHostPort(host, port)]; configured || net.ParseIP(host) == nil {
		return cfg
	}
	d.mu.Lock()
	names := []string{host}
	for name := range d.names {
		names = append(names, name)
	}
	if d.lastName != "" {
		cfg.ServerName = d.lastName
	}
	d.mu.Unlock()
	// The chain and the name are verified in VerifyConnection instead, which runs on every
	// handshake, resumed ones included.
	cfg.InsecureSkipVerify = true // #nosec G402 -- verified by verifyAsOneOf
	cfg.VerifyConnection = func(cs tls.ConnectionState) error { return verifyAsOneOf(cs, d.roots, names) }
	return cfg
}

// verifyAsOneOf verifies the peer's chain, and its certificate for at least one of names.
func verifyAsOneOf(cs tls.ConnectionState, roots *x509.CertPool, names []string) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("the NATS server presented no certificate")
	}
	leaf := cs.PeerCertificates[0]
	inter := x509.NewCertPool()
	for _, cert := range cs.PeerCertificates[1:] {
		inter.AddCert(cert)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter}); err != nil {
		return err
	}
	var err error
	for _, name := range names {
		if err = leaf.VerifyHostname(name); err == nil {
			return nil
		}
	}
	return err
}
