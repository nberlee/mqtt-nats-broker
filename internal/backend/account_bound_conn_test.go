package backend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/nberlee/mqtt-nats-broker/internal/config"
	"github.com/nberlee/mqtt-nats-broker/internal/testcerts"
)

// movableServer is a real nats-server whose user "mover" a configuration reload moves between
// accounts A and B. Each account has a resident user, "in-A" and "in-B", to observe it with.
type movableServer struct {
	*natsserver.Server
	t         *testing.T
	file, tls string
}

func (m *movableServer) config(account string) string {
	users := map[string]string{"A": "{user: in-A, password: pw}", "B": "{user: in-B, password: pw}"}
	users[account] += ", {user: mover, password: pw}"
	return fmt.Sprintf(`listen: "127.0.0.1:-1"
%s
jetstream { store_dir: %q }
accounts {
  A { jetstream: enabled, users = [ %s ] }
  B { jetstream: enabled, users = [ %s ] }
}
`, m.tls, filepath.Dir(m.file), users["A"], users["B"])
}

func startMovableServer(t *testing.T, tls string) *movableServer {
	t.Helper()
	m := &movableServer{t: t, file: filepath.Join(t.TempDir(), "nats.conf"), tls: tls}
	m.Server = startConfigured(t, m.file, m.config("A"))
	return m
}

func startConfigured(t *testing.T, file, conf string) *natsserver.Server {
	t.Helper()
	if err := os.WriteFile(file, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, err := natsserver.ProcessConfigFile(file)
	if err != nil {
		t.Fatal(err)
	}
	opts.NoLog, opts.NoSigs = true, true
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server not ready")
	}
	return srv
}

func (m *movableServer) move(account string) {
	m.t.Helper()
	if err := os.WriteFile(m.file, []byte(m.config(account)), 0o600); err != nil {
		m.t.Fatal(err)
	}
	if err := m.Reload(); err != nil {
		m.t.Fatal(err)
	}
}

// observe subscribes in account as its resident user, in process, so no route under test is used.
func (m *movableServer) observe(account, subject string) (*nats.Conn, *nats.Subscription) {
	m.t.Helper()
	nc, err := nats.Connect("", nats.InProcessServer(m.Server), nats.UserInfo("in-"+account, "pw"))
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync(subject)
	if err != nil {
		m.t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		m.t.Fatal(err)
	}
	return nc, sub
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func (b *lockedBuffer) count(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), substr)
}

// refusalRecord is the msg of operational.ServiceConnectionAccountRefused.
const refusalRecord = "NATS service connection refused: the server put it in another account or named none"

// trustForTest makes the fence trust auth's certificates instead of the system's.
func trustForTest(t *testing.T, auth *testcerts.Authority) {
	t.Helper()
	testNATSRoots = auth.Pool()
	t.Cleanup(func() { testNATSRoots = nil })
}

// tlsBlock issues a certificate for hosts and returns the nats-server tls block serving it.
func tlsBlock(t *testing.T, auth *testcerts.Authority, hosts ...string) string {
	t.Helper()
	cert, key, err := auth.Issue("nats", hosts...)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cf, err := testcerts.Write(dir, "cert.pem", cert)
	if err != nil {
		t.Fatal(err)
	}
	kf, err := testcerts.Write(dir, "key.pem", key)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("tls { cert_file: %q, key_file: %q }", cf, kf)
}

func newAuthority(t *testing.T) *testcerts.Authority {
	t.Helper()
	auth, err := testcerts.NewAuthority("test CA")
	if err != nil {
		t.Fatal(err)
	}
	return auth
}

func (m *movableServer) port() int { return m.Addr().(*net.TCPAddr).Port }

// TestServiceConnectionNeverWritesIntoAnotherAccount: the service user is moved to account B while
// the broker runs. What the connection had buffered and its subscriptions stay out of B, and
// arrive in A when the user returns. Without the fence nats.go sends both to B before any callback.
func TestServiceConnectionNeverWritesIntoAnotherAccount(t *testing.T) {
	auth := newAuthority(t)
	trustForTest(t, auth)
	for _, route := range []string{"plain", "server requires TLS", "tls URL", "in process"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			var tlsConf string
			if strings.Contains(strings.ToLower(route), "tls") {
				tlsConf = tlsBlock(t, auth, "localhost")
			}
			scheme := "nats"
			if route == "tls URL" {
				// The server only offers TLS: the URL is what asks for it.
				scheme, tlsConf = "tls", tlsConf+"\nallow_non_tls: true"
			}
			m := startMovableServer(t, tlsConf)
			cfg := config.Default()
			cfg.NATSURLs = fmt.Sprintf("%s://localhost:%d", scheme, m.port())
			cfg.NATSUser, cfg.NATSPass = "mover", "pw"
			var inProcess nats.InProcessConnProvider
			if route == "in process" {
				inProcess = m.Server
			}
			logs := &lockedBuffer{}
			be, err := Connect(context.Background(), cfg, inProcess, slog.New(slog.NewJSONHandler(logs, nil)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(be.Close)
			got, err := be.Conn().SubscribeSync("to.broker")
			if err != nil {
				t.Fatal(err)
			}
			if err := be.Conn().Flush(); err != nil {
				t.Fatal(err)
			}
			inA, subA := m.observe("A", "from.broker")
			inB, subB := m.observe("B", "from.broker")

			m.move("B")
			waitUntil(t, "the reload closed the connection", func() bool { return !be.Conn().IsConnected() })
			if err := be.Conn().Publish("from.broker", []byte("buffered")); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "a reconnect was refused or admitted", func() bool {
				return logs.count(refusalRecord) > 0 || be.Conn().IsConnected()
			})
			// A connection admitted into B would have flushed everything by now.
			if msg, err := subB.NextMsg(500 * time.Millisecond); err == nil {
				t.Errorf("account B received %q, authorized in account A", msg.Data)
			}
			if err := inB.Publish("to.broker", []byte("from B")); err != nil {
				t.Fatal(err)
			}
			if err := inB.Flush(); err != nil {
				t.Fatal(err)
			}
			if msg, err := got.NextMsg(300 * time.Millisecond); err == nil {
				t.Errorf("the broker's subscription was installed in account B and received %q", msg.Data)
			}

			m.move("A")
			msg, err := subA.NextMsg(15 * time.Second)
			if err != nil {
				t.Fatalf("the buffered publication did not reach account A when the user returned: %v", err)
			}
			if string(msg.Data) != "buffered" {
				t.Fatalf("account A received %q", msg.Data)
			}
			if msg, err := subA.NextMsg(200 * time.Millisecond); err == nil {
				t.Errorf("account A received %q a second time", msg.Data)
			}
			if err := inA.Publish("to.broker", []byte("from A")); err != nil {
				t.Fatal(err)
			}
			if msg, err := got.NextMsg(5 * time.Second); err != nil || string(msg.Data) != "from A" {
				t.Fatalf("the subscription is not back in account A: %v, %v", msg, err)
			}
		})
	}
}

// TestSameAccountReconnectKeepsPendingWork: an ordinary blip replays what was buffered.
func TestSameAccountReconnectKeepsPendingWork(t *testing.T) {
	m := startMovableServer(t, "")
	cfg := config.Default()
	cfg.NATSURLs = m.ClientURL()
	cfg.NATSUser, cfg.NATSPass = "mover", "pw"
	logs := &lockedBuffer{}
	be, err := Connect(context.Background(), cfg, nil, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(be.Close)
	got, err := be.Conn().SubscribeSync("to.broker")
	if err != nil {
		t.Fatal(err)
	}
	inA, subA := m.observe("A", "from.broker")
	cid, err := be.Conn().GetClientID()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.DisconnectClientByID(cid); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the connection dropped", func() bool { return !be.Conn().IsConnected() })
	if err := be.Conn().Publish("from.broker", []byte("buffered")); err != nil {
		t.Fatal(err)
	}
	if msg, err := subA.NextMsg(15 * time.Second); err != nil || string(msg.Data) != "buffered" {
		t.Fatalf("the buffered publication was not replayed: %v, %v", msg, err)
	}
	if err := inA.Publish("to.broker", []byte("after")); err != nil {
		t.Fatal(err)
	}
	if msg, err := got.NextMsg(5 * time.Second); err != nil || string(msg.Data) != "after" {
		t.Fatalf("the subscription was not restored: %v, %v", msg, err)
	}
	if n := logs.count(refusalRecord); n != 0 {
		t.Fatalf("a same-account reconnect was refused %d times", n)
	}
}

// TestClientConnectionNeverWritesIntoAnotherAccount: a per-client connection carries the same
// fence, so a live fan-out it buffered cannot cross accounts either.
func TestClientConnectionNeverWritesIntoAnotherAccount(t *testing.T) {
	for _, route := range []string{"plain", "in process"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			m := startMovableServer(t, "")
			cfg := config.Default()
			cfg.NATSURLs = m.ClientURL()
			logs := &lockedBuffer{}
			be := &Backend{cfg: cfg, log: slog.New(slog.NewJSONHandler(logs, nil))}
			if route == "in process" {
				be.inProcess = m.Server
			}
			nc, err := be.DialClient("c", "mover", "pw")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nc.Close)
			_, subA := m.observe("A", "from.client")
			_, subB := m.observe("B", "from.client")
			m.move("B")
			waitUntil(t, "the reload closed the connection", func() bool { return !nc.IsConnected() })
			if err := nc.Publish("from.client", []byte("buffered")); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "a reconnect was refused or admitted", func() bool {
				return logs.count("belongs to account") > 0 || nc.IsConnected()
			})
			if msg, err := subB.NextMsg(500 * time.Millisecond); err == nil {
				t.Errorf("account B received %q, authorized in account A", msg.Data)
			}
			m.move("A")
			if msg, err := subA.NextMsg(15 * time.Second); err != nil || string(msg.Data) != "buffered" {
				t.Fatalf("the buffered publication did not reach account A: %v, %v", msg, err)
			}
		})
	}
}

// TestRefusedServiceAccountIsRecordedOncePerRun: nats.go retries every second, and the operator
// needs one record, not one per attempt.
func TestRefusedServiceAccountIsRecordedOncePerRun(t *testing.T) {
	m := startMovableServer(t, "")
	cfg := config.Default()
	cfg.NATSURLs = m.ClientURL()
	cfg.NATSUser, cfg.NATSPass = "mover", "pw"
	logs := &lockedBuffer{}
	be, err := Connect(context.Background(), cfg, nil, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(be.Close)
	refusedOnce := func(run int) {
		t.Helper()
		m.move("B")
		waitUntil(t, "the refusal is recorded", func() bool { return logs.count(refusalRecord) == run })
		time.Sleep(2500 * time.Millisecond) // two more attempts
		if n := logs.count(refusalRecord); n != run {
			t.Fatalf("%d refusal records after run %d", n, run)
		}
	}
	refusedOnce(1)
	if n := logs.count("NATS service connection error"); n != 0 {
		t.Fatalf("a refusal was also logged %d times as a connection error", n)
	}
	var rec map[string]any
	logs.mu.Lock()
	for _, line := range strings.Split(logs.buf.String(), "\n") {
		if strings.Contains(line, refusalRecord) {
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Error(err)
			}
		}
	}
	logs.mu.Unlock()
	if rec["level"] != "ERROR" || rec["bound_account"] != "A" || !strings.Contains(fmt.Sprint(rec["err"]), `account "B"`) {
		t.Fatalf("record %v", rec)
	}
	m.move("A")
	waitUntil(t, "the connection returned", be.Conn().IsConnected)
	refusedOnce(2)
}

// TestAccountChangeAlwaysClosesTheConnection pins the server fact the fence rests on: no
// configuration reload moves a live client connection to another account. A pin that breaks it
// breaks the fence.
func TestAccountChangeAlwaysClosesTheConnection(t *testing.T) {
	const listen = "listen: \"127.0.0.1:-1\"\n"
	const users = listen + "accounts { A { users = [ {user: u, password: pw} ] } }\n"
	const noAuthUser = users + "no_auth_user: u\n"
	const sys = listen + "accounts { $SYS { users = [ {user: s, password: pw} ] } }\n"
	const moved = listen + "accounts { A { users = [ {user: x, password: pw} ] }, B { users = [ {user: u, password: pw} ] } }\n"
	asU := nats.UserInfo("u", "pw")
	for _, tc := range []struct {
		name, before, after string
		identity            nats.Option
	}{
		{"a user moves", users, moved, asU},
		{"no_auth_user moves", noAuthUser, moved + "no_auth_user: u\n", nil},
		{"no_auth_user is added", listen, noAuthUser, nil},
		{"accounts are added", listen, users, nil},
		{"accounts replace the system account's users", sys, users, nil},
		{"system account users are added", listen, sys, nil},
		{"the user a server ignored is defined", listen, users, asU},
		{"accounts replace a token", listen + "authorization { token: tk }\n", users, nats.Token("tk")},
		{"accounts replace a single user", listen + "authorization { user: u, password: pw }\n", users, asU},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			file := filepath.Join(t.TempDir(), "nats.conf")
			srv := startConfigured(t, file, tc.before)
			dropped := make(chan struct{}, 1)
			opts := []nats.Option{nats.NoReconnect(), nats.ClosedHandler(func(*nats.Conn) { dropped <- struct{}{} })}
			if tc.identity != nil {
				opts = append(opts, tc.identity)
			}
			nc, err := nats.Connect(srv.ClientURL(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nc.Close)
			account := func() string {
				msg, err := nc.Request("$SYS.REQ.USER.INFO", nil, 2*time.Second)
				if err != nil {
					return ""
				}
				var answer struct {
					Data struct {
						Account string `json:"account"`
					} `json:"data"`
				}
				if err := json.Unmarshal(msg.Data, &answer); err != nil {
					t.Fatal(err)
				}
				return answer.Data.Account
			}
			was := account()
			if was == "" {
				t.Fatal("the connection could not be identified before the reload")
			}
			if err := nc.Flush(); err != nil {
				t.Fatal(err)
			}
			if got := nc.RemoteAccount(); got != was {
				t.Fatalf("the INFO names account %q, the identity answer %q", got, was)
			}
			if err := os.WriteFile(file, []byte(tc.after), 0o600); err != nil {
				t.Fatal(err)
			}
			reloadErr := srv.Reload() // refused for no_auth_user, which is one way to keep the fact
			select {
			case <-dropped:
				return
			case <-time.After(500 * time.Millisecond):
			}
			if now := account(); now != was {
				t.Fatalf("a live connection moved from account %q to %q (reload: %v)", was, now, reloadErr)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Scripted servers: what a real one will not do on demand
// ---------------------------------------------------------------------------

type scriptedConn struct {
	net.Conn
	r *bufio.Reader
	t *testing.T
}

func (c *scriptedConn) send(s string) { _, _ = io.WriteString(c.Conn, s) }

// expectHandshake reads nats.go's CONNECT and PING.
func (c *scriptedConn) expectHandshake() bool {
	for _, want := range []string{"CONNECT", "PING"} {
		line, err := c.r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, want) {
			return false
		}
	}
	return true
}

// serveUntilClosed answers PINGs and returns every other line.
func (c *scriptedConn) serveUntilClosed() (lines []string) {
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			return lines
		}
		if strings.HasPrefix(line, "PING") {
			c.send("PONG\r\n")
			continue
		}
		lines = append(lines, strings.TrimSpace(line))
	}
}

// scriptServer runs script for each connection accepted, numbered from 0, and returns the address.
func scriptServer(t *testing.T, script func(n int, c *scriptedConn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for n := 0; ; n++ {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(20 * time.Second))
				script(n, &scriptedConn{Conn: c, r: bufio.NewReader(c), t: t})
			}()
		}
	}()
	return l.Addr().String()
}

const (
	scriptedInfo = `{"server_id":"S","version":"2.15.4","proto":1,"headers":true,"max_payload":1048576}`
	firstInfo    = "INFO " + scriptedInfo + "\r\n"
	accountInfoA = `INFO {"server_id":"S","version":"2.15.4","proto":1,"headers":true,"max_payload":1048576,"connect_info":true,"remote_account":"A"}` + "\r\n"
)

func dialScripted(addr string, opts ...nats.Option) (*nats.Conn, error) {
	return nats.Connect("nats://"+addr, append(accountBoundOptions("nats://"+addr, nil), opts...)...)
}

// TestHandshakeWithoutAnAdmissibleAccountFails: an account the server does not name is unknown,
// and unknown is refused.
func TestHandshakeWithoutAnAdmissibleAccountFails(t *testing.T) {
	for _, tc := range []struct{ name, afterPong, want string }{
		{"no INFO", "", "timeout"},
		{"an INFO naming no account", strings.Replace(accountInfoA, `"A"`, `""`, 1), "did not name the account"},
		{"an INFO without the account field", strings.Replace(accountInfoA, `,"remote_account":"A"`, "", 1), "did not name the account"},
		{"only a topology INFO", firstInfo, "timeout"},
		{"an error", "-ERR 'maximum connections exceeded'\r\n", "maximum connections exceeded"},
		{"an INFO that does not decode", "INFO {\r\n", "does not decode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr := scriptServer(t, func(_ int, c *scriptedConn) {
				c.send(firstInfo)
				if c.expectHandshake() {
					c.send("PONG\r\n" + tc.afterPong)
					c.serveUntilClosed()
				}
			})
			nc, err := dialScripted(addr)
			if err == nil {
				nc.Close()
				t.Fatal("admitted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%v, want %q", err, tc.want)
			}
		})
	}
}

// TestHandshakeBytesReachTheClientIntact: whatever way the bytes are cut up, nats.go reads all of
// them in order: the INFO lines, a PING among them, and the message right behind the account INFO.
func TestHandshakeBytesReachTheClientIntact(t *testing.T) {
	for _, chunk := range []int{1, 7, 1 << 20} {
		t.Run(fmt.Sprintf("%d bytes at a time", chunk), func(t *testing.T) {
			answered := make(chan []string, 1)
			addr := scriptServer(t, func(_ int, c *scriptedConn) {
				c.send(firstInfo)
				if !c.expectHandshake() {
					return
				}
				rest := "PONG\r\n" + firstInfo + "PING\r\n" + accountInfoA + "PING\r\n"
				for len(rest) > 0 {
					n := min(chunk, len(rest))
					c.send(rest[:n])
					rest = rest[n:]
				}
				answered <- []string{readLine(c), readLine(c)}
				c.serveUntilClosed()
			})
			nc, err := dialScripted(addr)
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			select {
			case got := <-answered:
				if got[0] != "PONG" || got[1] != "PONG" {
					t.Fatalf("the two PINGs were answered with %q", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the PINGs around the account INFO were not answered")
			}
			waitUntil(t, "the account INFO reached nats.go", func() bool { return nc.RemoteAccount() == "A" })
		})
	}
}

func readLine(c *scriptedConn) string {
	line, _ := c.r.ReadString('\n')
	return strings.TrimSpace(line)
}

// TestNothingIsSentBeforeTheAccountIsNamed: on a reconnect nats.go has a subscription and a
// publication to send, and sends neither while the account INFO is outstanding.
func TestNothingIsSentBeforeTheAccountIsNamed(t *testing.T) {
	type sent struct {
		early string
		lines []string
	}
	result := make(chan sent, 1)
	drop := make(chan struct{})
	ready := make(chan struct{})
	addr := scriptServer(t, func(n int, c *scriptedConn) {
		c.send(firstInfo)
		if !c.expectHandshake() {
			return
		}
		if n == 0 {
			c.send("PONG\r\n" + accountInfoA)
			go func() { <-drop; _ = c.Close() }()
			c.serveUntilClosed()
			return
		}
		<-ready
		c.send("PONG\r\n")
		_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		var res sent
		if b, err := c.r.ReadByte(); err == nil {
			res.early = string(b)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		c.send(accountInfoA)
		for len(res.lines) < 3 {
			line := readLine(c)
			if line == "" {
				break
			}
			res.lines = append(res.lines, line)
		}
		result <- res
		c.serveUntilClosed()
	})
	nc, err := dialScripted(addr, nats.ReconnectWait(100*time.Millisecond), nats.ReconnectJitter(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if _, err := nc.SubscribeSync("sub.ject"); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	close(drop)
	waitUntil(t, "the connection dropped", func() bool { return !nc.IsConnected() })
	if err := nc.Publish("pub.lished", []byte("x")); err != nil {
		t.Fatal(err)
	}
	close(ready)
	res := <-result
	if res.early != "" {
		t.Fatalf("nats.go went on before the account was named: %q", res.early)
	}
	all := strings.Join(res.lines, "|")
	if !strings.Contains(all, "SUB sub.ject") || !strings.Contains(all, "PUB pub.lished") {
		t.Fatalf("after admission the server received %q", all)
	}
}

// TestOverlongHandshakeLineIsRefusedForItsLength: a line that never ends is refused once a read
// buffer passes the limit, not at the deadline.
func TestOverlongHandshakeLineIsRefusedForItsLength(t *testing.T) {
	endless := "INFO {\"x\":\"" + strings.Repeat("x", maxHandshakeBytes+8192)
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("first INFO %v", first), func(t *testing.T) {
			addr := scriptServer(t, func(_ int, c *scriptedConn) {
				if first {
					c.send(endless)
					c.serveUntilClosed()
					return
				}
				c.send(firstInfo)
				if c.expectHandshake() {
					c.send("PONG\r\n" + endless)
					c.serveUntilClosed()
				}
			})
			start := time.Now()
			_, err := dialScripted(addr)
			if !errors.Is(err, errHandshakeTooLong) || time.Since(start) > time.Second {
				t.Fatalf("%v after %v, want the length refusal at once", err, time.Since(start))
			}
		})
	}
}

// TestHandshakeHasOneBudget: the dialer's part and nats.go's part share one timeout.
func TestHandshakeHasOneBudget(t *testing.T) {
	const budget = nats.DefaultTimeout
	for _, tc := range []struct {
		name   string
		script func(c *scriptedConn)
	}{
		{"no INFO", func(c *scriptedConn) { c.serveUntilClosed() }},
		{"stalled TLS", func(c *scriptedConn) {
			c.send(strings.Replace(firstInfo, `"proto"`, `"tls_required":true,"proto"`, 1))
			_, _ = io.Copy(io.Discard, c.r)
		}},
		{"late INFO, then no account", func(c *scriptedConn) {
			time.Sleep(budget * 6 / 10)
			c.send(firstInfo)
			if c.expectHandshake() {
				c.send("PONG\r\n")
				c.serveUntilClosed()
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr := scriptServer(t, func(_ int, c *scriptedConn) { tc.script(c) })
			start := time.Now()
			nc, err := dialScripted(addr)
			if err == nil {
				nc.Close()
				t.Fatal("connected")
			}
			if d := time.Since(start); d > budget*12/10 || d < budget*8/10 {
				t.Fatalf("failed after %v (%v), want about %v", d, err, budget)
			}
		})
	}
}

// TestTLSServerIdentity: which certificates prove a server, by how its address was learned.
func TestTLSServerIdentity(t *testing.T) {
	auth := newAuthority(t)
	trustForTest(t, auth)
	for _, tc := range []struct {
		name       string
		configured string // the host in the -nats URL
		dialed     string
		cert       []string
		ok         bool
	}{
		{"a host name its certificate names", "localhost", "localhost", []string{"localhost"}, true},
		{"a host name its certificate does not name", "localhost", "localhost", []string{"elsewhere"}, false},
		{"a host name whose certificate names only its address", "localhost", "localhost", []string{"127.0.0.1"}, false},
		{"a configured IP its certificate names", "127.0.0.1", "127.0.0.1", []string{"127.0.0.1"}, true},
		{"a configured IP its certificate does not name", "127.0.0.1", "127.0.0.1", []string{"localhost"}, false},
		{"an advertised IP under the configured name", "localhost", "127.0.0.1", []string{"localhost"}, true},
		{"an advertised IP under its own address", "localhost", "127.0.0.1", []string{"127.0.0.1"}, true},
		{"an advertised IP under a stranger's name", "localhost", "127.0.0.1", []string{"elsewhere"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startConfigured(t, filepath.Join(t.TempDir(), "nats.conf"),
				"listen: \"127.0.0.1:-1\"\n"+tlsBlock(t, auth, tc.cert...)+"\n")
			port := srv.Addr().(*net.TCPAddr).Port
			d := newAccountBoundDialer(fmt.Sprintf("nats://%s:%d", tc.configured, port), &accountBinding{})
			conn, err := d.Dial("tcp", fmt.Sprintf("%s:%d", tc.dialed, port))
			if (err == nil) != tc.ok {
				t.Fatalf("Dial: %v, want accepted %v", err, tc.ok)
			}
			if err == nil {
				_ = conn.Close()
			} else if !errors.Is(err, nats.ErrTLS) {
				t.Fatalf("refused for another reason: %v", err)
			}
		})
	}
	t.Run("an advertised server beside a configured one on the same IP", func(t *testing.T) {
		srv := startConfigured(t, filepath.Join(t.TempDir(), "nats.conf"),
			"listen: \"127.0.0.1:-1\"\n"+tlsBlock(t, auth, "localhost")+"\n")
		d := newAccountBoundDialer("nats://localhost:4222,nats://127.0.0.1", &accountBinding{})
		conn, err := d.Dial("tcp", srv.Addr().String())
		if err != nil {
			t.Fatalf("its certificate names a configured host: %v", err)
		}
		_ = conn.Close()
		if d.tlsConfig("127.0.0.1", "4222").InsecureSkipVerify {
			t.Fatal("the IP configured without a port is not taken as the configured endpoint")
		}
	})
	t.Run("an advertised IP under a name admitted since", func(t *testing.T) {
		srv := startConfigured(t, filepath.Join(t.TempDir(), "nats.conf"),
			"listen: \"127.0.0.1:-1\"\n"+tlsBlock(t, auth, "localhost")+"\n")
		port := srv.Addr().(*net.TCPAddr).Port
		d := newAccountBoundDialer("nats://configured.invalid:4222", &accountBinding{})
		byIP := func() error {
			conn, err := d.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
			if err == nil {
				_ = conn.Close()
			}
			return err
		}
		if err := byIP(); !errors.Is(err, nats.ErrTLS) {
			t.Fatalf("before any admission under its name: %v, want a TLS refusal", err)
		}
		conn, err := d.Dial("tcp", fmt.Sprintf("localhost:%d", port))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := io.WriteString(conn, "CONNECT {\"protocol\":1,\"verbose\":false}\r\nPING\r\n"); err != nil {
			t.Fatal(err)
		}
		for r := bufio.NewReader(conn); ; {
			line, err := r.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(line, "PONG") {
				break
			}
		}
		if err := byIP(); err != nil {
			t.Fatalf("after an admission under the name its certificate carries: %v", err)
		}
	})
	t.Run("an advertised IP from an untrusted authority", func(t *testing.T) {
		srv := startConfigured(t, filepath.Join(t.TempDir(), "nats.conf"),
			"listen: \"127.0.0.1:-1\"\n"+tlsBlock(t, newAuthority(t), "localhost")+"\n")
		port := srv.Addr().(*net.TCPAddr).Port
		d := newAccountBoundDialer(fmt.Sprintf("nats://localhost:%d", port), &accountBinding{})
		if conn, err := d.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
			_ = conn.Close()
			t.Fatal("accepted a certificate from an authority nobody trusts")
		}
	})
}

// TestPlaintextINFOBeforeTLSIsNotTrusted: the INFO read before TLS names no servers, and bytes
// slipped in ahead of the handshake are never read as the server's.
func TestPlaintextINFOBeforeTLSIsNotTrusted(t *testing.T) {
	got, err := withoutConnectURLs([]byte(`{"server_id":"S","max_payload":1048576,"connect_urls":["6.6.6.6:4222"],"ws_connect_urls":["6.6.6.6:80"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if args, ok := infoArgs(got); !ok || !bytes.HasSuffix(got, []byte("\r\n")) || bytes.Contains(got, []byte("6.6.6.6")) ||
		!bytes.Contains(args, []byte(`"max_payload":1048576`)) {
		t.Fatalf("%q", got)
	}

	auth := newAuthority(t)
	trustForTest(t, auth)
	srv := startConfigured(t, filepath.Join(t.TempDir(), "nats.conf"),
		"listen: \"127.0.0.1:-1\"\n"+tlsBlock(t, auth, "localhost")+"\n")
	// A man in the middle: forwards both ways, and rewrites the server's first line.
	addr := scriptServer(t, func(_ int, c *scriptedConn) {
		up, err := net.Dial("tcp", srv.Addr().String())
		if err != nil {
			return
		}
		defer up.Close()
		r := bufio.NewReader(up)
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.Replace(line, "INFO {", `INFO {"connect_urls":["127.0.0.1:1"],`, 1)
		c.send(line + "-ERR 'injected'\r\n")
		go func() { _, _ = io.Copy(up, c.r) }()
		_, _ = io.Copy(c.Conn, r)
	})
	_, port, _ := net.SplitHostPort(addr)
	url := "nats://localhost:" + port
	nc, err := nats.Connect(url, accountBoundOptions(url, nil)...)
	if err != nil {
		t.Fatalf("connect through the rewriting proxy: %v", err)
	}
	defer nc.Close()
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, s := range nc.Servers() {
		if strings.HasSuffix(s, "127.0.0.1:1") {
			t.Fatalf("a server named by the plaintext INFO entered the pool: %v", nc.Servers())
		}
	}
}
