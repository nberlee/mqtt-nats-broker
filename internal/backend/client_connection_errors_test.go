package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/nberlee/mqtt-nats-broker/internal/config"
	"github.com/nberlee/mqtt-nats-broker/internal/operational"
)

// lockedBuffer is a log sink the async error callbacks write while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// records returns every JSON record logged for clientID.
func (b *lockedBuffer) records(t *testing.T, clientID string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("a log line is not JSON: %q: %v", line, err)
		}
		if rec["client_id"] == clientID {
			out = append(out, rec)
		}
	}
	return out
}

// closeAndSettle closes nc and returns once its closed callback ran. nats.go dispatches the
// async callbacks of one connection in order on one goroutine, so every error callback queued
// before the close has run by then and the log is complete for that connection.
func closeAndSettle(t *testing.T, nc *nats.Conn) {
	t.Helper()
	closed := make(chan struct{})
	nc.SetClosedHandler(func(*nats.Conn) { close(closed) })
	nc.Close()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the per-client connection's closed callback never ran")
	}
}

// TestClientConnectionErrorsAreStructuredRecords is issue #191's first defect: a per-client
// connection had no error handler, so nats.go printed every asynchronous error as plain
// text on stderr, outside the JSON stream. A slow consumer dropping messages is the frozen
// WARN record; a permission violation is a DEBUG record and never that WARN one, because a
// client can provoke one per operation.
func TestClientConnectionErrorsAreStructuredRecords(t *testing.T) {
	opts := &natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		Users: []*natsserver.User{
			{Username: "svc", Password: "svcpw"},
			{Username: "alice", Password: "alicepw", Permissions: &natsserver.Permissions{
				Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}, Deny: []string{"secret.>"}},
			}},
		},
	}
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats server not ready")
	}
	t.Cleanup(srv.Shutdown)

	logs := &lockedBuffer{}
	cfg := config.Default()
	cfg.NATSURLs = srv.ClientURL()
	cfg.NATSUser, cfg.NATSPass = "svc", "svcpw"
	be, err := Connect(context.Background(), cfg, nil,
		slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer be.Close()

	t.Run("slow consumer", func(t *testing.T) {
		nc, err := be.DialClient("slow-client", "alice", "alicepw")
		if err != nil {
			t.Fatalf("DialClient: %v", err)
		}
		gate := make(chan struct{})
		defer close(gate)
		sub, err := nc.Subscribe("slow.x", func(*nats.Msg) { <-gate })
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.SetPendingLimits(1, -1); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if err := be.Conn().Publish("slow.x", []byte("x")); err != nil {
				t.Fatal(err)
			}
		}
		if err := be.Conn().Flush(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			if n, _ := sub.Dropped(); n > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the subscription never dropped a message")
			}
			time.Sleep(10 * time.Millisecond)
		}
		// nats.go counts the drop before it queues the error callback, so a close right
		// now could overtake it. The read loop queues that callback before it reads this
		// flush's PONG, so once the flush returns the callback is queued ahead of the close.
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		closeAndSettle(t, nc)

		var warn int
		for _, rec := range logs.records(t, "slow-client") {
			if rec["msg"] == operational.ClientConnectionError.Msg {
				warn++
				if rec["level"] != "WARN" || !strings.Contains(rec["err"].(string), "slow consumer") ||
					!strings.Contains(rec["err"].(string), `"slow.x"`) {
					t.Errorf("slow-consumer record = %v", rec)
				}
			}
		}
		if warn == 0 {
			t.Fatalf("no %q record for a slow consumer; records: %v",
				operational.ClientConnectionError.Msg, logs.records(t, "slow-client"))
		}
	})

	t.Run("permission violation", func(t *testing.T) {
		nc, err := be.DialClient("denied-client", "alice", "alicepw")
		if err != nil {
			t.Fatalf("DialClient: %v", err)
		}
		if _, err := nc.SubscribeSync("secret.x"); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		closeAndSettle(t, nc)

		var debug int
		for _, rec := range logs.records(t, "denied-client") {
			switch rec["msg"] {
			case clientPermissionViolation:
				debug++
				if rec["level"] != "DEBUG" || !strings.Contains(rec["err"].(string), `"secret.x"`) {
					t.Errorf("permission-violation record = %v", rec)
				}
			case operational.ClientConnectionError.Msg:
				t.Errorf("a permission violation was logged as the alertable %q record: %v",
					operational.ClientConnectionError.Msg, rec)
			}
		}
		if debug != 1 {
			t.Fatalf("want one %q record, got %d; records: %v",
				clientPermissionViolation, debug, logs.records(t, "denied-client"))
		}
	})
}
