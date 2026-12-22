package main

import (
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// TestBrokerNeverServesOutOfAnotherAccount: with auth passthrough off nothing above the transport
// knows an account at all. When the service user is moved, the broker writes nothing into the other
// account, answers 503, says why, and serves again once the user is back.
func TestBrokerNeverServesOutOfAnotherAccount(t *testing.T) {
	store := jetStreamBlock(t.TempDir())
	conf := func(account string) string {
		users := map[string]string{"A": "{user: in-A, password: pw}", "B": "{user: in-B, password: pw}"}
		users[account] += ", {user: svc, password: pw}"
		return fmt.Sprintf("listen: \"127.0.0.1:-1\"\n%s\naccounts {\n  A { jetstream: enabled, users = [ %s ] }\n  B { jetstream: enabled, users = [ %s ] }\n}\n",
			store, users["A"], users["B"])
	}
	file := writeConf(t, conf("A"))
	opts, err := server.ProcessConfigFile(file)
	if err != nil {
		t.Fatal(err)
	}
	opts.NoSigs = true
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	t.Cleanup(srv.Shutdown)
	if !srv.ReadyForConnections(30 * time.Second) {
		t.Fatal("server not ready")
	}
	move := func(account string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(conf(account)), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := srv.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	p := startBrokerProcess(t, []string{"MQTTNB_NATS_USER=svc", "MQTTNB_NATS_PASS=pw"}, "-nats", srv.ClientURL(), "-auth-passthrough=false")
	p.waitReadyz(t, 60*time.Second, http.StatusOK, "ready")
	client, _, err := v5Connect(t, p.mqttAddr, "stays", "", "", func(paho.PublishReceived) (bool, error) { return true, nil })
	if err != nil {
		t.Fatal(err)
	}
	inB, err := nats.Connect("", nats.InProcessServer(srv), nats.UserInfo("in-B", "pw"))
	if err != nil {
		t.Fatal(err)
	}
	defer inB.Close()
	all, err := inB.SubscribeSync(">")
	if err != nil {
		t.Fatal(err)
	}
	if err := inB.Flush(); err != nil {
		t.Fatal(err)
	}

	move("B")
	p.waitReadyz(t, 10*time.Second, http.StatusServiceUnavailable, "nats disconnected")
	if _, err := client.Publish(t.Context(), &paho.Publish{Topic: "moved/away", Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	r, _ := p.waitRecordAfter(t, "NATS service connection refused: the server put it in another account or named none", 0, 10*time.Second)
	if r["level"] != "ERROR" || r["bound_account"] != "A" {
		t.Fatalf("record %v", r)
	}
	if msg, err := all.NextMsg(2500 * time.Millisecond); err == nil {
		t.Fatalf("the broker wrote %q into account B", msg.Subject)
	}
	if c, b := p.readyzAnswer(); c != http.StatusServiceUnavailable || b != "nats disconnected" {
		t.Fatalf("/readyz = %d %q while the account is refused", c, b)
	}

	move("A")
	p.waitReadyz(t, 30*time.Second, http.StatusOK, "ready")
}
