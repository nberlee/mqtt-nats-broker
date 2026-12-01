package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nberlee/mqtt-nats-broker/internal/testports"
)

// reservedAddr returns a 127.0.0.1 address for a broker listener to bind later; see
// internal/testports for what it guarantees and where that stops.
func reservedAddr(t testing.TB) string {
	t.Helper()
	return testports.Addr(t)
}

// TestBrokerExitsWhenItsMQTTPortIsTaken is the CI failure's signature: a port held on a
// loopback address, as the embedded NATS server's own listener holds one, fails the
// broker's wildcard MQTT bind, and startup ends with exit 1 naming the port.
func TestBrokerExitsWhenItsMQTTPortIsTaken(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.Addr().(*net.TCPAddr).Port

	// The child inherits this environment; an operator's MQTTNB_ setting (an external
	// NATS URL, say) would refuse the embedded configuration before the MQTT bind.
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "MQTTNB_") {
			t.Setenv(k, "")
			if err := os.Unsetenv(k); err != nil {
				t.Fatal(err)
			}
		}
	}
	env := []string{"MQTTNB_NATS_USER=svc", "MQTTNB_NATS_PASS=svcpass", "MQTTNB_DEFAULT_USER=anon", "MQTTNB_DEFAULT_PASS=anonpass"}
	conf := writeConf(t, "listen: 127.0.0.1:-1\n"+jetStreamBlock(t.TempDir())+twoUserAccount)
	p := startBrokerProcess(t, env, "-nats-embedded-config", conf, "-log-level", "error",
		"-host", "0.0.0.0", "-port", strconv.Itoa(port))
	if code := p.waitExit(t, 60*time.Second); code != 1 {
		t.Fatalf("broker exited %d, want 1; stderr:\n%s", code, p.stderr.String())
	}
	bindErr := fmt.Sprintf("listen tcp 0.0.0.0:%d: bind: address already in use", port)
	wantMsg := "Unable to listen for MQTT connections: " + bindErr
	found := false
	p.mu.Lock()
	for _, m := range p.lines {
		if m["msg"] == wantMsg {
			found = true
		}
	}
	p.mu.Unlock()
	if !found {
		t.Errorf("no stdout record %q; stdout: %v", wantMsg, p.messages())
	}
	wantLine := "fatal: start MQTT listener: " + bindErr
	if !strings.Contains("\n"+p.stderr.String()+"\n", "\n"+wantLine+"\n") {
		t.Errorf("stderr lacks the line %q:\n%s", wantLine, p.stderr.String())
	}
}
