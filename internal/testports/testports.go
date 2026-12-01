// Package testports hands tests ports to bind later, outside the range the kernel
// auto-assigns from. It imports testing and is for _test.go files only; no production
// code imports it.
package testports

import (
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// A reserved test port is released before the broker binds it, so whatever binds that
// port in between makes the broker exit at startup. Ports the kernel assigns on its own
// (a listener on port 0, the embedded NATS server's "listen: 127.0.0.1:-1", every
// outbound connection of the packages `go test ./...` runs in parallel) come from the
// ephemeral range Linux states, so a reserved port lies outside that range, and a host
// that does not state it gets no reservation. The probe binds the wildcard address the
// broker's MQTT and WebSocket listeners bind, so a port held on any one local address is
// not handed out, and a port once handed out is never probed or handed out again in this
// test binary.
//
// Reach: this removes ordinary kernel auto-assignment in this network namespace and this
// binary's own reissues. The probe proves availability only at probe time and the issued
// set coordinates only this test binary. `go test ./...` runs each package's test binary
// in parallel, so another test binary probing or binding the port between this binary's
// probe and its bind (at a first start, or while a node is stopped for a restart) can
// still take it, and so can any process binding an explicit port.

// ephemeralRangeFile is where Linux states the range it auto-assigns local ports from.
const ephemeralRangeFile = "/proc/sys/net/ipv4/ip_local_port_range"

// reservedProbeHost is the address the broker's MQTT and WebSocket listeners bind
// (conn_lifecycle.go), so a probe that binds it fails for a port any address holds.
const reservedProbeHost = "0.0.0.0"

type portAllocator struct {
	mu sync.Mutex
	// candidate proposes a port outside the ephemeral range.
	candidate func() int
	// unavailable says why no candidate can be proposed; nil when candidates exist.
	unavailable error
	// source names where candidates come from, for the exhaustion report.
	source    string
	probeHost string
	// listen is the probe's bind; tests record what it was asked to bind.
	listen func(network, address string) (net.Listener, error)
	issued map[int]bool
}

func newPortAllocator() *portAllocator { return newPortAllocatorFrom(ephemeralRangeFile) }

// newPortAllocatorFrom draws candidates from outside the ephemeral range rangeFile
// states.
func newPortAllocatorFrom(rangeFile string) *portAllocator {
	a := &portAllocator{probeHost: reservedProbeHost, listen: net.Listen, issued: map[int]bool{}}
	lo, hi, err := ephemeralRange(rangeFile)
	if err != nil {
		// Without the range a port the kernel picks may be one it auto-assigns again
		// before the broker binds, and may be one already handed out: no reservation.
		a.unavailable = fmt.Errorf("no ephemeral range to reserve outside: %w", err)
		return a
	}
	if below, above, _ := portsOutside(lo, hi); below+above == 0 {
		a.unavailable = fmt.Errorf("every port in 1024-65535 lies in the ephemeral range %d-%d", lo, hi)
		return a
	}
	a.source = fmt.Sprintf("ports 1024-65535 outside the ephemeral range %d-%d", lo, hi)
	a.candidate = func() int { return portOutside(lo, hi) }
	return a
}

// ephemeralRange reads an auto-assignment range in the kernel's "lo hi" format.
func ephemeralRange(path string) (lo, hi int, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	f := strings.Fields(string(b))
	if len(f) != 2 {
		return 0, 0, fmt.Errorf("%s: unexpected content %q", path, b)
	}
	if lo, err = strconv.Atoi(f[0]); err != nil {
		return 0, 0, err
	}
	if hi, err = strconv.Atoi(f[1]); err != nil {
		return 0, 0, err
	}
	return lo, hi, nil
}

// portsOutside counts the ports in 1024-65535 below lo and above hi, and where the
// upper run starts (an ephemeral range may lie below 1024).
func portsOutside(lo, hi int) (below, above, upperStart int) {
	upperStart = max(1024, hi+1)
	return max(lo-1024, 0), max(65535-upperStart+1, 0), upperStart
}

// portOutside draws a port uniformly from those in 1024-65535 outside [lo, hi].
func portOutside(lo, hi int) int {
	below, above, upperStart := portsOutside(lo, hi)
	n := rand.IntN(below + above)
	if n < below {
		return 1024 + n
	}
	return upperStart + (n - below)
}

// testPorts is the one allocator, and so the one issued set, behind Port and Addr in this
// test binary.
var testPorts = newPortAllocator()

// Port returns a port that lies outside the Linux ephemeral range, nothing listened on
// when probed, and was never handed out before in this test binary. It fails t when the
// range is unreadable or leaves no port outside it.
func Port(t testing.TB) int {
	t.Helper()
	return testPorts.reserve(t)
}

// Addr returns Port's port on 127.0.0.1, as "127.0.0.1:port".
func Addr(t testing.TB) string {
	t.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(Port(t)))
}

// reservedAddr returns a 127.0.0.1 address whose port lies outside the Linux ephemeral
// range, nothing listened on when probed, and was never handed out before in this test
// binary.

func (a *portAllocator) reserve(t testing.TB) int {
	t.Helper()
	port, err := a.take()
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	return port
}

// take hands out a port, or says why it cannot.
func (a *portAllocator) take() (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.unavailable != nil {
		return 0, a.unavailable
	}
	for range 1000 {
		port := a.candidate()
		// An issued port is never probed: its broker may be binding it right now, and
		// the probe's wildcard listener would make that bind fail.
		if a.issued[port] {
			continue
		}
		l, err := a.listen("tcp", net.JoinHostPort(a.probeHost, strconv.Itoa(port)))
		if err != nil {
			continue
		}
		if err := l.Close(); err != nil {
			return 0, fmt.Errorf("release reserved port %d: %w", port, err)
		}
		a.issued[port] = true
		return port, nil
	}
	return 0, fmt.Errorf("no free candidate in 1000 attempts from %s", a.source)
}
