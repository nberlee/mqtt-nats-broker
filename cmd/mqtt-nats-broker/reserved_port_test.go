package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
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
// Reach: this removes ordinary kernel auto-assignment in this network namespace and the
// fixture's own reissues. The probe proves availability only at probe time and the issued
// set coordinates only this test binary, so another process binding an explicit port
// between the probe's close and the broker's bind can still win.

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

var testPorts = newPortAllocator()

// reservedAddr returns a 127.0.0.1 address whose port lies outside the Linux ephemeral
// range, nothing listened on when probed, and was never handed out before in this test
// binary.
func reservedAddr(t testing.TB) string {
	t.Helper()
	return testPorts.reserve(t)
}

func (a *portAllocator) reserve(t testing.TB) string {
	t.Helper()
	port, err := a.take()
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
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

// scriptedPorts proposes ports in order, then an invalid one, so an allocator that
// runs past the script fails its reservation.
func scriptedPorts(ports ...int) func() int {
	var mu sync.Mutex
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		if len(ports) == 0 {
			return -1
		}
		p := ports[0]
		ports = ports[1:]
		return p
	}
}

// recordingListen records each address it is asked to bind and binds it with next.
func recordingListen(probed *[]string, next func(string, string) (net.Listener, error)) func(string, string) (net.Listener, error) {
	return func(network, address string) (net.Listener, error) {
		*probed = append(*probed, address)
		return next(network, address)
	}
}

func portOfAddr(t *testing.T, addr string) int {
	t.Helper()
	p, err := strconv.Atoi(portOf(t, addr))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReservedPortsLieOutsideTheEphemeralRange(t *testing.T) {
	p := portOfAddr(t, reservedAddr(t))
	// The kernel's range, read independently of ephemeralRange so a parsing error
	// there cannot agree with itself here.
	b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		t.Fatal(err)
	}
	var lo, hi int
	if _, err := fmt.Sscan(string(b), &lo, &hi); err != nil {
		t.Fatal(err)
	}
	if glo, ghi, err := ephemeralRange(ephemeralRangeFile); err != nil || glo != lo || ghi != hi {
		t.Fatalf("ephemeralRange = %d, %d, %v; the kernel states %d-%d", glo, ghi, err, lo, hi)
	}
	if p < 1024 || (p >= lo && p <= hi) {
		t.Fatalf("reserved port %d; want 1024-65535 outside the ephemeral range %d-%d", p, lo, hi)
	}
	// The draw itself, against ranges that leave few ports on either side or only one.
	for _, r := range [][2]int{{1100, 65500}, {1024, 60999}, {32768, 65535}, {2000, 3000}, {100, 511}} {
		for range 2000 {
			p := portOutside(r[0], r[1])
			if p < 1024 || p > 65535 || (p >= r[0] && p <= r[1]) {
				t.Fatalf("portOutside(%d, %d) = %d", r[0], r[1], p)
			}
		}
	}
}

func TestPortAllocatorNeedsAnEphemeralRangeWithRoomOutsideIt(t *testing.T) {
	dir := t.TempDir()
	rangeFile := func(content string) string {
		path := dir + "/" + strings.ReplaceAll(content, " ", "-")
		if err := os.WriteFile(path, []byte(content+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for name, path := range map[string]string{
		"no range file":                          dir + "/missing",
		"a range covering every port 1024-65535": rangeFile("1024 65535"),
	} {
		t.Run(name, func(t *testing.T) {
			a := newPortAllocatorFrom(path)
			if a.unavailable == nil {
				t.Fatal("reservations are available")
			}
			var probed []string
			a.listen = recordingListen(&probed, a.listen)
			// Through reservedAddr, the entry point every fixture calls.
			saved := testPorts
			testPorts = a
			t.Cleanup(func() { testPorts = saved })
			addr, failure := reserveExpectingFailure(t)
			want := "reserve port: " + a.unavailable.Error()
			if addr != "" || failure != want || len(probed) != 0 {
				t.Fatalf("reservedAddr returned %q, failed with %q, probed %v; want the failure %q and no probe",
					addr, failure, probed, want)
			}
		})
	}
	a := newPortAllocatorFrom(rangeFile("2000 65535"))
	if a.unavailable != nil {
		t.Fatalf("range 2000-65535: %v", a.unavailable)
	}
	for range 2000 {
		if c := a.candidate(); c < 1024 || c >= 2000 {
			t.Fatalf("with range 2000-65535, candidate = %d; want 1024-1999", c)
		}
	}
}

// failureRecorder is a testing.TB whose Fatal stops the calling goroutine and records
// the message instead of failing the test.
type failureRecorder struct {
	testing.TB
	failure string
}

func (f *failureRecorder) Helper() {}

func (f *failureRecorder) Fatalf(format string, args ...any) {
	f.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func (f *failureRecorder) Fatal(args ...any) {
	f.failure = fmt.Sprint(args...)
	runtime.Goexit()
}

// reserveExpectingFailure calls reservedAddr where a fatal failure ends only that call,
// and returns what it returned and the failure it reported.
func reserveExpectingFailure(t *testing.T) (addr, failure string) {
	rec := &failureRecorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		addr = reservedAddr(rec)
	}()
	<-done
	return addr, rec.failure
}

// unissuedPorts draws n distinct candidates the shared allocator has not handed out and
// that a wildcard bind finds free now, without issuing them.
func unissuedPorts(t *testing.T, n int) []int {
	t.Helper()
	testPorts.mu.Lock()
	defer testPorts.mu.Unlock()
	if testPorts.unavailable != nil {
		t.Fatal(testPorts.unavailable)
	}
	var ports []int
	for range 1000 {
		p := testPorts.candidate()
		if testPorts.issued[p] || slices.Contains(ports, p) {
			continue
		}
		l, err := net.Listen("tcp", net.JoinHostPort(reservedProbeHost, strconv.Itoa(p)))
		if err != nil {
			continue
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		if ports = append(ports, p); len(ports) == n {
			return ports
		}
	}
	t.Fatalf("no %d unissued free candidates in 1000 draws from %s", n, testPorts.source)
	return nil
}

// scriptTestPorts makes the shared allocator propose ports in order and record its
// probes, keeping its issued set, until the test ends.
func scriptTestPorts(t *testing.T, ports ...int) *[]string {
	t.Helper()
	var probed []string
	testPorts.mu.Lock()
	candidate, listen := testPorts.candidate, testPorts.listen
	testPorts.candidate, testPorts.listen = scriptedPorts(ports...), recordingListen(&probed, listen)
	testPorts.mu.Unlock()
	t.Cleanup(func() {
		testPorts.mu.Lock()
		testPorts.candidate, testPorts.listen = candidate, listen
		testPorts.mu.Unlock()
	})
	return &probed
}

func TestReservedPortIsNeverReissued(t *testing.T) {
	pq := unissuedPorts(t, 2)
	p, q := pq[0], pq[1]
	// Through reservedAddr and the shared allocator every fixture calls.
	probed := scriptTestPorts(t, p, p, q)
	first, second := portOfAddr(t, reservedAddr(t)), portOfAddr(t, reservedAddr(t))
	if first != p || second != q {
		t.Fatalf("reservations = %d, %d; want %d, then %d (never %d again)", first, second, p, q, p)
	}
	// The second proposal of p is skipped unprobed: a probe would hold the port its
	// broker may be binding.
	pAddr, qAddr := net.JoinHostPort(reservedProbeHost, strconv.Itoa(p)), net.JoinHostPort(reservedProbeHost, strconv.Itoa(q))
	if got := *probed; len(got) != 2 || got[0] != pAddr || got[1] != qAddr {
		t.Fatalf("probed %v; want %s, then %s", got, pAddr, qAddr)
	}
}

func TestReservedPortSkipsOneHeldOnAnotherAddress(t *testing.T) {
	var p, q int
	var held net.Listener
	for range 100 {
		if held != nil {
			break
		}
		pq := unissuedPorts(t, 2)
		p, q = pq[0], pq[1]
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.2", strconv.Itoa(p)))
		switch {
		case errors.Is(err, syscall.EADDRINUSE):
			// Taken since unissuedPorts found it free: draw again.
		case err != nil:
			t.Skipf("cannot hold a port on 127.0.0.2: %v", err)
		default:
			held = l
		}
	}
	if held == nil {
		t.Fatal("every port drawn was taken on 127.0.0.2 before it could be held")
	}
	defer held.Close()
	scriptTestPorts(t, p, q)
	if got := portOfAddr(t, reservedAddr(t)); got != q {
		t.Fatalf("reserved %d, held on 127.0.0.2; want %d", got, q)
	}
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
