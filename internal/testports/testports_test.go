package testports

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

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
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReservedPortsLieOutsideTheEphemeralRange(t *testing.T) {
	p := Port(t)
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
			// Through Addr, an entry point fixtures call.
			saved := testPorts
			testPorts = a
			t.Cleanup(func() { testPorts = saved })
			addr, failure := reserveExpectingFailure(t)
			want := "reserve port: " + a.unavailable.Error()
			if addr != "" || failure != want || len(probed) != 0 {
				t.Fatalf("Addr returned %q, failed with %q, probed %v; want the failure %q and no probe",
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

// reserveExpectingFailure calls Addr where a fatal failure ends only that call,
// and returns what it returned and the failure it reported.
func reserveExpectingFailure(t *testing.T) (addr, failure string) {
	rec := &failureRecorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		addr = Addr(rec)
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
	// Through both entry points fixtures call, Port then Addr, which share one issued set.
	probed := scriptTestPorts(t, p, p, q)
	first, second := Port(t), portOfAddr(t, Addr(t))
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
	if got := Port(t); got != q {
		t.Fatalf("reserved %d, held on 127.0.0.2; want %d", got, q)
	}
}

// TestOnlyTestFilesImportTestports: this package imports testing, so a production file
// importing it would link the test framework into the broker. Every .go file in the
// module is parsed, whatever its build constraints.
func TestOnlyTestFilesImportTestports(t *testing.T) {
	const self = "github.com/nberlee/mqtt-nats-broker/internal/testports"
	root := filepath.Join("..", "..")
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "vendor") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range f.Imports {
			ipath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return fmt.Errorf("%s: import %s: %w", path, imp.Path.Value, err)
			}
			if ipath == self {
				t.Errorf("%s imports %s, which only _test.go files may import", path, self)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
