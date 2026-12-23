//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

// testClusterRouteHold holds a JetStream cluster between a write's admission and its apply.
//
// A stream leader admits and proposes a write on its own; applying it needs a quorum. With the
// bytes between the nodes held, whatever the leader proposes stays admitted and unapplied, so a
// second write for the same subject meets it in the leader's pre-proposal check. The bytes are
// delayed and never dropped: on release Raft continues in the same term, provided the hold ends
// well inside the 4 s a follower waits at least before it campaigns.
//
// Every route runs through a relay. Install it with testNewJetStreamClusterWith(..., h.nodeOpts).
type testClusterRouteHold struct {
	t *testing.T
	// forwarding is read-locked around every relayed write and write-locked by a hold.
	forwarding sync.RWMutex
	// withheld counts the reads a hold has kept from their peer since it began.
	withheld atomic.Uint64

	mu     sync.Mutex
	relays map[string]string // a node's cluster address -> the relay in front of it
	open   []interface{ Close() error }
	closed bool
	wg     sync.WaitGroup
}

// newTestClusterRouteHold must be called before the cluster is created: cleanups run last
// registered first, and the relays have to outlive the nodes.
func newTestClusterRouteHold(t *testing.T) *testClusterRouteHold {
	h := &testClusterRouteHold{t: t, relays: map[string]string{}}
	t.Cleanup(h.close)
	return h
}

// nodeOpts points a node's routes at its peers' relays and advertises its own, so gossip never
// offers a direct route. The node's route to itself is dropped: behind a relay the server cannot
// recognise it from the address.
func (h *testClusterRouteHold) nodeOpts(o *natsserver.Options) {
	self := net.JoinHostPort(o.Cluster.Host, strconv.Itoa(o.Cluster.Port))
	var routes []*url.URL
	for _, r := range o.Routes {
		if r.Host != self {
			routes = append(routes, &url.URL{Scheme: r.Scheme, Host: h.relayTo(r.Host)})
		}
	}
	o.Routes = routes
	o.Cluster.Advertise = h.relayTo(self)
}

// relayTo returns the address of the relay in front of target, starting it on first use.
func (h *testClusterRouteHold) relayTo(target string) string {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if addr, ok := h.relays[target]; ok {
		return addr
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		h.t.Fatalf("listen for the relay to %s: %v", target, err)
	}
	h.open = append(h.open, l)
	h.relays[target] = l.Addr().String()
	h.wg.Add(1)
	go h.accept(l, target)
	return h.relays[target]
}

func (h *testClusterRouteHold) accept(l net.Listener, target string) {
	defer h.wg.Done()
	for {
		in, err := l.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", target)
		if err != nil {
			in.Close() // the node is not up: its peer retries the route
			continue
		}
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			in.Close()
			out.Close()
			return
		}
		h.open = append(h.open, in, out)
		h.wg.Add(2)
		h.mu.Unlock()
		go h.pump(in, out)
		go h.pump(out, in)
	}
}

func (h *testClusterRouteHold) pump(dst, src net.Conn) {
	defer h.wg.Done()
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !h.forwarding.TryRLock() {
				h.withheld.Add(1)
				h.forwarding.RLock()
			}
			_, werr := dst.Write(buf[:n])
			h.forwarding.RUnlock()
			if werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// hold stops the traffic between the nodes: once it returns, nothing more reaches a peer until
// release. release may be called more than once and runs at the end of the test regardless, so a
// failure inside the hold cannot wedge the nodes' shutdown.
func (h *testClusterRouteHold) hold(t *testing.T) (release func()) {
	t.Helper()
	h.withheld.Store(0)
	h.forwarding.Lock()
	release = sync.OnceFunc(h.forwarding.Unlock)
	t.Cleanup(release)
	return release
}

// requireWithheld waits until the hold has kept something from a peer. It is what tells a hold
// from a race that happened to look like one.
func (h *testClusterRouteHold) requireWithheld(t *testing.T) {
	t.Helper()
	checkFor(t, 2*time.Second, time.Millisecond, func() error {
		if h.withheld.Load() == 0 {
			return errors.New("the relays have withheld nothing: the routes are not held")
		}
		return nil
	})
}

func (h *testClusterRouteHold) close() {
	h.mu.Lock()
	h.closed = true
	for _, c := range h.open {
		c.Close()
	}
	h.mu.Unlock()
	h.wg.Wait()
}
