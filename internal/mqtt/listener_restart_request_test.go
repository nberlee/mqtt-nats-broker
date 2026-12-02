//go:build mqtt_fulltests

package mqtt

import (
	"net"
	"strconv"
	"testing"

	"github.com/nberlee/mqtt-nats-broker/internal/testports"
)

// A broker's start writes each kernel-assigned listener port back into the Options it was
// given. A harness restart on those Options asks the kernel again instead: the written
// number came from the ephemeral range and was released at shutdown, so anything may hold
// it by the time of the restart. Each generation's listeners are held open here, through
// every later restart, by a duplicated descriptor, so a restart that asked for an earlier
// number fails to bind.

// testListenerGeneration is the ports one start bound: MQTT, WebSocket, plaintext.
type testListenerGeneration [3]int

func testBoundListeners(t *testing.T, s *Server) testListenerGeneration {
	t.Helper()
	var g testListenerGeneration
	for i, l := range []net.Listener{s.mqtt.listener, s.mqtt.wsListener, s.mqtt.plainListener} {
		if l == nil {
			t.Fatalf("listener %d is not bound", i)
		}
		g[i] = l.Addr().(*net.TCPAddr).Port
	}
	return g
}

// testHoldListeners duplicates every listening descriptor of s, so its ports stay bound
// after s shuts down, until the test ends.
func testHoldListeners(t *testing.T, s *Server) {
	t.Helper()
	for _, l := range []net.Listener{s.mqtt.listener, s.mqtt.wsListener, s.mqtt.plainListener} {
		f, err := l.(*net.TCPListener).File()
		if err != nil {
			t.Fatalf("duplicate the listener on %s: %v", l.Addr(), err)
		}
		t.Cleanup(func() { _ = f.Close() })
	}
}

// testRequireListenerFields checks that o's listener port fields read want.
func testRequireListenerFields(t *testing.T, o *Options, want testListenerGeneration, when string) {
	t.Helper()
	got := testListenerGeneration{o.MQTT.Port, o.MQTT.Websocket.Port, o.MQTT.PlainPort}
	if got != want {
		t.Fatalf("%s: listener ports in the Options = %v, want %v", when, got, want)
	}
}

// testKernelListenerOptions asks the kernel for all three listeners' ports.
func testKernelListenerOptions(t *testing.T) *Options {
	o := testMQTTPlainBesideTLSOptions(testMQTTTLSMaterial(t))
	o.MQTT.Websocket = WebsocketOpts{Port: -1}
	return o
}

var testKernelRequests = testListenerGeneration{-1, -1, -1}

func TestHarnessRestartAsksTheKernelAgain(t *testing.T) {
	t.Parallel()

	t.Run("run path", func(t *testing.T) {
		o := testKernelListenerOptions(t)
		s := testMQTTRunServer(t, o)
		for gen := 1; gen <= 3; gen++ {
			if gen > 1 {
				s = testMQTTRunServer(t, o)
			}
			testRequireListenerFields(t, o, testBoundListeners(t, s), "after start "+strconv.Itoa(gen))
			testHoldListeners(t, s)
			testMQTTShutdownServer(s)
		}
	})

	t.Run("same-store path", func(t *testing.T) {
		o := testKernelListenerOptions(t)
		s := testMQTTRunServer(t, o)
		defer func() { testMQTTShutdownServer(s) }()
		for gen := 2; gen <= 3; gen++ {
			testHoldListeners(t, s)
			s.Shutdown()
			var err error
			s, err = testMQTTRestartServerSameStore(t, s, o, func(*Server) {
				testRequireListenerFields(t, o, testKernelRequests, "before start "+strconv.Itoa(gen))
			})
			if err != nil {
				t.Fatalf("start %d: %v", gen, err)
			}
			testRequireListenerFields(t, o, testBoundListeners(t, s), "after start "+strconv.Itoa(gen))
		}
	})

	t.Run("a port the test set is kept", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		testMQTTShutdownServer(s)
		want := testports.Port(t)
		o.MQTT.Port = want
		s = testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		if got := s.Addr().(*net.TCPAddr).Port; got != want {
			t.Fatalf("restart bound MQTT port %d, want the %d the test set", got, want)
		}
	})

	t.Run("a listener the test turned off stays off", func(t *testing.T) {
		o := testMQTTPlainBesideTLSOptions(testMQTTTLSMaterial(t))
		o.MQTT.PlainPort = testports.Port(t)
		s := testMQTTRunServer(t, o)
		testMQTTShutdownServer(s)
		o.MQTT.PlainPort = 0
		s = testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		if a := s.PlainAddr(); a != nil {
			t.Fatalf("restart opened the plaintext listener on %s; the test turned it off", a)
		}
	})

	t.Run("a subtest's start is remembered for its parent", func(t *testing.T) {
		o := testKernelListenerOptions(t)
		s := testMQTTRunServer(t, o)
		testHoldListeners(t, s)
		testMQTTShutdownServer(s)
		parent := t
		t.Run("child", func(t *testing.T) {
			s := testMQTTRunServer(t, o)
			testHoldListeners(parent, s)
			testMQTTShutdownServer(s)
		})
		s = testMQTTRunServer(t, o)
		testMQTTShutdownServer(s)
	})

	t.Run("a failed start is remembered", func(t *testing.T) {
		o := testKernelListenerOptions(t)
		s := testMQTTRunServer(t, o)
		defer func() { testMQTTShutdownServer(s) }()
		testHoldListeners(t, s)
		s.Shutdown()

		// The plaintext listener binds last, so its failure comes after the WebSocket
		// listener's port was written back.
		blocked := testports.Port(t)
		held, err := net.Listen("tcp", net.JoinHostPort(o.MQTT.Host, strconv.Itoa(blocked)))
		if err != nil {
			t.Fatal(err)
		}
		o.MQTT.PlainPort = blocked
		s, err = testMQTTRestartServerSameStore(t, s, o)
		if err == nil {
			_ = held.Close()
			t.Fatalf("start with the plaintext port %d held succeeded", blocked)
		}
		if o.MQTT.Websocket.Port == -1 {
			_ = held.Close()
			t.Fatal("fixture: the failed start wrote no WebSocket port back")
		}
		_ = held.Close()
		s.Shutdown()

		s, err = testMQTTRestartServerSameStore(t, s, o, func(*Server) {
			testRequireListenerFields(t, o, testListenerGeneration{-1, -1, blocked}, "before the start after the failed one")
		})
		if err != nil {
			t.Fatalf("start after the failed one: %v", err)
		}
	})
}
