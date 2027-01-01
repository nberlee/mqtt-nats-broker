//go:build mqtt_fulltests

package mqtt

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testWindowState is the state of the session window's exchange at identifier pi: "p", "r", "a", "x", or
// "" where the window holds none.
func testWindowState(sess *mqttSession, pi uint16) string {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.win == nil || sess.win.t.byPI[pi] == nil {
		return _EMPTY_
	}
	return string(sess.win.t.byPI[pi].rec.S)
}

// testWindowEntries is how many exchanges and unsettled sources the session window holds.
func testWindowEntries(sess *mqttSession) int {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.win == nil {
		return 0
	}
	return len(sess.win.t.bySource)
}

// testAwaitWindowState waits until the exchange at pi stands at want.
func testAwaitWindowState(t *testing.T, sess *mqttSession, pi uint16, want string) {
	t.Helper()
	var got string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if got = testWindowState(sess, pi); got == want {
			return
		}
	}
	t.Fatalf("the window holds packet identifier %d at %q, want %q", pi, got, want)
}

// testAwaitStoredWindowState waits until the stored window names identifier pi in phase want, or, for an
// empty want, no longer at all.
func testAwaitStoredWindowState(t *testing.T, sess *mqttSession, pi uint16, want string) {
	t.Helper()
	var got string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if got = testStoredWindowState(t, sess, pi); got == want {
			return
		}
	}
	t.Fatalf("the record names packet identifier %d at %q, want %q", pi, got, want)
}

// testTakeBackWindow makes an earlier record of the session's window the stored one.
func testTakeBackWindow(t *testing.T, sess *mqttSession, w *mqttQoS2Window) {
	t.Helper()
	body, err := mqttEncodeQoS2Window(w)
	if err != nil {
		t.Fatal(err)
	}
	sess.mu.Lock()
	subj := mqttQoS2WindowSubject(sess.idHash, sess.gen)
	sess.mu.Unlock()
	if _, err := sess.jsa.storeMsg(subj, 0, body); err != nil {
		t.Fatalf("taking back the end of the record: %v", err)
	}
}

// testStoredWindow is the session's window as it stands in the store.
func testStoredWindow(t *testing.T, sess *mqttSession) *mqttQoS2Window {
	t.Helper()
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()
	rd, err := sess.jsa.loadQoS2Window(idHash, gen)
	if err != nil {
		t.Fatalf("reading the session's window record: %v", err)
	}
	return rd.Body
}

// testHoldWindowFrames holds every packet of kind packet that the window of a session accept picks is
// about to write, until release. held counts them.
func testHoldWindowFrames(t *testing.T, packet byte, accept func(*mqttSession) bool) (held *atomic.Int64, release func()) {
	t.Helper()
	held = new(atomic.Int64)
	gate := make(chan struct{})
	prev := mqttTestWindowFrameHook.Get()
	mqttTestWindowFrameHook.Set(func(sess *mqttSession, p byte, _ uint16) {
		if p == packet && accept(sess) {
			held.Add(1)
			<-gate
		}
	})
	release = sync.OnceFunc(func() {
		mqttTestWindowFrameHook.Set(prev)
		close(gate)
	})
	t.Cleanup(release)
	return held, release
}
