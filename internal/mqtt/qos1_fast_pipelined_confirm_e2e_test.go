// Copyright 2026 The mqtt-nats-broker Authors
// SPDX-License-Identifier: Apache-2.0

//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testFastBlockConfirmations holds every confirmed source acknowledgement of sess in its wait until
// the returned release is called.
func testFastBlockConfirmations(t *testing.T, sess *mqttSession) (release func()) {
	t.Helper()
	release, _ = testFastBlockConfirmationsCounted(t, sess)
	return release
}

// testFastBlockConfirmationsCounted is testFastBlockConfirmations that also reports the most
// confirmations of sess that were held at once.
func testFastBlockConfirmationsCounted(t *testing.T, sess *mqttSession) (release func(), most func() int32) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	var cur, peak atomic.Int32
	mqttTestSourceAckWaitHook.Set(func(hs *mqttSession) {
		if hs != sess {
			return
		}
		n := cur.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		<-gate
		cur.Add(-1)
	})
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(func() {
		release()
		mqttTestSourceAckWaitHook.Set(nil)
	})
	return release, peak.Load
}

// testFastPingAnswered reports whether a PINGREQ on the connection is answered within d: the read
// loop is free to handle the next packet.
func testFastPingAnswered(t *testing.T, rig *testFastRig, d time.Duration) bool {
	t.Helper()
	if _, err := rig.c.Write([]byte{mqttPacketPing, 0}); err != nil {
		t.Fatalf("PINGREQ: %v", err)
	}
	b, _, ok := testMQTTReadPacketReady(rig.r, d)
	if ok && b&mqttPacketMask != mqttPacketPingResp {
		t.Fatalf("expected PINGRESP, got packet %x", b)
	}
	return ok
}

// TestQoS1FastPubAckConfirmsOffTheReadLoop: a PUBACK's source confirmation runs off the read loop.
// With the confirmation held, the connection still answers its next packet; once released, the
// delivery settles exactly as an inline confirmation would.
func TestQoS1FastPubAckConfirmsOffTheReadLoop(t *testing.T) {
	rig := newTestFastRig(t, "fw-pipelined", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	release := testFastBlockConfirmations(t, rig.sess)
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	if !testFastPingAnswered(t, rig, 5*time.Second) {
		t.Fatal("the read loop waited for the PUBACK's source confirmation")
	}
	rig.sess.mu.Lock()
	settling := len(rig.sess.fastSettling)
	rig.sess.mu.Unlock()
	if settling != 1 {
		t.Fatalf("the settlement must hold the identifier while its confirmation is outstanding, %d records", settling)
	}
	release()
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if !rig.settled() || rig.held(pi) {
			return errors.New("the released confirmation did not settle the delivery")
		}
		return nil
	})
}

// TestQoS1FastConfirmationWindowIsBounded: at most mqttFastConfirmWindowSize confirmations are
// outstanding per server. With every confirmation held, the PUBACK past the window holds up its
// read loop (the next packet is not answered) until a slot frees; then every delivery settles.
func TestQoS1FastConfirmationWindowIsBounded(t *testing.T) {
	rig := newTestFastRig(t, "fw-pipelined-window", time.Minute)
	const n = mqttFastConfirmWindowSize + 1
	pis := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		rig.publish(i)
	}
	for i := 0; i < n; i++ {
		pis = append(pis, testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(fmt.Sprintf("m%d", i))))
	}
	release, most := testFastBlockConfirmationsCounted(t, rig.sess)
	for _, pi := range pis {
		testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	}
	if testFastPingAnswered(t, rig, time.Second) {
		t.Fatalf("the PUBACK past the window did not wait for a slot")
	}
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		if m := most(); m != mqttFastConfirmWindowSize {
			return fmt.Errorf("%d confirmations held at once, want exactly the window's %d", m, mqttFastConfirmWindowSize)
		}
		return nil
	})
	release()
	b, _, ok := testMQTTReadPacketReady(rig.r, 5*time.Second)
	if !ok || b&mqttPacketMask != mqttPacketPingResp {
		t.Fatalf("the read loop did not resume once a slot freed (packet %x, ok %v)", b, ok)
	}
	checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("not every delivery settled")
		}
		return nil
	})
}

// TestQoS1FastWindowWaitEndsWithItsConnection: a read loop waiting for a window slot gives up when
// its connection closes. A shutdown closes every socket and then waits for the read loops: with
// the window full of confirmations that never answer, the waiting read loop still ends, so the
// shutdown joins its clients without waiting out other connections' confirmations.
func TestQoS1FastWindowWaitEndsWithItsConnection(t *testing.T) {
	rig := newTestFastRig(t, "fw-pipelined-close", time.Minute)
	const n = mqttFastConfirmWindowSize + 1
	pis := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		rig.publish(i)
	}
	for i := 0; i < n; i++ {
		pis = append(pis, testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(fmt.Sprintf("m%d", i))))
	}
	release := testFastBlockConfirmations(t, rig.sess)
	for _, pi := range pis {
		testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	}
	if testFastPingAnswered(t, rig, time.Second) {
		t.Fatal("fixture: the window was not full")
	}
	joined := make(chan struct{})
	var joinedOnce sync.Once
	h := func() { joinedOnce.Do(func() { close(joined) }) }
	mqttTestShutdownClientsJoinedV.Store(&h)
	t.Cleanup(func() { mqttTestShutdownClientsJoinedV.Store(nil) })
	done := make(chan struct{})
	go func() {
		testMQTTShutdownServer(rig.s)
		close(done)
	}()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("the shutdown did not join its clients: a read loop is still waiting for a confirmation slot")
	}
	release() // the held confirmations return; the server's goroutines then end
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the shutdown did not complete")
	}
}

// TestQoS1FastWindowWaitIsBoundedByOneConfirmation: a live read loop that finds the window full of
// confirmations that never answer waits no longer than one inline confirmation could have taken (the
// JetStream API timeout), then hands its settlement to the settlement driver and reads on: its next
// packet is answered while every confirmation is still held, and the handed-off settlement still
// completes once JetStream answers.
func TestQoS1FastWindowWaitIsBoundedByOneConfirmation(t *testing.T) {
	rig := newTestFastRig(t, "fw-pipelined-deadline", time.Minute)
	const n = mqttFastConfirmWindowSize + 1
	pis := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		rig.publish(i)
	}
	for i := 0; i < n; i++ {
		pis = append(pis, testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(fmt.Sprintf("m%d", i))))
	}
	release := testFastBlockConfirmations(t, rig.sess)
	for _, pi := range pis {
		testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	}
	limit := rig.sess.jsa.timeout
	if !testFastPingAnswered(t, rig, limit+3*time.Second) {
		t.Fatalf("the read loop waited past one confirmation (%v) for a window slot", limit)
	}
	release()
	checkFor(t, 60*time.Second, 50*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("the handed-off settlement did not complete")
		}
		return nil
	})
}
