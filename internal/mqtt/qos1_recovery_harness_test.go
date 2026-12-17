// Copyright 2026 The mqtt-nats-broker Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The recovery harness drives a session only through what production runs (CONNECT, PUBLISH,
// SUBSCRIBE, the client's answers, and the existing test hooks that pause a section or fail a write)
// and observes what it says: the snapshot it would land, its Receive Maximum occupancy and the
// identifiers its allocator may not take. It never calls a recovery decision itself
// (TestRecoveryHarnessNamesNoRecoveryHelper).

type testRecHarness struct {
	t     *testing.T
	s     *Server
	o     *Options
	id    string
	topic string
	// resuming, when set, runs after the restart and before the resuming CONNECT: X's resend
	// section can open as soon as the resume binds, before the CONNACK reaches the test.
	resuming func()
}

// restoredUnsent leaves the session with X, a consumed fast delivery of topic, restored at its
// identifier by a cold resume on a v5 connection (whose Maximum Packet Size is maxPacket when
// nonzero), not yet resent. It returns the connection, X's identifier and nonce.
func (h *testRecHarness) restoredUnsent(maxPacket uint32) (net.Conn, *mqttReader, uint16, string) {
	t := h.t
	conn, sess, pi := testDrainSetup(t, h.s, h.o, h.id, h.topic, 1)
	sess.mu.Lock()
	nonce := sess.pendingPublish[pi].regNonce
	sess.mu.Unlock()
	testMQTTFlush(t, conn.c, nil, conn.r)
	conn.c.Close()
	h.s = testRestartPreservingStore(t, h.s, h.o)
	if h.resuming != nil {
		h.resuming()
	}
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	if maxPacket != 0 {
		pw.WriteByte(mqttPropMaxPacketSize)
		pw.WriteUint32(maxPacket)
	}
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: h.id, props: pw.Bytes()}, h.o.MQTT.Host, h.o.MQTT.Port)
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess || !present {
		t.Fatalf("resume: reason %#x, session present %v", rc, present)
	}
	return c, r, pi, nonce
}

func (h *testRecHarness) session() *mqttSession { return testMQTTResidentSession(h.t, h.s, h.id) }

// configureDrainingOff makes the messages stream impose a consumer inactivity limit.
func (h *testRecHarness) configureDrainingOff() {
	nc, js := testRecoveryJS(h.t, h.s)
	defer nc.Close()
	si, err := js.StreamInfo(mqttStreamName)
	if err != nil {
		h.t.Fatalf("fixture: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = time.Hour
	if _, err := js.UpdateStream(&cfg); err != nil {
		h.t.Fatalf("fixture: %v", err)
	}
}

// atPI is what the session's snapshot names at pi, and whether its allocator keeps pi.
func (h *testRecHarness) atPI(pi uint16) ([]mqttQoS1CheckpointEntry, bool) {
	sess := h.session()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var out []mqttQoS1CheckpointEntry
	for _, e := range sess.fastCkSnapshotLocked() {
		if e.P == pi {
			out = append(out, e)
		}
	}
	return out, sess.piOwnedLocked(pi) || sess.fastRecoveryHoldsPILocked(pi)
}

// TestRecoveryHarnessParkedPurgeKeepsTheRestoredDeliveryOwned (H-11, the shortest trace): restored X
// is resent on the resumed binding, its section open and no frame consumed yet; a configured-off QoS 0
// downgrade tears the consumer down meanwhile (the purge parks on the open section); the connection
// drops before the resend writes, so the section ends with no frame of X consumed here. The client may
// still hold the predecessor's frame, so X must become its own Fast Hold: the snapshot names exactly
// hold(P, N) and the allocator keeps P. (A run in which the closing connection still consumed the
// frame is the consumed-here rule's, not this one's, and is repeated.)
func TestRecoveryHarnessParkedPurgeKeepsTheRestoredDeliveryOwned(t *testing.T) {
	for attempt := 0; attempt < 8; attempt++ {
		if testRecoveryParkedPurgeOnce(t, attempt) {
			return
		}
	}
	t.Fatal("fixture: every attempt's closing connection consumed X's frame")
}

func testRecoveryParkedPurgeOnce(t *testing.T, attempt int) bool {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second // the re-offer that opens X's resend section comes soon
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: fmt.Sprintf("fw-harness-parked-purge-%d", attempt), topic: "fw/hpp"}
	defer func() { testMQTTShutdownServer(h.s) }()
	opened, release := make(chan uint16, 1), make(chan struct{})
	var ready, armed, consumed atomic.Bool
	mqttTestFastSectionOpenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs.id != h.id || !ready.Load() || !armed.CompareAndSwap(false, true) {
			return
		}
		opened <- hpi
		<-release
	})
	defer mqttTestFastSectionOpenHook.Set(nil)
	mqttTestFastSectionWrittenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs.id != h.id || !armed.Load() {
			return
		}
		hs.mu.Lock()
		if x := hs.pendingPublish[hpi]; x != nil && x.fast != nil && x.fast.consumedHere() {
			consumed.Store(true)
		}
		hs.mu.Unlock()
	})
	defer mqttTestFastSectionWrittenHook.Set(nil)
	h.resuming = func() { ready.Store(true) }
	c, r, pi, nonce := h.restoredUnsent(0)
	defer c.Close()
	select {
	case got := <-opened:
		if got != pi {
			close(release)
			t.Fatalf("fixture: a section opened at %d, want X's %d", got, pi)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: X's resend section never opened")
	}
	h.configureDrainingOff()
	testMQTTSubV5(t, c, r, 2, []mqttV5SubFilter{{topic: h.topic, opts: 0}}) // QoS 0: the downgrade
	sess := h.session()
	c.Close()
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.c != nil {
			return errors.New("still bound")
		}
		return nil
	})
	close(release)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.sendReservedLocked(pi) {
			return errors.New("X's resend section is still open")
		}
		return nil
	})
	if consumed.Load() {
		return false
	}
	entries, kept := h.atPI(pi)
	if len(entries) != 1 || entries[0].D != mqttQoS1CkHold || entries[0].N != nonce || !kept {
		t.Fatalf("after the parked purge X at %d is %+v (allocator keeps it: %v), want exactly hold(%d, %s) kept",
			pi, entries, kept, pi, nonce)
	}
	return true
}

// TestRecoveryHarnessProofSurvivesARefusedResume (H-11): the accepted checkpoint names X; X's
// PUBACK on the old binding started a settlement whose confirmation is lost meanwhile; a warm resume
// is refused because its checkpoint read fails; the settlement then confirms. The next resume of the
// same generation must not install X again (its source is acknowledged and will never be offered):
// the proof is kept across the refused attempt.
func TestRecoveryHarnessProofSurvivesARefusedResume(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-harness-proof-refused", "fw/hpr"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		ck, err := sess.jsa.loadQoS1Checkpoint(getHash(id), gen)
		if err != nil {
			return err
		}
		for _, e := range ck.Body.E {
			if e.D == mqttQoS1CkOpen && e.P == pi {
				return nil
			}
		}
		return errors.New("the stored checkpoint does not name X yet")
	})
	// From here the stored bytes keep naming X, and the source acknowledgements are lost.
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, getHash(id)) {
			return errors.New("test: the checkpoint keeps naming X")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	var dropAcks atomic.Bool
	dropAcks.Store(true)
	mqttTestSourceAckDropHook.Set(func(string) bool { return dropAcks.Load() })
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.fastSettling) == 0 {
			return errors.New("no settlement yet")
		}
		return nil
	})
	conn.c.Close()
	var failRead atomic.Bool
	failRead.Store(true)
	mqttTestFastRestoreReadHook.Set(func(hs *mqttSession) error {
		if hs.id == id && failRead.Load() {
			return errors.New("test: the checkpoint read fails")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestFastRestoreReadHook.Set(nil) })
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: pw.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	if _, rc, _ := testMQTTReadConnAckV5(t, r1); rc == mqttReasonSuccess {
		t.Fatal("fixture: the resume whose checkpoint read fails was accepted")
	}
	c1.Close()
	dropAcks.Store(false)
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.fastSettling) != 0 {
			return errors.New("the settlement has not confirmed yet")
		}
		return nil
	})
	failRead.Store(false)
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	rs := testMQTTResidentSession(t, s, id)
	dur := testOnlyConsumerDurable(t, rs)
	rs.mu.Lock()
	x := rs.pendingPublish[pi]
	owned := rs.fastRecoveryNamesLocked(dur, 0)
	rs.mu.Unlock()
	if x != nil || owned {
		t.Fatalf("the resume after a refused one restored X, whose source the settlement confirmed: resident %+v, barrier %v", x, owned)
	}
	// The omission has not landed (checkpoint writes still fail): another warm resume accepts the
	// same bytes, still naming X, and must not restore it either.
	c2.Close()
	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	rs = testMQTTResidentSession(t, s, id)
	rs.mu.Lock()
	x = rs.pendingPublish[pi]
	owned = rs.fastRecoveryNamesLocked(dur, 0)
	rs.mu.Unlock()
	if x != nil || owned {
		t.Fatalf("a later resume, before the omission landed, restored X again: resident %+v, owed %v", x, owned)
	}
}

// TestRecoveryHarnessRestoredDeliveryKeepsItsPlaceInOrder (H-11 order medium): after a cold resume X is
// restored at its identifier and waits for its source's re-offer (after AckWait); a later message Y of
// the same subscription is published meanwhile. Y's first delivery waits behind X: the client sees X
// (DUP, at its identifier) before Y.
func TestRecoveryHarnessRestoredDeliveryKeepsItsPlaceInOrder(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: "fw-harness-order", topic: "fw/ho"}
	defer func() { testMQTTShutdownServer(h.s) }()
	c, r, pi, _ := h.restoredUnsent(0)
	defer c.Close()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: h.id + "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, h.topic, 1, []byte("y"))
	tp, payload, _, gotPI, ok := testMQTTTryReadPublishV5(r, 10*time.Second)
	if !ok || tp != h.topic || string(payload) != "payload" || gotPI != pi {
		t.Fatalf("first delivery after the resume: %q %q at %d (ok %v), want X at %d", tp, payload, gotPI, ok, pi)
	}
	tp, payload, _, _, ok = testMQTTTryReadPublishV5(r, 10*time.Second)
	if !ok || string(payload) != "y" {
		t.Fatalf("second delivery: %q %q (ok %v), want Y", tp, payload, ok)
	}
}

// TestRecoveryHarnessNamesNoRecoveryHelper: the harness reaches recovery only through production entry
// points and test hooks; it may READ the session (snapshot, occupancy, allocator, barrier names) but
// never call a recovery decision, or it would supply the very events it is meant to verify.
func TestRecoveryHarnessNamesNoRecoveryHelper(t *testing.T) {
	forbidden := map[string]bool{
		"fastRecoveryAcceptLocked": true, "maybeCompleteFastRecoveryLocked": true, "fastRecoveryProveSourceLocked": true,
		"fastRecoveryLandedLocked": true, "fastRecoverySectionEndLocked": true, "fastRecoveryAfterSectionLocked": true,
		"fastRecoveryProjectionGoneLocked": true, "fastRecoveryTeardownLocked": true, "wakeRecoveryRepliesLocked": true,
		"withholdForFastRecoveryLocked": true, "fastRecoveryOwnerDispatchLocked": true, "recSetLocked": true,
		"settleUnsentRestoredLocked": true, "beginDeniedFastSettlementLocked": true, "beginDemotedFastSettlementLocked": true,
		"beginFastSettlementLocked": true, "endConfirmedFastSettlement": true, "confirmFastSettlement": true,
		"untrackPublishEntry": true, "setPendingLocked": true, "mapSourceLocked": true, "restoreFastCheckpoint": true,
		"endSendCore": true, "condemnSendLocked": true, "releaseRestoredBelowFloor": true,
	}
	f, err := parser.ParseFile(token.NewFileSet(), "qos1_recovery_harness_test.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	ast.Inspect(f, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok {
			if sel, ok := c.Fun.(*ast.SelectorExpr); ok && forbidden[sel.Sel.Name] {
				t.Errorf("the recovery harness calls %s itself", sel.Sel.Name)
			}
		}
		return true
	})
	// And no session field assignment: the harness observes state, never writes it.
	ast.Inspect(f, func(n ast.Node) bool {
		if a, ok := n.(*ast.AssignStmt); ok {
			for _, l := range a.Lhs {
				if sel, ok := l.(*ast.SelectorExpr); ok {
					if id, ok := sel.X.(*ast.Ident); ok && (id.Name == "sess" || id.Name == "rs" || id.Name == "hs") {
						t.Errorf("the recovery harness writes session field %s", sel.Sel.Name)
					}
				}
			}
		}
		return true
	})
}

// TestRecoveryHarnessParkedDenyKeepsTheRestoredDeliveryOwned: restored X's resend section is open, no
// frame consumed; X's source is re-offered meanwhile and its delivery is DENIED (the denial parks on
// the open section); the connection drops before the resend writes. X keeps its identifier and its
// checkpoint entry as a denied settlement, owed until its source acknowledgement is confirmed.
func TestRecoveryHarnessParkedDenyKeepsTheRestoredDeliveryOwned(t *testing.T) {
	for attempt := 0; attempt < 8; attempt++ {
		if testRecoveryParkedDenyOnce(t, attempt) {
			return
		}
	}
	t.Fatal("fixture: every attempt's closing connection consumed X's frame")
}

func testRecoveryParkedDenyOnce(t *testing.T, attempt int) bool {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: fmt.Sprintf("fw-harness-parked-deny-%d", attempt), topic: "fw/hpd"}
	defer func() { testMQTTShutdownServer(h.s) }()
	opened, release := make(chan uint16, 1), make(chan struct{})
	var ready, armed, consumed, deny atomic.Bool
	mqttTestFastSectionOpenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs.id != h.id || !ready.Load() || !armed.CompareAndSwap(false, true) {
			return
		}
		opened <- hpi
		<-release
	})
	defer mqttTestFastSectionOpenHook.Set(nil)
	mqttTestFastSectionWrittenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs.id != h.id || !armed.Load() {
			return
		}
		hs.mu.Lock()
		if x := hs.pendingPublish[hpi]; x != nil && x.fast != nil && x.fast.consumedHere() {
			consumed.Store(true)
		}
		hs.mu.Unlock()
	})
	defer mqttTestFastSectionWrittenHook.Set(nil)
	mqttTestDenySubVerdictHook.Set(func(hc *client, subject string) (mqttSubDeliveryVerdict, bool) {
		if hc.mqtt != nil && hc.mqtt.cid == h.id && deny.Load() {
			return mqttSubDeliverDenied, true
		}
		return 0, false
	})
	defer mqttTestDenySubVerdictHook.Set(nil)
	// Every source acknowledgement is lost, so the denial stays unconfirmed for the observation.
	mqttTestSourceAckDropHook.Set(func(string) bool { return true })
	defer mqttTestSourceAckDropHook.Set(nil)
	h.resuming = func() { ready.Store(true) }
	c, _, pi, nonce := h.restoredUnsent(0)
	defer c.Close()
	select {
	case got := <-opened:
		if got != pi {
			close(release)
			t.Fatalf("fixture: a section opened at %d, want X's %d", got, pi)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: X's resend section never opened")
	}
	// The denial of X's delivery arrives through the deny path's production entry while the section
	// is open (an offer of X is itself declined while its section is open, so the denial comes from the
	// permission side, as a revoked subscription permission would deliver it).
	deny.Store(true)
	sess := h.session()
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	dur, sseq := x.jsDur, x.sseq
	sess.mu.Unlock()
	reply := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.%d.0", mqttStreamName, dur, sseq, sseq, time.Now().UnixNano())
	sess.releaseTransmittedIdentifier(testMQTTGetClient(t, h.s, h.id), dur, reply)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if x := sess.pendingPublish[pi]; x == nil || x.sendSettle.kind != mqttSendSettleDenyRelease {
			return errors.New("the denial has not parked on X's section yet")
		}
		return nil
	})
	c.Close()
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.c != nil {
			return errors.New("still bound")
		}
		return nil
	})
	close(release)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.sendReservedLocked(pi) {
			return errors.New("X's resend section is still open")
		}
		return nil
	})
	if consumed.Load() {
		return false
	}
	entries, kept := h.atPI(pi)
	if len(entries) != 1 || entries[0].D != mqttQoS1CkOpen || entries[0].N != nonce || !kept {
		t.Fatalf("after the parked denial X at %d is %+v (allocator keeps it: %v), want open(%d, %s) kept until confirmed",
			pi, entries, kept, pi, nonce)
	}
	return true
}

// TestRecoveryHarnessTeardownReachesAnUninstalledEntry (H-13): a resume over an incomplete identifier
// inventory leaves X owed but not installed (no source mapping); a configured-off QoS 0 downgrade then
// tears X's consumer down. X's source can never be offered again, but the client may hold the
// predecessor's frame: X becomes held (hold(P, N) in the snapshot, P kept) and no longer keeps the
// consumer it no longer needs.
func TestRecoveryHarnessTeardownReachesAnUninstalledEntry(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: "fw-harness-teardown-owed", topic: "fw/hto"}
	defer func() { testMQTTShutdownServer(h.s) }()
	conn, sess, pi := testDrainSetup(t, s, o, h.id, h.topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	gen, nonce := sess.gen, sess.pendingPublish[pi].regNonce
	sess.mu.Unlock()
	if _, err := sess.jsa.storeMsg(mqttInflightSubject(getHash(h.id), gen, pi+7), -1, []byte("not a register")); err != nil {
		t.Fatalf("fixture: planting an unreadable register: %v", err)
	}
	testDrainReconnect(t, o, h.id, conn)
	defer conn.c.Close()
	rs := h.session()
	rs.mu.Lock()
	owed := rs.fastRecoveryNamesLocked(dur, 0) && rs.pendingPublish[pi] == nil
	rs.mu.Unlock()
	if !owed {
		t.Fatal("fixture: X is not owed uninstalled after the resume")
	}
	h.configureDrainingOff()
	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: h.topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, conn.c, nil, conn.r)
	entries, kept := h.atPI(pi)
	if len(entries) != 1 || entries[0].D != mqttQoS1CkHold || entries[0].N != nonce || !kept {
		t.Fatalf("after the teardown X at %d is %+v (allocator keeps it: %v), want exactly hold(%d, %s) kept", pi, entries, kept, pi, nonce)
	}
	rs.mu.Lock()
	held := rs.fastRecoveryNamesLocked(dur, 0)
	rs.mu.Unlock()
	if held {
		t.Fatal("the held entry still keeps the torn-down consumer")
	}
}

// TestRecoveryHarnessServingConnectionInstallsWhenItsOldSectionEnds (T2, the serving connection): X's
// frame went out on binding A and A's send section is still open when the client resumes on B. The
// accepted checkpoint names X; B's restore keeps X owed (A's section holds its identifier). When A's
// section ends, on B's watch, X is installed at its identifier and resent on B with DUP, no reconnect.
func TestRecoveryHarnessServingConnectionInstallsWhenItsOldSectionEnds(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-harness-old-section", "fw/hos"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: topic, qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)
	written, release := make(chan uint16, 1), make(chan struct{})
	var armed atomic.Bool
	mqttTestFastSectionWrittenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs.id != id || !armed.CompareAndSwap(false, true) {
			return
		}
		written <- hpi
		<-release
	})
	t.Cleanup(func() { mqttTestFastSectionWrittenHook.Set(nil) })
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, []byte("x"))
	var pi uint16
	select {
	case pi = <-written:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: X's send section never wrote its frame")
	}
	// Resume on B while A's section is still open: the resume's pre-accept flush lands A's final
	// snapshot, which names X (its frame was consumed), and B accepts it.
	// The takeover waits for A's section only up to the write deadline, then proceeds with it open.
	prevDeadline := mqttWriteDeadline.Get()
	mqttWriteDeadline.Set(300 * time.Millisecond)
	t.Cleanup(func() { mqttWriteDeadline.Set(prevDeadline) })
	c.Close()
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mqttWriteDeadline.Set(prevDeadline)
	rs := testMQTTResidentSession(t, s, id)
	rs.mu.Lock()
	cur := rs.pendingPublish[pi]
	owed := cur != nil && cur.sendNonce != _EMPTY_
	rs.mu.Unlock()
	rec := testRecoveryOwes(rs)
	if !owed || !rec {
		t.Fatalf("fixture: X is not owed with A's section holding its identifier at the resume: %+v (owed %v)", cur, rec)
	}
	releaseOnce.Do(func() { close(release) })
	if got := testMQTTCheckPubMsgNoAck(t, c2, r2, topic, mqttPubQos1|mqttPubFlagDup, []byte("x")); got != pi {
		t.Fatalf("X was resent on B at %d, want its identifier %d", got, pi)
	}
}

// TestRecoveryHarnessDrainRetiresAfterADeniedDeliverysLastOwnerLeaves (T5): X went out on the fast path
// and the client unsubscribed, so a drain holds X's durable (fast-held by X). X's delivery is then
// denied: the frame consumed here leaves a Fast Hold, still holding the durable. The client's PUBACK
// releases the hold, X's last fast owner: the drain retires, its omission is stored, and its consumer
// is deleted.
func TestRecoveryHarnessDrainRetiresAfterADeniedDeliverysLastOwnerLeaves(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-harness-deny-retire", "fw/hdr"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	defer conn.c.Close()
	dur := testOnlyConsumerDurable(t, sess)
	asm := testMQTTGetAccountSessionManager(t, s, id)
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	sseq := x.sseq
	drained := sess.drainByDur[dur] != nil
	sess.mu.Unlock()
	if !drained {
		t.Fatal("fixture: no drain over X's durable")
	}
	reply := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.%d.0", mqttStreamName, dur, sseq, sseq, time.Now().UnixNano())
	sess.releaseTransmittedIdentifier(testMQTTGetClient(t, s, id), dur, reply) // the denial's production entry
	sess.mu.Lock()
	hold := sess.pendingPublish[pi]
	still := sess.drainByDur[dur] != nil
	sess.mu.Unlock()
	if hold == nil || !hold.fastHold || !still {
		t.Fatalf("fixture: after the denial X is %+v and the drain is kept %v, want a Fast Hold and the drain", hold, still)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	checkFor(t, 15*time.Second, 50*time.Millisecond, func() error {
		ps, _ := testLoadSessRecordByHash(t, asm, getHash(id))
		if ps == nil {
			return errors.New("no record")
		}
		for _, d := range ps.Drains {
			if d != nil && d.Cons != nil && d.Cons.Durable == dur {
				return errors.New("the stored record still names the drain")
			}
		}
		if _, err := sess.jsa.lookupConsumer(mqttStreamName, dur); err == nil || isErrorOtherThan(err, JSConsumerNotFoundErr) {
			return fmt.Errorf("the drain's consumer is not deleted yet (%v)", err)
		}
		return nil
	})
}

// TestRecoveryHarnessTornDownDeliveryIsNotReinstalledByAWarmResume (H-14): restored X, not yet resent,
// is turned into its own hold by a configured-off teardown; a warm resume then accepts the stored
// bytes (open X or its hold). X's delivery route is gone: the resume must not install X again.
func TestRecoveryHarnessTornDownDeliveryIsNotReinstalledByAWarmResume(t *testing.T) {
	testHoldRestoredHints(t) // X must stay unsent on the resumed binding until the teardown
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: "fw-harness-teardown-warm", topic: "fw/htw"}
	defer func() { testMQTTShutdownServer(h.s) }()
	c, r, pi, _ := h.restoredUnsent(0)
	h.configureDrainingOff()
	testMQTTSubV5(t, c, r, 2, []mqttV5SubFilter{{topic: h.topic, opts: 0}})
	if entries, _ := h.atPI(pi); len(entries) != 1 || entries[0].D != mqttQoS1CkHold {
		t.Fatalf("fixture: X at %d is %+v after the teardown, want its hold", pi, entries)
	}
	c.Close()
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: h.id, props: pw.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if present, rc, _ := testMQTTReadConnAckV5(t, r2); rc != mqttReasonSuccess || !present {
		t.Fatalf("resume: reason %#x, session present %v", rc, present)
	}
	entries, _ := h.atPI(pi)
	for _, e := range entries {
		if e.D == mqttQoS1CkOpen {
			t.Fatalf("the warm resume made the torn-down X open again at %d: %+v", pi, entries)
		}
	}
	sess := h.session()
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if x != nil && x.kind == mqttPendingFast {
		t.Fatalf("the warm resume reinstalled the torn-down X at %d: %+v", pi, x)
	}
}

// TestRecoveryHarnessOversizedRestoredDeliveryDoesNotStallItsDurable: an MQTT 5 client resumes with a
// Maximum Packet Size restored X no longer fits, and spare Receive Maximum. X's resend is refused on
// this binding; X keeps its identifier and its checkpoint entry (the client may hold an earlier frame
// of it), but a later message of the same subscription that fits is delivered here, not withheld
// behind X for the life of the connection.
func TestRecoveryHarnessOversizedRestoredDeliveryDoesNotStallItsDurable(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: "fw-harness-oversized", topic: "fw/hz"}
	defer func() { testMQTTShutdownServer(h.s) }()
	c, r, pi, nonce := h.restoredUnsent(16) // X ("payload") no longer fits; Y ("y") does
	defer c.Close()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: h.id + "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, h.topic, 1, []byte("y"))
	tp, payload, _, gotPI, ok := testMQTTTryReadPublishV5(r, 15*time.Second)
	if !ok || tp != h.topic || string(payload) != "y" {
		t.Fatalf("the message that fits was not delivered behind the oversized X: %q %q (ok %v)", tp, payload, ok)
	}
	if gotPI == pi {
		t.Fatalf("Y took X's identifier %d", pi)
	}
	entries, kept := h.atPI(pi)
	if !kept || len(entries) != 1 || entries[0].N != nonce || entries[0].D != mqttQoS1CkOpen {
		t.Fatalf("X at %d lost its identifier or its checkpoint entry: %+v (kept %v)", pi, entries, kept)
	}
}

// TestRecoveryHarnessLandingKeepsAProofItsBytesStillName (consult 26, the landing cut): restored X's
// resend section is open when the floor proves X's source settled; the proof's snapshot is sampled
// while X's projection is resident, so it names X open. Before it lands, the section ends with no
// frame (this binding's Maximum Packet Size refuses X) and the projection leaves. That landing must
// not retire the proof: its own bytes still name X, and a warm resume whose final flush fails accepts
// exactly them. The resume must not restore X over its proof.
func TestRecoveryHarnessLandingKeepsAProofItsBytesStillName(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	h := &testRecHarness{t: t, s: s, o: o, id: "fw-harness-landing-cut", topic: "fw/hl"}
	defer func() { testMQTTShutdownServer(h.s) }()
	var log testFastOfferLog
	log.recordOffersOf(t, h.id)
	opened, release := make(chan struct{}), make(chan struct{})
	var openOnce, releaseOnce sync.Once
	var resumed atomic.Bool // the first delivery, before the restart, opens a section too
	mqttTestFastSectionOpenHook.Set(func(hs *mqttSession, _ uint16) {
		if hs.id != h.id || !resumed.Load() {
			return
		}
		openOnce.Do(func() {
			close(opened)
			<-release
		})
	})
	t.Cleanup(func() {
		mqttTestFastSectionOpenHook.Set(nil)
		releaseOnce.Do(func() { close(release) })
	})
	c, _, pi, nonce := h.restoredUnsent(16) // X ("payload") never fits this binding
	defer c.Close()
	resumed.Store(true)
	reofferAwait(t, opened, "x's resend section open")
	sess := h.session()
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	dur, seqX, gen := x.jsDur, x.sseq, sess.gen
	sess.mu.Unlock()
	atRest := func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if w := sess.fastCkWriterLocked(); w.dirty || w.retrying {
			return errors.New("the checkpoint writer is not at rest")
		}
		return nil
	}
	checkFor(t, 10*time.Second, 20*time.Millisecond, atRest)
	ckSubj := mqttQoS1CheckpointSubject(getHash(h.id), gen)
	var armed, failing atomic.Bool
	held, land := make(chan struct{}), make(chan struct{})
	var landOnce sync.Once
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if subject != ckSubj {
			return nil
		}
		if failing.Load() {
			return errors.New("the checkpoint store is unavailable")
		}
		if armed.CompareAndSwap(true, false) {
			close(held)
			<-land
		}
		return nil
	})
	t.Cleanup(func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		landOnce.Do(func() { close(land) })
	})
	armed.Store(true)
	sess.jsa.sendAck(log.await(t, seqX)) // confirmed elsewhere: the floor passes X
	reofferAwait(t, held, "the proof's snapshot is being stored")
	sess.mu.Lock()
	rec := sess.recLocked(dur, seqX)
	proven := rec != nil && rec.state == mqttRecProven
	sess.mu.Unlock()
	if !proven {
		t.Fatalf("fixture: the snapshot being stored was not the proof's: %+v", rec)
	}
	failing.Store(true) // every later write fails, the resume's final flush included
	releaseOnce.Do(func() { close(release) })
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if cur := sess.pendingPublish[pi]; cur != nil && cur.regNonce == nonce {
			return errors.New("x's refused section has not ended yet")
		}
		return nil
	})
	landOnce.Do(func() { close(land) })
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.D == mqttQoS1CkOpen && e.P == pi && e.N == nonce {
				return true
			}
		}
		return false
	})
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if w := sess.fastCkWriterLocked(); w.retrying && w.covered < sess.fastRev.Load() {
			return errors.New("the landing is not recorded yet")
		}
		return nil
	})
	time.Sleep(200 * time.Millisecond) // the landing's bookkeeping runs right after the store answers
	sess.mu.Lock()
	rec = sess.recLocked(dur, seqX)
	sess.mu.Unlock()
	if rec == nil || rec.state != mqttRecProven {
		t.Fatalf("the landing of bytes that still name X retired X's proof: %+v", rec)
	}
	c.Close()
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: h.id, props: pw.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if present, rc, _ := testMQTTReadConnAckV5(t, r2); rc != mqttReasonSuccess || !present {
		t.Fatalf("resume: reason %#x, session present %v", rc, present)
	}
	rs := h.session()
	rs.mu.Lock()
	cur := rs.pendingPublish[pi]
	names := rs.fastRecoveryNamesLocked(dur, seqX)
	rs.mu.Unlock()
	if (cur != nil && cur.kind == mqttPendingFast && cur.regNonce == nonce) || names {
		t.Fatalf("the warm resume restored X at %d over its proof: %+v (recovery names it %v)", pi, cur, names)
	}
}
