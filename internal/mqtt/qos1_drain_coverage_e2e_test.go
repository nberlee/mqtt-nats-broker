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
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestQoS1FastUnsubscribeCoversItsDurableBeforeTheDrainCommits (plan C, T1b/T1c): an UNSUBSCRIBE over a
// durable with a consumed, unacknowledged fast delivery X lands a checkpoint covering X before its
// record stops naming the subscription; the drain it commits names no fast delivery. After a crash
// the checkpoint alone restores X at its identifier and the restricted drain resends it with DUP.
// Every checkpoint write before the UNSUBSCRIBE fails here, so only the packet's own coverage can
// carry X.
func TestQoS1FastUnsubscribeCoversItsDurableBeforeTheDrainCommits(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "fw-cover-drain", "fw/cd"
	// The ONLY checkpoint write that may land is the coverage gate's own, made before the packet's
	// membership save begins: every other writer's write (a background retrier before or during the
	// packet) fails, and once the membership save begins nothing lands, so no later writer can
	// repair the image the crash below reads.
	var window atomic.Int32 // 0 before the gate, 1 gate open, 2 membership save begun
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if !strings.Contains(subject, getHash(id)) {
			return nil
		}
		buf := make([]byte, 1<<16)
		ownWrite := strings.Contains(string(buf[:runtime.Stack(buf, false)]), "coverFastBeforeDrain")
		if window.Load() == 1 && ownWrite {
			return nil
		}
		return errors.New("test: only the coverage gate's own write, before the membership save, may land")
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	mqttTestFastCoverageHook.Set(func(*mqttSession) { window.CompareAndSwap(0, 1) })
	t.Cleanup(func() { mqttTestFastCoverageHook.Set(nil) })
	saveHook := func(*mqttSession) error {
		window.CompareAndSwap(1, 2) // the membership save begins
		return nil
	}
	mqttTestSessSaveHookV.Store(&saveHook)
	t.Cleanup(func() { mqttTestSessSaveHookV.Store(nil) })
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if x == nil || x.kind != mqttPendingFast || !x.fast.consumedHere() {
		t.Fatalf("fixture: no consumed fast delivery at %d: %+v", pi, x)
	}
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	// At the membership boundary the stored checkpoint already names X.
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	ck, err := sess.jsa.loadQoS1Checkpoint(getHash(id), gen)
	if err != nil {
		t.Fatalf("reading the checkpoint: %v", err)
	}
	named := false
	for _, e := range ck.Body.E {
		named = named || (e.D == mqttQoS1CkOpen && e.P == pi && e.U == dur)
	}
	if !named {
		t.Fatalf("the UNSUBSCRIBE committed while the stored checkpoint did not name X at %d: %+v", pi, ck.Body.E)
	}
	// The drain the record names claims no fast delivery.
	ps, _ := testLoadSessRecordByHash(t, testMQTTGetAccountSessionManager(t, s, id), getHash(id))
	if ps == nil {
		t.Fatal("fixture: no session record")
	}
	found := false
	for _, d := range ps.Drains {
		if d != nil && d.Cons != nil && d.Cons.Durable == dur {
			found = true
			for _, e := range d.Started {
				if e.Fast || e.PI == pi {
					t.Fatalf("the drain record names the fast delivery: %+v", e)
				}
			}
		}
	}
	if !found {
		t.Fatalf("the record names no drain for %q", dur)
	}
	conn.c.Close()
	s = testRestartPreservingStore(t, s, o)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	if got := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1|mqttPubFlagDup, []byte("payload")); got != pi {
		t.Fatalf("after the crash X came back at %d, want its identifier %d", got, pi)
	}
}

// TestQoS1FastRecoveryBarrierKeepsAnUninstalledEntryOwned (plan C, T2): a resume whose identifier
// inventory is incomplete installs no checkpoint entry, and the recovery barrier keeps the accepted
// checkpoint the owner of the delivery it names: the checkpoint is not replaced, the drain over its
// durable acknowledges none of its re-offers and is not removed. Once a later resume completes the
// inventory, the delivery is restored at its identifier and resent with DUP.
func TestQoS1FastRecoveryBarrierKeepsAnUninstalledEntryOwned(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-recovery-barrier", "fw/rb"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	bad := mqttInflightSubject(getHash(id), gen, pi+7)
	planted, err := sess.jsa.storeMsg(bad, -1, []byte("not a register"))
	if err != nil {
		t.Fatalf("fixture: planting an unreadable register: %v", err)
	}
	testDrainReconnect(t, o, id, conn)
	rs := testMQTTResidentSession(t, s, id)
	ck0, err := rs.jsa.loadQoS1Checkpoint(getHash(id), gen)
	if err != nil {
		t.Fatalf("fixture: reading the accepted checkpoint: %v", err)
	}
	armed := testRecoveryOwes(rs)
	rs.mu.Lock()
	installed := rs.pendingPublish[pi] != nil
	rs.mu.Unlock()
	if !armed || installed {
		t.Fatalf("fixture: barrier armed %v, entry installed %v over an incomplete inventory", armed, installed)
	}
	// Several AckWaits of re-offers: none is acknowledged away, the drain stays, the checkpoint stays.
	testMQTTExpectNothingFor(t, conn.r, 3*time.Second)
	rs.mu.Lock()
	drained := rs.drainByDur[dur] != nil
	rs.mu.Unlock()
	if !drained {
		t.Fatal("the drain over the barrier's durable was removed")
	}
	// The stored checkpoint keeps naming X through every write meanwhile (the barrier's entries are
	// carried into each snapshot).
	ck, err := rs.jsa.loadQoS1Checkpoint(getHash(id), gen)
	if err != nil {
		t.Fatalf("reading the checkpoint: %v", err)
	}
	named := false
	for _, e := range ck.Body.E {
		named = named || (e.D == mqttQoS1CkOpen && e.P == pi && e.U == dur)
	}
	if !named {
		t.Fatalf("the stored checkpoint (seq %d, was %d) lost the barrier's entry at %d: %+v", ck.Seq, ck0.Seq, pi, ck.Body.E)
	}
	// The inventory completes on the next resume: the delivery comes back at its identifier.
	if err := rs.jsa.deleteMsg(mqttSessStreamName, planted.Sequence, true); err != nil {
		t.Fatalf("fixture: removing the unreadable register: %v", err)
	}
	testDrainReconnect(t, o, id, conn)
	defer conn.c.Close()
	if got := testMQTTCheckPubMsgNoAck(t, conn.c, conn.r, topic, mqttPubQos1|mqttPubFlagDup, []byte("payload")); got != pi {
		t.Fatalf("after the inventory completed the delivery came back at %d, want %d", got, pi)
	}
}

// TestQoS1FastUnsubscribeFailsWhenItsCoverageCannotLand (plan C, T1a): with every checkpoint write
// of the session failing, an UNSUBSCRIBE over a durable holding a consumed, unacknowledged fast
// delivery X cannot cover it, so the packet fails (a 3.1.1 session is closed) and the record keeps
// naming the subscription: no drain was committed over an X no store names.
func TestQoS1FastUnsubscribeFailsWhenItsCoverageCannotLand(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-cover-fails", "fw/cf"
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if strings.Contains(subject, getHash(id)) {
			return errors.New("test: every checkpoint write of this session fails")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	x := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if x == nil || x.kind != mqttPendingFast || !x.fast.consumedHere() {
		t.Fatalf("fixture: no consumed fast delivery at %d: %+v", pi, x)
	}
	asm := testMQTTGetAccountSessionManager(t, s, id)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketUnsub | mqttUnsubscribeFlags)
	w.WriteVarInt(2 + 2 + len(topic))
	w.WriteUint16(1)
	w.WriteString(topic)
	if _, err := testMQTTWrite(conn.c, w.Bytes()); err != nil {
		t.Fatalf("writing the UNSUBSCRIBE: %v", err)
	}
	testMQTTExpectDisconnect(t, conn.c)
	ps, _ := testLoadSessRecordByHash(t, asm, getHash(id))
	if ps == nil {
		t.Fatal("fixture: no session record")
	}
	for _, d := range ps.Drains {
		if d != nil && d.Cons != nil && d.Cons.Durable == dur {
			t.Fatalf("a drain over %q was committed with X uncovered: %+v", dur, d)
		}
	}
	routed := false
	for _, cc := range ps.Cons {
		routed = routed || (cc != nil && cc.Durable == dur)
	}
	if !routed {
		t.Fatalf("the record stopped naming the subscription's consumer %q", dur)
	}
}

// TestQoS1FastRecoveryReplayHoldsItsReceiveMaximumUnit (plan C, T4 at Receive Maximum 1): a delivery
// X the recovery barrier owes the client occupies its Receive Maximum unit before it is installed,
// so a fresh Y offered meanwhile is not admitted into the unit X's replay needs. Once the inventory
// completes, X is resent at its identifier first, and Y follows only after X is acknowledged.
func TestQoS1FastRecoveryReplayHoldsItsReceiveMaximumUnit(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic, ytopic = "fw-recovery-rm", "fw/rr", "fw/rr-y"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: ytopic, qos: 1}}, []byte{1})
	testMQTTUnsub(t, 3, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	planted, err := sess.jsa.storeMsg(mqttInflightSubject(getHash(id), gen, pi+7), -1, []byte("not a register"))
	if err != nil {
		t.Fatalf("fixture: planting an unreadable register: %v", err)
	}
	connectRM1 := func() (net.Conn, *mqttReader) {
		pw := newMQTTWriter(0)
		pw.WriteByte(mqttPropSessionExpiry)
		pw.WriteUint32(3600) // a resume must not end the session at its close
		props := append(mqttV5ConnPropsReceiveMax(1), pw.Bytes()...)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: props}, o.MQTT.Host, o.MQTT.Port)
		if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess || !present {
			t.Fatalf("resume: reason %#x, session present %v", rc, present)
		}
		return c, r
	}
	conn.c.Close()
	c, r := connectRM1()
	rs := testMQTTResidentSession(t, s, id)
	armed := testRecoveryOwes(rs)
	if !armed {
		t.Fatal("fixture: no recovery barrier over the incomplete inventory")
	}
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, ytopic, 1, []byte("y"))
	if tp, _, _, gotPI, ok := testMQTTTryReadPublishV5(r, 3*time.Second); ok {
		t.Fatalf("a fresh delivery (%s at %d) took the Receive Maximum unit the barrier's replay holds", tp, gotPI)
	}
	if err := rs.jsa.deleteMsg(mqttSessStreamName, planted.Sequence, true); err != nil {
		t.Fatalf("fixture: removing the unreadable register: %v", err)
	}
	c.Close()
	c, r = connectRM1()
	defer c.Close()
	tp, _, _, gotPI, ok := testMQTTTryReadPublishV5(r, 5*time.Second)
	if !ok || tp != topic || gotPI != pi {
		t.Fatalf("first delivery after the inventory completed: %q at %d (ok %v), want X on %q at %d", tp, gotPI, ok, topic, pi)
	}
	if tp, _, _, gotPI, ok := testMQTTTryReadPublishV5(r, 1500*time.Millisecond); ok {
		t.Fatalf("%s at %d was delivered while X still held the only Receive Maximum unit", tp, gotPI)
	}
	testMQTTSendPubAck(t, c, pi)
	if tp, _, _, _, ok := testMQTTTryReadPublishV5(r, 5*time.Second); !ok || tp != ytopic {
		t.Fatalf("after X's PUBACK: %q (ok %v), want Y on %q", tp, ok, ytopic)
	}
}

// TestQoS1FastRecoveryEntryOccupiesAReceiveMaximumUnit: an open entry a recovery barrier still owes
// the client counts one Receive Maximum unit until it is installed (then its resident entry counts
// it), so no fresh delivery is admitted into the unit its replay needs. A Fast Hold counts nothing.
func TestQoS1FastRecoveryEntryOccupiesAReceiveMaximumUnit(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id = "fw-recovery-occupancy"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	sess := testMQTTResidentSession(t, s, id)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	base := sess.receiveMaxOccupancyLocked()
	testArmRecovery(sess, mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4242, N: testQoS1CkNonce('a'), U: "dur", Q: 9},
		mqttQoS1CheckpointEntry{D: mqttQoS1CkHold, P: 4243, N: testQoS1CkNonce('b')})
	defer func() { sess.fastRec = nil }()
	if got := sess.receiveMaxOccupancyLocked(); got != base+1 {
		t.Fatalf("occupancy %d with an uninstalled barrier entry, want %d", got, base+1)
	}
	sess.rmax = uint16(base + 1)
	if got := sess.capacityAvailableLocked(); got != 0 {
		t.Fatalf("capacity %d at Receive Maximum %d with the barrier's replay owed, want 0", got, sess.rmax)
	}
	// And a blocked entry does not close the licence for the session's other deliveries: an
	// installed restored delivery's resend, or an unrelated durable's, proceeds beside it.
	if !sess.fastLicenceAllowedLocked(sess.c) {
		t.Fatal("one blocked recovery entry closed the fast licence for every other delivery")
	}
	sess.fastRestorePending = true
	if sess.fastLicenceAllowedLocked(sess.c) {
		t.Fatal("a fast licence was allowed before the resume's restore read the checkpoint")
	}
	sess.fastRestorePending = false
}

// TestADrainRemovalMarkIsNotALandedOmission: a removal mark is an intent until its owning save has a
// verdict. A second caller reaching an empty drain while that save is in flight disposes nothing:
// after a definite failure took the mark back it leaves the drain referenced, and only a mark that
// survived a settled record retires it.
func TestADrainRemovalMarkIsNotALandedOmission(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-removal-mark", "fw/rmk"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	defer conn.c.Close()
	dur := testOnlyConsumerDurable(t, sess)
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	sess.mu.Lock()
	d := sess.drainByDur[dur]
	sess.mu.Unlock()
	if d == nil {
		t.Fatal("fixture: no drain held over the fast delivery's durable")
	}
	drainOf := func() *mqttDrain {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.drainByDur[dur]
	}
	// The owning save in flight: its transaction holds the record fence, its mark is set.
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	d.removalMarked = true
	sess.mu.Unlock()
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.pendingPublish[pi] != nil {
			return errors.New("X still resident")
		}
		return nil
	})
	done := make(chan struct{})
	go func() { sess.finishDrainIfEmpty(nil, d); close(done) }()
	select {
	case <-done:
		t.Fatal("the second caller decided on the mark while its owning save had no verdict")
	case <-time.After(300 * time.Millisecond):
	}
	// The save definitely failed: the mark comes off inside the fence.
	sess.mu.Lock()
	d.removalMarked = false
	sess.mu.Unlock()
	if err := sess.endRecordTx(tok); err != nil {
		t.Fatalf("fixture: ending the owning transaction: %v", err)
	}
	<-done
	if drainOf() != d {
		t.Fatal("the second caller retired the drain on an omission that never landed")
	}
	// A mark that survives a settled record is a landed omission: the same caller retires it.
	tok = sess.beginRecordTx()
	sess.mu.Lock()
	d.removalMarked = true
	sess.mu.Unlock()
	if _, err := sess.saveClassified(tok); err != nil {
		t.Fatalf("fixture: landing the omission: %v", err)
	}
	if err := sess.endRecordTx(tok); err != nil {
		t.Fatalf("fixture: ending the landing transaction: %v", err)
	}
	sess.finishDrainIfEmpty(nil, d)
	if drainOf() == d {
		t.Fatal("a landed omission did not retire the empty drain")
	}
}

// TestQoS1FastRecoveryEntryEndsOnItsSourceProof: an entry the recovery barrier holds uninstalled ends
// on proof about its source, here its consumer's authoritative deletion: the barrier disarms, the
// next checkpoint omits the entry, and nothing of it is resent.
func TestQoS1FastRecoveryEntryEndsOnItsSourceProof(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-recovery-proof", "fw/rp"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	if _, err := sess.jsa.storeMsg(mqttInflightSubject(getHash(id), gen, pi+7), -1, []byte("not a register")); err != nil {
		t.Fatalf("fixture: planting an unreadable register: %v", err)
	}
	testDrainReconnect(t, o, id, conn)
	defer conn.c.Close()
	rs := testMQTTResidentSession(t, s, id)
	armed := testRecoveryOwes(rs)
	if !armed {
		t.Fatal("fixture: no recovery barrier over the incomplete inventory")
	}
	if _, err := rs.jsa.deleteConsumer(mqttStreamName, dur, false, mqttDeleteForeground); err != nil {
		t.Fatalf("fixture: deleting the source consumer: %v", err)
	}
	checkFor(t, 20*time.Second, 100*time.Millisecond, func() error {
		if testRecoveryOwes(rs) {
			return errors.New("the recovery set still owes the entry")
		}
		return nil
	})
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		ck, err := rs.jsa.loadQoS1Checkpoint(getHash(id), gen)
		if err != nil {
			return err
		}
		for _, e := range ck.Body.E {
			if e.D == mqttQoS1CkOpen && e.U == dur {
				return fmt.Errorf("the checkpoint still names %+v", e)
			}
		}
		return nil
	})
}

// TestQoS1FastRecoveryWithholdsAMappedSourceByItsExactIdentity: a source the barrier names stays
// withheld even while another allocation maps it (a demoted reservation at another identifier): only
// the barrier's own entry, installed at its accepted identifier, may carry its redelivery.
func TestQoS1FastRecoveryWithholdsAMappedSourceByItsExactIdentity(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, dur = "fw-recovery-mapped", "dur-mapped"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	sess := testMQTTResidentSession(t, s, id)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	testArmRecovery(sess, mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4242, N: testQoS1CkNonce('m'), U: dur, Q: 9})
	defer func() { sess.fastRec = nil }()
	if sess.cpending == nil {
		sess.cpending = make(map[string]map[uint64]uint16)
	}
	sess.cpending[dur] = map[uint64]uint16{9: 777}
	if sess.pendingPublish == nil {
		sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	sess.pendingPublish[777] = &mqttPending{kind: mqttPendingHold, jsDur: dur, sseq: 9}
	defer func() { delete(sess.pendingPublish, 777); delete(sess.cpending, dur) }()
	if !sess.withholdForFastRecoveryLocked(dur, 9, "reply") {
		t.Fatal("an offer of a barrier-named source went on because another allocation maps it")
	}
}

// TestQoS1FastRecoveryDoesNotTakeADemotedReservationForItsEntry: a reservation at the barrier entry's
// identifier carrying its nonce, but no longer a fast allocation, is not the entry installed: the
// barrier keeps owning the delivery rather than disarming over a reservation that will never resend it.
func TestQoS1FastRecoveryDoesNotTakeADemotedReservationForItsEntry(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, dur = "fw-recovery-demoted", "dur-demoted"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	sess := testMQTTResidentSession(t, s, id)
	nonce := testQoS1CkNonce('d')
	sess.mu.Lock()
	defer sess.mu.Unlock()
	testArmRecovery(sess, mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4244, N: nonce, U: dur, Q: 9})
	defer func() { sess.fastRec = nil }()
	if sess.cpending == nil {
		sess.cpending = make(map[string]map[uint64]uint16)
	}
	sess.cpending[dur] = map[uint64]uint16{9: 4244}
	if sess.pendingPublish == nil {
		sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	sess.pendingPublish[4244] = &mqttPending{kind: mqttPendingHold, jsDur: dur, sseq: 9, regNonce: nonce}
	defer func() { delete(sess.pendingPublish, 4244); delete(sess.cpending, dur) }()
	sess.maybeCompleteFastRecoveryLocked()
	if rec := sess.recLocked(dur, 9); rec == nil || rec.state != mqttRecBlocked {
		t.Fatal("the recovery set took a demoted reservation for its installed entry")
	}
}

// TestQoS1FastUnsubscribeCoverageSurvivesACrashBeforeTheRecord (T1b): the UNSUBSCRIBE's coverage
// write lands and the broker crashes before its membership record does (the record save fails, and
// nothing else lands). The live membership routes X after the restart, and the checkpoint alone
// restores X at its identifier: it is resent with DUP.
func TestQoS1FastUnsubscribeCoverageSurvivesACrashBeforeTheRecord(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "fw-cover-pre-record", "fw/cpr"
	var window atomic.Int32 // 0 before the gate, 1 gate open, 2 membership save begun
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if !strings.Contains(subject, getHash(id)) {
			return nil
		}
		buf := make([]byte, 1<<16)
		if window.Load() == 1 && strings.Contains(string(buf[:runtime.Stack(buf, false)]), "coverFastBeforeDrain") {
			return nil
		}
		return errors.New("test: only the coverage gate's own write may land")
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	mqttTestFastCoverageHook.Set(func(*mqttSession) { window.CompareAndSwap(0, 1) })
	t.Cleanup(func() { mqttTestFastCoverageHook.Set(nil) })
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	saveHook := func(hs *mqttSession) error {
		if hs == sess && (window.CompareAndSwap(1, 2) || window.Load() == 2) {
			return errors.New("test: the broker crashes before the membership record lands")
		}
		return nil
	}
	mqttTestSessSaveHookV.Store(&saveHook)
	t.Cleanup(func() { mqttTestSessSaveHookV.Store(nil) })
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketUnsub | mqttUnsubscribeFlags)
	w.WriteVarInt(2 + 2 + len(topic))
	w.WriteUint16(1)
	w.WriteString(topic)
	if _, err := testMQTTWrite(conn.c, w.Bytes()); err != nil {
		t.Fatalf("writing the UNSUBSCRIBE: %v", err)
	}
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if window.Load() != 2 {
			return errors.New("the membership save has not begun")
		}
		return nil
	})
	conn.c.Close()
	s = testRestartPreservingStore(t, s, o)
	mqttTestSessSaveHookV.Store(nil)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	if got := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1|mqttPubFlagDup, []byte("payload")); got != pi {
		t.Fatalf("after the crash X came back at %d, want its identifier %d", got, pi)
	}
}
