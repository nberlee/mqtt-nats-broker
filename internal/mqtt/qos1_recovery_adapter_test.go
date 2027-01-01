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
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/nats-io/nats.go"
)

// testRecoveryObservation is what the recovery model is compared against after an event: the
// canonical bytes the real snapshot encodes to, the Receive Maximum occupancy, and the source
// mappings of the session.
type testRecoveryObservation struct {
	entries   []mqttQoS1CheckpointEntry
	encodeErr error
	occupancy int
	mapped    map[mqttDeferredKey]uint16
}

func testObserveRecovery(sess *mqttSession) testRecoveryObservation {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	o := testRecoveryObservation{entries: sess.fastCkSnapshotLocked(), occupancy: sess.receiveMaxOccupancyLocked(),
		mapped: map[mqttDeferredKey]uint16{}}
	_, o.encodeErr = mqttEncodeQoS1Checkpoint(&mqttQoS1Checkpoint{T: "observed", E: o.entries})
	for dur, seqs := range sess.cpending {
		for q, pi := range seqs {
			o.mapped[mqttDeferredKey{jsDur: dur, sseq: q}] = pi
		}
	}
	return o
}

// TestRestoredDeliveryPurgedByATeardownBecomesItsOwnHold: a restored delivery X at P, not yet resent on
// the resumed binding, whose consumer a configured-off QoS 0 downgrade tears down, changes its OWN
// disposition: the checkpoint names exactly hold(P, N) for it (never an open entry beside a hold at the
// same identifier), it still occupies its Receive Maximum unit, and its source mapping is gone.
func TestRestoredDeliveryPurgedByATeardownBecomesItsOwnHold(t *testing.T) {
	testHoldRestoredHints(t) // X must stay unsent on the resumed binding until the teardown
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second // no re-offer of X inside the test
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "fw-purge-own-hold", "fw/poh"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	nonce := sess.pendingPublish[pi].regNonce
	sess.mu.Unlock()
	testMQTTFlush(t, conn.c, nil, conn.r)
	conn.c.Close()
	s = testRestartPreservingStore(t, s, o)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	rs := testMQTTResidentSession(t, s, id)
	rs.mu.Lock()
	x := rs.pendingPublish[pi]
	rs.mu.Unlock()
	if x == nil || x.kind != mqttPendingFast || !x.fast.prev || x.fast.consumedHere() || x.regNonce != nonce {
		t.Fatalf("fixture: X is not installed unsent at %d: %+v", pi, x)
	}
	before := testObserveRecovery(rs)
	// Configured against draining: the messages stream imposes a consumer inactivity limit.
	nc, js := testRecoveryJS(t, s)
	defer nc.Close()
	si, err := js.StreamInfo(mqttStreamName)
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = time.Hour
	if _, err := js.UpdateStream(&cfg); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	testMQTTSub(t, 2, c, r, []*mqttFilter{{filter: topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, c, nil, r)
	after := testObserveRecovery(rs)
	if after.encodeErr != nil {
		t.Fatalf("the snapshot after the teardown does not encode: %v (%+v)", after.encodeErr, after.entries)
	}
	var atP []mqttQoS1CheckpointEntry
	for _, e := range after.entries {
		if e.P == pi {
			atP = append(atP, e)
		}
	}
	if len(atP) != 1 || atP[0].D != mqttQoS1CkHold || atP[0].N != nonce {
		t.Fatalf("at %d the checkpoint names %+v, want exactly hold(%d, %s)", pi, atP, pi, nonce)
	}
	if after.occupancy != before.occupancy {
		t.Fatalf("Receive Maximum occupancy %d after the teardown, %d before: the hold keeps X's unit", after.occupancy, before.occupancy)
	}
	if got, ok := after.mapped[mqttDeferredKey{jsDur: dur, sseq: x.sseq}]; ok {
		t.Fatalf("X's source still maps to %d after its consumer was torn down", got)
	}
}

func testRecoveryJS(t *testing.T, s *Server) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	return nc, js
}

// TestDeniedRestoredDeliveryKeepsItsIdentifierUntilItsAckIsConfirmed: a restored delivery X not yet
// resent on the resumed binding whose delivery is then denied keeps its identifier, its Receive
// Maximum unit and its checkpoint entry while the source acknowledgement is unconfirmed (here: lost
// on the wire), is never sent, and leaves once a retried acknowledgement is confirmed.
func TestDeniedRestoredDeliveryKeepsItsIdentifierUntilItsAckIsConfirmed(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "fw-denied-restored", "fw/dr"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	sess.mu.Lock()
	nonce := sess.pendingPublish[pi].regNonce
	sess.mu.Unlock()
	testMQTTFlush(t, conn.c, nil, conn.r)
	conn.c.Close()
	s = testRestartPreservingStore(t, s, o)
	var deny, dropAcks atomic.Bool
	deny.Store(true)
	dropAcks.Store(true)
	mqttTestDenySubVerdictHook.Set(func(hc *client, subject string) (mqttSubDeliveryVerdict, bool) {
		if hc.mqtt != nil && hc.mqtt.cid == id && deny.Load() {
			return mqttSubDeliverDenied, true
		}
		return 0, false
	})
	t.Cleanup(func() { mqttTestDenySubVerdictHook.Set(nil) })
	mqttTestSourceAckDropHook.Set(func(string) bool { return dropAcks.Load() })
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	rs := testMQTTResidentSession(t, s, id)
	// The re-offer comes after AckWait and is denied; every acknowledgement is lost meanwhile.
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if x := rs.pendingPublish[pi]; x == nil || x.fast == nil || !x.fast.denied {
			return errors.New("X not denied yet")
		}
		return nil
	})
	obs := testObserveRecovery(rs)
	named := false
	for _, e := range obs.entries {
		named = named || (e.D == mqttQoS1CkOpen && e.P == pi && e.N == nonce)
	}
	if !named || obs.occupancy < 1 {
		t.Fatalf("while its acknowledgement is unconfirmed the denied X must keep its checkpoint entry and unit: %+v, occupancy %d",
			obs.entries, obs.occupancy)
	}
	testMQTTExpectNothingFor(t, r, 2*time.Second) // never sent
	dropAcks.Store(false)
	checkFor(t, 20*time.Second, 100*time.Millisecond, func() error {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if rs.pendingPublish[pi] != nil {
			return errors.New("X still held")
		}
		return nil
	})
}

// testRecoverySession is a resident, connected session with an empty recovery barrier armed for its
// generation and tenure, for the recovery decisions that read session state only.
func testRecoverySession(t *testing.T, id string) (*mqttSession, func()) {
	t.Helper()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	sess := testMQTTResidentSession(t, s, id)
	sess.mu.Lock()
	if sess.pendingPublish == nil {
		sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	sess.mu.Unlock()
	return sess, func() { c.Close(); testMQTTShutdownServer(s) }
}

func testArmRecovery(sess *mqttSession, entries ...mqttQoS1CheckpointEntry) {
	r := sess.recSetLocked()
	for _, e := range entries {
		if e.D == mqttQoS1CkOpen {
			r.bySrc[mqttDeferredKey{jsDur: e.U, sseq: e.Q}] = &mqttRecEntry{e: e, state: mqttRecBlocked}
		}
	}
}

// testRecoveryOwes reports a record the recovery set still owes (Blocked or Held).
func testRecoveryOwes(sess *mqttSession) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	owes := false
	sess.recEach(func(rec *mqttRecEntry) { owes = owes || rec.owed() })
	return owes
}

// TestRecoveryEntryIsChargedByItsOwnIdentity: a blocked recovery entry at P is charged one Receive
// Maximum unit unless a projection of that very entry (same identifier and nonce) is already
// charged; another exchange's projection at P never stands for it.
func TestRecoveryEntryIsChargedByItsOwnIdentity(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-rm-identity")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	base := sess.receiveMaxOccupancyLocked()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4300, N: testQoS1CkNonce('x'), U: "dur-id", Q: 5}
	testArmRecovery(sess, x)
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, 4300) }()
	other := &mqttPending{kind: mqttPendingOrdinary, jsDur: "dur-other", sseq: 1, regNonce: testQoS1CkNonce('o')}
	sess.pendingPublish[4300] = other
	if got := sess.receiveMaxOccupancyLocked(); got != base+2 {
		t.Fatalf("occupancy %d with X blocked behind another exchange at its identifier, want %d (both charged)", got, base+2)
	}
	own := mqttNewRestoredFastAllocation(x.U, x.Q, x.N, sess.gen)
	sess.pendingPublish[4300] = own
	if got := sess.receiveMaxOccupancyLocked(); got != base+1 {
		t.Fatalf("occupancy %d with X's own projection resident, want %d (charged once)", got, base+1)
	}
}

// TestLaterFirstDeliveryWaitsBehindABlockedEarlierSource: while the recovery barrier holds an
// earlier source of a durable, a later source's first delivery (unmapped, or a restored delivery not
// yet resent here) is withheld; a mapped exchange that acts (it may be what the earlier entry waits
// on) and an earlier source are not.
func TestLaterFirstDeliveryWaitsBehindABlockedEarlierSource(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-order-behind")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.piSpaceIncomplete = true // keep X blocked whatever the allocator would allow
	defer func() { sess.piSpaceIncomplete = false }()
	testArmRecovery(sess, mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4310, N: testQoS1CkNonce('e'), U: "dur-ord", Q: 5})
	defer func() { sess.fastRec = nil; sess.cpending = nil; delete(sess.pendingPublish, 4311) }()
	if !sess.withholdForFastRecoveryLocked("dur-ord", 6, "r6") {
		t.Fatal("a later source's first delivery went ahead of the blocked earlier one")
	}
	if sess.withholdForFastRecoveryLocked("dur-ord", 4, "r4") {
		t.Fatal("an EARLIER source was held behind a later blocked one")
	}
	sess.cpending = mqttConsumerPending{"dur-ord": {7: 4311}}
	sess.pendingPublish[4311] = mqttNewRestoredFastAllocation("dur-ord", 7, testQoS1CkNonce('y'), sess.gen)
	if !sess.withholdForFastRecoveryLocked("dur-ord", 7, "r7") {
		t.Fatal("a restored later delivery not yet resent here went ahead of the blocked earlier one")
	}
	sess.pendingPublish[4311] = &mqttPending{kind: mqttPendingOrdinary, jsDur: "dur-ord", sseq: 7, regNonce: testQoS1CkNonce('z')}
	if sess.withholdForFastRecoveryLocked("dur-ord", 7, "r7") {
		t.Fatal("an acting mapped exchange was held behind the entry that may be waiting on it")
	}
}

// TestCondemnedOldSectionHandsItsEntryBackToRecovery: a warm resume accepts X while X's old binding
// section is still open, beside an entry Z blocked on its identifier. The restore classifies X's
// section as X's own, so the barrier keeps X (not "already installed"); the section's end hands X's
// identifier back and X is installed as a restored allocation, while Z stays owned.
func TestCondemnedOldSectionHandsItsEntryBackToRecovery(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-owned-section")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4320, N: testQoS1CkNonce('x'), U: "dur-sec", Q: 5}
	z := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4321, N: testQoS1CkNonce('z'), U: "dur-sec", Q: 6}
	old := mqttNewRestoredFastAllocation(x.U, x.Q, x.N, sess.gen)
	old.sendNonce = "old-section"
	sess.pendingPublish[x.P] = old
	sess.mapSourceLocked(x.U, x.Q, x.P)
	if sess.pendingPubRel == nil {
		sess.pendingPubRel = make(map[uint16]*mqttPending)
	}
	sess.pendingPubRel[z.P] = &mqttPending{kind: mqttPendingOrdinary}
	defer func() {
		sess.fastRec = nil
		delete(sess.pendingPublish, x.P)
		delete(sess.pendingPubRel, z.P)
		sess.cpending = nil
	}()
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x, z})
	sess.maybeCompleteFastRecoveryLocked()
	if rx, rz := sess.recLocked(x.U, x.Q), sess.recLocked(z.U, z.Q); rx == nil || rx.state != mqttRecBlocked ||
		rx.oldSection != "old-section" || rz == nil || rz.state != mqttRecBlocked {
		t.Fatalf("restore did not keep X (its old section open) and Z owed: %+v %+v", rx, rz)
	}
	// The old section ends through the production section end, its resume-parked settle a recovery drop.
	old.sendSettle = mqttSendSettle{kind: mqttSendSettleRecoveryDrop, nonce: old.regNonce}
	if sess.sendsInFlight == nil {
		sess.sendsInFlight = make(map[uint16]*mqttSendHold)
	}
	sess.sendsInFlight[x.P] = &mqttSendHold{token: "old-section", pubIdent: "old-section"}
	sess.endSendCore(nil, x.P, "old-section", nil, false)
	sess.mu.Lock()
	cur := sess.pendingPublish[x.P]
	if cur == nil || cur == old || cur.kind != mqttPendingFast || !cur.fast.prev || cur.regNonce != x.N {
		t.Fatalf("X was not installed at %d after its old section ended: %+v", x.P, cur)
	}
	if !sess.fastRecoveryNamesLocked(z.U, z.Q) {
		t.Fatal("Z, still blocked, left the barrier")
	}
}

// TestUnsubscribeCoversAnEntryOnlyTheBarrierOwns: a resume over an incomplete identifier inventory
// leaves X owned by the recovery barrier, not installed. An UNSUBSCRIBE over X's durable covers it
// like a resident delivery (every snapshot carries the barrier's entries) and commits, instead of
// failing the packet, and the stored checkpoint still names X.
func TestUnsubscribeCoversAnEntryOnlyTheBarrierOwns(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 20 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-cover-barrier", "fw/cb"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	planted, err := sess.jsa.storeMsg(mqttInflightSubject(getHash(id), gen, pi+7), -1, []byte("not a register"))
	if err != nil {
		t.Fatalf("fixture: planting an unreadable register: %v", err)
	}
	testDrainReconnect(t, o, id, conn)
	defer conn.c.Close()
	rs := testMQTTResidentSession(t, s, id)
	armed := testRecoveryOwes(rs)
	rs.mu.Lock()
	armed = armed && rs.pendingPublish[pi] == nil
	rs.mu.Unlock()
	if !armed {
		t.Fatal("fixture: X is not owned by the recovery barrier")
	}
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	ck, err := rs.jsa.loadQoS1Checkpoint(getHash(id), gen)
	if err != nil {
		t.Fatalf("reading the checkpoint: %v", err)
	}
	named := false
	for _, e := range ck.Body.E {
		named = named || (e.D == mqttQoS1CkOpen && e.P == pi && e.U == dur)
	}
	if !named {
		t.Fatalf("the stored checkpoint does not name X after the UNSUBSCRIBE: %+v", ck.Body.E)
	}
	_ = rs.jsa.deleteMsg(mqttSessStreamName, planted.Sequence, true)
}

// TestAnOutstandingSettlementKeepsItsAcceptedEntryOwned: an accepted entry whose source has a fast
// settlement still awaiting confirmation is neither installed nor dropped: the barrier owns it (so it
// stays in every snapshot) until the settlement's confirmation, which is proof about exactly that
// source, ends both.
func TestAnOutstandingSettlementKeepsItsAcceptedEntryOwned(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-settling-blocks")
	defer done()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4330, N: testQoS1CkNonce('x'), U: "dur-settle", Q: 5}
	rec := &mqttFastSettlement{pi: 4331, nonce: testQoS1CkNonce('s'), key: mqttDeferredKey{jsDur: x.U, sseq: x.Q}}
	sess.mu.Lock()
	sess.fastRestoreObserving = sess.gen
	if sess.fastSettling == nil {
		sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
	}
	sess.fastSettling[rec.key] = rec
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x})
	sess.maybeCompleteFastRecoveryLocked()
	if sess.pendingPublish[x.P] != nil || !sess.fastRecoveryNamesLocked(x.U, x.Q) {
		sess.mu.Unlock()
		t.Fatal("an entry with an outstanding settlement was installed or dropped")
	}
	sess.mu.Unlock()
	sess.endConfirmedFastSettlement(rec)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.fastRecoveryNamesLocked(x.U, x.Q) {
		t.Fatal("the settlement's confirmation did not end the accepted entry of its source")
	}
	sess.fastRec = nil
}

// TestAProofBetweenRebindAndRestoreIsNotLost: an old binding's fast settlement confirming after the
// warm rebind opened the proof collector, before the restore read the accepted checkpoint, is
// recorded for that restore, which then installs nothing of that source.
func TestAProofBetweenRebindAndRestoreIsNotLost(t *testing.T) {
	// The accepted bytes name the settled allocation itself, or a predecessor allocation of the same
	// source those bytes already carried when the settlement confirmed (another identifier and
	// nonce): the confirmed source acknowledgement discharges both, so the restore takes neither.
	for _, other := range []bool{false, true} {
		t.Run(fmt.Sprintf("predecessor=%v", other), func(t *testing.T) {
			sess, done := testRecoverySession(t, "fw-proof-collector")
			defer done()
			key := mqttDeferredKey{jsDur: "dur-proof", sseq: 9}
			rec := &mqttFastSettlement{pi: 4340, nonce: testQoS1CkNonce('p'), key: key}
			sess.mu.Lock()
			if sess.fastSettling == nil {
				sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
			}
			sess.fastSettling[key] = rec
			sess.mu.Unlock()
			sess.endConfirmedFastSettlement(rec)
			sess.mu.Lock()
			defer sess.mu.Unlock()
			defer func() { sess.fastRec = nil }()
			e := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: rec.pi, N: rec.nonce, U: key.jsDur, Q: key.sseq}
			if other {
				e.P, e.N = 4341, testQoS1CkNonce('a')
			}
			sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{e})
			sess.maybeCompleteFastRecoveryLocked()
			if sess.pendingPublish[e.P] != nil || sess.fastRecoveryNamesLocked(key.jsDur, key.sseq) {
				t.Fatal("a source proven before the restore was restored")
			}
		})
	}
}

// TestRestoreLeavesAnEntryWhoseSourceIsPastPubRec: an accepted entry whose exact source another
// exchange has taken past PUBREC (the QoS 2 window owes its PUBREL at another identifier) is not
// installed: a PUBLISH of that payload must never go out again. It stays owned.
func TestRestoreLeavesAnEntryWhoseSourceIsPastPubRec(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-past-pubrec")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4350, N: testQoS1CkNonce('x'), U: "dur-pubrel", Q: 5}
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: sess.c, open: true, writing: true, reading: true} // no writer or reader runs
	w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinReleased, P: 4351, N: testQoS1CkNonce('r'), U: x.U, Q: x.Q, D: 1, O: 1}, _EMPTY_, false)
	old := sess.win
	sess.win = w
	defer func() { sess.win = old; delete(sess.pendingPublish, x.P); sess.cpending = nil }()
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x})
	sess.maybeCompleteFastRecoveryLocked()
	defer func() { sess.fastRec = nil }()
	if sess.pendingPublish[x.P] != nil || !sess.fastRecoveryNamesLocked(x.U, x.Q) {
		t.Fatalf("an entry whose source is past PUBREC elsewhere was installed: %+v", sess.pendingPublish[x.P])
	}
}

// TestAnActingSameSourceOwnerDispatchesItsOffer: a source the recovery barrier names, mapped by an
// ACTING exchange at another identifier, is that exchange's standing resend (no first-delivery filter
// or unclaimed acknowledgement takes the offer); a mapping to a reservation that acts for nothing is not.
func TestAnActingSameSourceOwnerDispatchesItsOffer(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-owner-dispatch")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	testArmRecovery(sess, mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4360, N: testQoS1CkNonce('x'), U: "dur-own", Q: 5})
	defer func() { sess.fastRec = nil; sess.cpending = nil; delete(sess.pendingPublish, 4361) }()
	sess.cpending = mqttConsumerPending{"dur-own": {5: 4361}}
	sess.pendingPublish[4361] = &mqttPending{kind: mqttPendingOrdinary, jsDur: "dur-own", sseq: 5, regNonce: testQoS1CkNonce('r')}
	if !sess.fastRecoveryOwnerDispatchLocked("dur-own", 5) {
		t.Fatal("an acting same-source exchange's offer is not dispatched as its standing resend")
	}
	sess.pendingPublish[4361] = &mqttPending{kind: mqttPendingHold, jsDur: "dur-own", sseq: 5}
	if sess.fastRecoveryOwnerDispatchLocked("dur-own", 5) {
		t.Fatal("a reservation that acts for nothing was treated as the source's owner")
	}
}

// TestAParkedPubAckSurvivesQuarantineDemotion: a fast section open at P has the client's PUBACK
// parked on it when a quarantine demotes the entry to a reservation. The section's end still turns
// the answer into the delivery's settlement (its source confirmation is owed), and the quarantine's
// reservation keeps P; the register continuation, which a fast delivery has none of, is not taken.
func TestAParkedPubAckSurvivesQuarantineDemotion(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-quarantine-parked")
	defer done()
	const pi, tok = 4370, "parked-section"
	sess.mu.Lock()
	x := mqttNewFastAllocation("dur-q", 5, "reply-q", testQoS1CkNonce('q'), sess.gen, mqttOfferOrigin{})
	x.sendNonce = tok
	x.sendSettle = mqttSendSettle{kind: mqttSendSettleAckComplete, nonce: x.regNonce}
	sess.pendingPublish[pi] = mqttNewDemoted(x)
	if sess.sendsInFlight == nil {
		sess.sendsInFlight = make(map[uint16]*mqttSendHold)
	}
	sess.sendsInFlight[pi] = &mqttSendHold{token: tok, pubIdent: tok}
	sess.endSendCore(nil, pi, tok, nil, false)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	defer func() { delete(sess.pendingPublish, pi); sess.fastSettling = nil }()
	if rec := sess.fastSettling[mqttDeferredKey{jsDur: "dur-q", sseq: 5}]; rec == nil {
		t.Fatal("the parked PUBACK on a quarantine-demoted fast section settled nothing")
	}
	if cur := sess.pendingPublish[pi]; cur == nil || cur.kind != mqttPendingHold {
		t.Fatalf("the quarantine's reservation at %d did not survive: %+v", pi, cur)
	}
}

// TestAProvenOwnedOldSectionIsNeverSerialized: once proof ended the accepted entry an open old
// section belongs to, the section's still-resident projection is not serialized in its place.
func TestAProvenOwnedOldSectionIsNeverSerialized(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-owned-proven")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	x := mqttNewRestoredFastAllocation("dur-op", 5, testQoS1CkNonce('o'), sess.gen)
	x.sendNonce = "old-section"
	sess.pendingPublish[4380] = x
	sess.recSetLocked().bySrc[mqttDeferredKey{jsDur: "dur-op", sseq: 5}] = &mqttRecEntry{
		e: mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4380, N: x.regNonce, U: "dur-op", Q: 5}, state: mqttRecProven, oldSection: "old-section"}
	defer func() { delete(sess.pendingPublish, 4380); sess.fastRec = nil }()
	for _, e := range sess.fastCkSnapshotLocked() {
		if e.P == 4380 {
			t.Fatalf("the proven entry's old section was serialized: %+v", e)
		}
	}
}

// TestNoReinstallOrDropOverAFastOwner: the paths that put an entry back or remove a proven-unsent one
// by identifier alone leave a fast owner at that identifier untouched: a PUBREC rollback never
// reinstalls its PUBLISH over a restored fast allocation installed meanwhile, and a proven-unsent drop
// never removes a Fast Hold (a frame a binding consumed).
func TestNoReinstallOrDropOverAFastOwner(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-no-overwrite")
	defer done()
	sess.mu.Lock()
	restored := mqttNewRestoredFastAllocation("dur-ow", 5, testQoS1CkNonce('r'), sess.gen)
	sess.pendingPublish[4390] = restored
	// The removed entry being put back (a kind the writer's custody gate does not stop, so only the
	// rollback's own guard stands between it and the identifier's new owner).
	rolledBack := &mqttPending{kind: mqttPendingHold, jsDur: "dur-other", sseq: 9, regNonce: testQoS1CkNonce('b'), qos: 2}
	sess.retrackPublishLocked(nil, 4390, rolledBack)
	got := sess.pendingPublish[4390]
	hold := mqttNewFastHold(restored)
	sess.pendingPublish[4391] = hold
	sess.mu.Unlock()
	defer func() {
		sess.mu.Lock()
		delete(sess.pendingPublish, 4390)
		delete(sess.pendingPublish, 4391)
		sess.mu.Unlock()
	}()
	if got != restored {
		t.Fatalf("a PUBREC rollback reinstalled over the restored fast allocation at 4390: %+v", got)
	}
	if !sess.dropProvenUnsentEntryFor(4391, nil, mqttDestroyLicence{}, false, nil).kept {
		t.Fatal("a proven-unsent drop removed a Fast Hold")
	}
	sess.mu.Lock()
	still := sess.pendingPublish[4391] == hold
	sess.mu.Unlock()
	if !still {
		t.Fatal("the Fast Hold at 4391 is gone")
	}
}

// TestAConfirmedSettlementIsNotReinstalledByItsOwnRelease: an accepted entry X is owned (blocked)
// because its source's settlement awaits confirmation. The confirmation ends the settlement and
// releases its identifier hold, which wakes installation: the proof is applied first, so X is not
// installed again.
func TestAConfirmedSettlementIsNotReinstalledByItsOwnRelease(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-confirm-order")
	defer done()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4400, N: testQoS1CkNonce('x'), U: "dur-co", Q: 5}
	rec := &mqttFastSettlement{pi: 4401, nonce: testQoS1CkNonce('s'), key: mqttDeferredKey{jsDur: x.U, sseq: x.Q}}
	sess.mu.Lock()
	sess.fastRestoreObserving = sess.gen
	if sess.fastSettling == nil {
		sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
	}
	sess.fastSettling[rec.key] = rec
	sess.holdTerminalCleanupLocked(rec.pi, rec.nonce)
	testArmRecovery(sess, x)
	sess.mu.Unlock()
	sess.endConfirmedFastSettlement(rec)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	defer func() { delete(sess.pendingPublish, x.P); sess.fastRec = nil; sess.cpending = nil }()
	if cur := sess.pendingPublish[x.P]; cur != nil {
		t.Fatalf("the confirmed source was installed again at %d by the release of its own hold: %+v", x.P, cur)
	}
}

// TestAProofAfterTheSampleOutlivesThatLanding: a snapshot sampled while X was still installed names
// X; X's source is proven after the sample; that snapshot's landing does not end X's proven record
// (its bytes still name X), only a landing sampled after the proof does.
func TestAProofAfterTheSampleOutlivesThatLanding(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-landing-race")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	defer func() { sess.fastRec = nil }()
	sess.fastRestoreObserving = sess.gen
	sess.fastRecoveryProveSourceLocked("dur-lr", 3, 0, _EMPTY_) // some earlier proof, so the set exists
	before := sess.fastCkWriterLocked().changes
	sess.fastRecoveryProveSourceLocked("dur-lr", 7, 0, _EMPTY_)
	sess.fastRecoveryLandedLocked(before, nil) // the landing of a snapshot sampled before the proof
	if rec := sess.recLocked("dur-lr", 7); rec == nil || rec.state != mqttRecProven {
		t.Fatal("a landing sampled before the proof ended the proven record")
	}
	if rec := sess.recLocked("dur-lr", 3); rec != nil {
		t.Fatal("a landing sampled after a proof kept its record")
	}
	sess.fastRecoveryLandedLocked(sess.fastCkWriterLocked().changes, nil)
	if rec := sess.recLocked("dur-lr", 7); rec != nil {
		t.Fatal("a landing sampled after the proof kept the record")
	}
}

// TestAProofDuringAnOpenSectionKeepsXSerializedAndTheProof: X is installed and its resend section is
// open when its source is proven settled. The section may put (or have put) a frame of X on the wire,
// so the projection stays AND every snapshot still names X at its identifier until the section ends;
// no landing ends the proof while the projection remains.
func TestAProofDuringAnOpenSectionKeepsXSerializedAndTheProof(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proof-open-section")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4410, N: testQoS1CkNonce('x'), U: "dur-pos", Q: 5}
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x})
	sess.maybeCompleteFastRecoveryLocked()
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, x.P); sess.cpending = nil }()
	cur := sess.pendingPublish[x.P]
	if cur == nil {
		t.Fatal("fixture: X not installed")
	}
	cur.sendNonce = "resend-section" // the resend section is open
	sess.fastRecoveryProveSourceLocked(x.U, x.Q, 0, _EMPTY_)
	if sess.pendingPublish[x.P] != cur {
		t.Fatal("the proof removed the projection its open section holds")
	}
	named := false
	for _, e := range sess.fastCkSnapshotLocked() {
		named = named || (e.D == mqttQoS1CkOpen && e.P == x.P && e.N == x.N)
	}
	if !named {
		t.Fatal("a snapshot omitted X while its open resend section can still put it on the wire")
	}
	sess.fastRecoveryLandedLocked(sess.fastCkWriterLocked().changes, nil)
	if rec := sess.recLocked(x.U, x.Q); rec == nil || rec.state != mqttRecProven {
		t.Fatal("a landing ended the proof while the projection remained")
	}
	cur.sendNonce = _EMPTY_
}

// TestAFreshAllocationOfAProvenSourceIsSerialized: a proof suppresses only the proven entry's own
// projection; a later fresh allocation of the same source (a queued re-offer on another identifier)
// is a delivery the client may now hold, and the checkpoint names it.
func TestAFreshAllocationOfAProvenSourceIsSerialized(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proven-fresh")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	sess.recSetLocked().bySrc[mqttDeferredKey{jsDur: "dur-pf", sseq: 5}] = &mqttRecEntry{
		e: mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4420, N: testQoS1CkNonce('o'), U: "dur-pf", Q: 5}, state: mqttRecProven}
	fresh := mqttNewFastAllocation("dur-pf", 5, "reply", testQoS1CkNonce('n'), sess.gen, mqttOfferOrigin{})
	fresh.fast.bound.Store(true) // its frame went out here
	sess.pendingPublish[4421] = fresh
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, 4421) }()
	named := false
	for _, e := range sess.fastCkSnapshotLocked() {
		named = named || (e.P == 4421 && e.D == mqttQoS1CkOpen)
	}
	if !named {
		t.Fatal("a fresh allocation of a proven source was left out of the checkpoint")
	}
}

// TestATornDownSourceIsNotRestoredFromOlderBytes: a record held after its consumer's teardown becomes
// a proof at the next resume, so bytes that still name its source open (the hold never landed) do
// not restore it.
func TestATornDownSourceIsNotRestoredFromOlderBytes(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-held-older")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4430, N: testQoS1CkNonce('h'), U: "dur-ho", Q: 5}
	sess.recSetLocked().bySrc[mqttDeferredKey{jsDur: x.U, sseq: x.Q}] = &mqttRecEntry{e: x, state: mqttRecHeld}
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, x.P); sess.cpending = nil }()
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x})
	sess.maybeCompleteFastRecoveryLocked()
	if sess.pendingPublish[x.P] != nil || sess.fastRecoveryNamesLocked(x.U, x.Q) {
		t.Fatal("a torn-down source was restored from bytes that still name it open")
	}
}

// TestAProofOutlivesItsMappingWhileItsProjectionStays: a purge removes the source mapping of a proven
// entry whose section still holds its projection; a landing does not end the proof while that
// projection is resident.
func TestAProofOutlivesItsMappingWhileItsProjectionStays(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proof-unmapped")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4440, N: testQoS1CkNonce('u'), U: "dur-pu", Q: 5}
	sess.recSetLocked().bySrc[mqttDeferredKey{jsDur: x.U, sseq: x.Q}] = &mqttRecEntry{e: x, state: mqttRecProven}
	proj := mqttNewRestoredFastAllocation(x.U, x.Q, x.N, sess.gen)
	proj.sendNonce = "open-section"
	sess.pendingPublish[x.P] = proj // resident, with no source mapping (the purge removed it)
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, x.P) }()
	sess.fastRecoveryLandedLocked(sess.fastCkWriterLocked().changes+1, nil)
	if rec := sess.recLocked(x.U, x.Q); rec == nil {
		t.Fatal("a landing ended the proof while its projection was still resident")
	}
}

// TestACheckpointBehindTheWindowRestoresNoFinishedSource: the QoS 2 window finished X, and the accepted
// checkpoint still names it open. No offer of X ever comes, so an entry restored for it would hold its
// identifier and unit until the consumer's floor passed X. An open source beside it is restored.
func TestACheckpointBehindTheWindowRestoresNoFinishedSource(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-window-finished")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	win := sess.win
	defer func() { sess.win, sess.fastRec = win, nil }()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("tenure", sess.gen)}
	w.t.settledOf("dur-wf").seqs[5] = struct{}{}
	sess.win = w
	finished := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4460, N: testQoS1CkNonce('f'), U: "dur-wf", Q: 5}
	open := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4461, N: testQoS1CkNonce('o'), U: "dur-wf", Q: 6}
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{finished, open})
	if rec := sess.recLocked(finished.U, finished.Q); rec == nil || rec.state != mqttRecProven {
		t.Fatalf("the source the window finished is restored: %+v", rec)
	}
	if rec := sess.recLocked(open.U, open.Q); rec == nil || rec.state != mqttRecBlocked {
		t.Fatalf("the open source is not restored: %+v", rec)
	}
}

// TestAResendSentAfterItsProofIsCheckpointedAgain: X's source is proven while its resend section is
// open, and the section then sends X here: the client holds it, so X is the ordinary fast state's
// again (the proof record goes) and the checkpoint names it.
func TestAResendSentAfterItsProofIsCheckpointedAgain(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proof-then-sent")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4450, N: testQoS1CkNonce('s'), U: "dur-ps", Q: 5}
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{x})
	sess.maybeCompleteFastRecoveryLocked()
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, x.P); sess.cpending = nil }()
	cur := sess.pendingPublish[x.P]
	cur.sendNonce = "resend"
	sess.fastRecoveryProveSourceLocked(x.U, x.Q, 0, _EMPTY_)
	cur.fast.bound.Store(true) // the section consumed its frame here
	cur.sendNonce = _EMPTY_
	sess.fastRecoveryAfterSectionLocked(x.U, x.Q)
	if sess.recLocked(x.U, x.Q) != nil {
		t.Fatal("the proven record outlived a frame of X sent here")
	}
	named := false
	for _, e := range sess.fastCkSnapshotLocked() {
		named = named || (e.P == x.P && e.N == x.N && e.D == mqttQoS1CkOpen)
	}
	if !named {
		t.Fatal("X, sent here after its proof, is missing from the checkpoint")
	}
}

// TestANewerAllocationOfAProvenSourceIsRestored: the stored bytes name a NEWER allocation of a source
// whose older allocation was proven, made in this process after the proof (a queued re-offer's): the
// proof does not discharge it, and the restore takes it (another identifier and nonce).
func TestANewerAllocationOfAProvenSourceIsRestored(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proven-newer")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	sess.fastRecoveryProveSourceLocked("dur-pn", 5, 4460, testQoS1CkNonce('o'))
	if sess.fastSources == nil {
		sess.fastSources = map[string]*mqttFastSourceVerdict{}
	}
	sess.fastSources["dur-pn"] = &mqttFastSourceVerdict{binding: weak.Make(sess.c), state: mqttFastSourceSafe}
	defer func() { sess.fastRec = nil; delete(sess.fastSources, "dur-pn"); sess.cpending = nil }()
	pi, isNew := sess.trackFastPublish("dur-pn", testInflightAckSubject("dur-pn", 5, 2), mqttOfferOrigin{})
	if pi == 0 || !isNew {
		t.Fatalf("fixture: no fresh fast allocation (%d, %v)", pi, isNew)
	}
	newer := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: pi, N: sess.pendingPublish[pi].regNonce, U: "dur-pn", Q: 5}
	sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // the warm resume discards the binding's own
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{newer})
	sess.maybeCompleteFastRecoveryLocked()
	if cur := sess.pendingPublish[newer.P]; cur == nil || cur.regNonce != newer.N {
		t.Fatalf("the newer allocation of a proven source was not restored: %+v", cur)
	}
}

// TestASourceOnlyProofNeverDischargesAnAllocationMadeAfterIt: a source-only proof (no allocation
// named: a settlement learned before any record of the source existed) discharges stored allocations
// that predate it; a queued re-offer's allocation of the same source made AFTER the proof is a
// delivery the client may hold, and a warm resume that accepts bytes naming it restores it with its
// identifier and nonce.
func TestASourceOnlyProofNeverDischargesAnAllocationMadeAfterIt(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proof-source-only")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	sess.fastRecoveryProveSourceLocked("dur-so", 5, 0, _EMPTY_)
	defer func() { sess.fastRec = nil; sess.cpending = nil }()
	older := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4470, N: testQoS1CkNonce('o'), U: "dur-so", Q: 5}
	if !sess.recLocked("dur-so", 5).discharges(older) {
		t.Fatal("a source-only proof did not discharge an allocation that predates it")
	}
	// The re-offer's allocation, through the allocator's fast route (its source judged fast-safe).
	if sess.fastSources == nil {
		sess.fastSources = map[string]*mqttFastSourceVerdict{}
	}
	sess.fastSources["dur-so"] = &mqttFastSourceVerdict{binding: weak.Make(sess.c), state: mqttFastSourceSafe}
	defer delete(sess.fastSources, "dur-so")
	newerPI, isNew := sess.trackFastPublish("dur-so", testInflightAckSubject("dur-so", 5, 2), mqttOfferOrigin{})
	if newerPI == 0 || !isNew {
		t.Fatalf("fixture: no fresh fast allocation (%d, %v) fenced=%v admits=%v", newerPI, isNew, sess.fastCkFencedLocked(),
			sess.fastCkAdmitsLocked(mqttQoS1CheckpointEntryWorstCase(len("dur-so"))))
	}
	newer := sess.pendingPublish[newerPI]
	e := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: newerPI, N: newer.regNonce, U: "dur-so", Q: 5}
	sess.untrackPublishEntry(newerPI, mqttUntrackUnanswered) // the warm resume discards the binding's own
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{e})
	if rec := sess.recLocked("dur-so", 5); rec == nil || rec.state != mqttRecBlocked || rec.e.P != e.P || rec.e.N != e.N {
		t.Fatalf("the warm resume did not take the allocation made after the proof: %+v", rec)
	}
}

// TestAnUnrelatedAllocationKeepsARecoveryCustodyDemand: a Blocked record waits on custody holding its
// identifier, and its withheld offer never reaches the allocator. A fresh allocation of another
// durable succeeding meanwhile has not met that demand: it stays latched, so the custody re-observation
// that frees the record keeps its retry rather than waiting for another offer or AckWait.
func TestAnUnrelatedAllocationKeepsARecoveryCustodyDemand(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-custody-demand")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	prev := sess.custody
	sess.custody = newMQTTCustodyLedger(sess.gen)
	defer func() { sess.custody, sess.fastRec, sess.custodyDemand = prev, nil, false }()
	x := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4480, N: testQoS1CkNonce('c'), U: "dur-cd", Q: 5}
	testArmRecovery(sess, x)
	sess.custody.heldPIs[x.P] = 1 // an exchange custody knows still holds X's identifier
	sess.custodyDemand = true
	sess.noteAllocationSucceededLocked() // another durable's allocation succeeded
	if !sess.custodyDemand {
		t.Fatal("an unrelated allocation cleared the custody demand a blocked recovery record waits on")
	}
}

// TestANewerAllocationsOwnSettlementDischargesIt: a source already has a proof record (source-only,
// or naming an older allocation) when a queued re-offer's newer allocation of it is made and then
// settled by its own confirmed PUBACK. That confirmation discharges the newer allocation too: a warm
// resume accepting bytes that still name it restores nothing.
func TestANewerAllocationsOwnSettlementDischargesIt(t *testing.T) {
	for _, first := range []string{"source-only", "older allocation"} {
		t.Run(first, func(t *testing.T) {
			sess, done := testRecoverySession(t, "fw-newer-settled")
			defer done()
			sess.mu.Lock()
			sess.fastRestoreObserving = sess.gen
			if first == "source-only" {
				sess.fastRecoveryProveSourceLocked("dur-ns", 5, 0, _EMPTY_)
			} else {
				sess.fastRecoveryProveSourceLocked("dur-ns", 5, 4490, testQoS1CkNonce('o'))
			}
			if sess.fastSources == nil {
				sess.fastSources = map[string]*mqttFastSourceVerdict{}
			}
			sess.fastSources["dur-ns"] = &mqttFastSourceVerdict{binding: weak.Make(sess.c), state: mqttFastSourceSafe}
			pi, isNew := sess.trackFastPublish("dur-ns", testInflightAckSubject("dur-ns", 5, 2), mqttOfferOrigin{})
			if pi == 0 || !isNew {
				sess.mu.Unlock()
				t.Fatalf("fixture: no fresh fast allocation (%d, %v)", pi, isNew)
			}
			nonce := sess.pendingPublish[pi].regNonce
			sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
			key := mqttDeferredKey{jsDur: "dur-ns", sseq: 5}
			if sess.fastSettling == nil {
				sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
			}
			settle := &mqttFastSettlement{pi: pi, nonce: nonce, key: key, reservationHeld: true}
			sess.fastSettling[key] = settle
			sess.mu.Unlock()
			sess.endConfirmedFastSettlement(settle) // its own PUBACK, confirmed
			sess.mu.Lock()
			defer sess.mu.Unlock()
			defer func() { sess.fastRec = nil; delete(sess.fastSources, "dur-ns"); sess.cpending = nil }()
			sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{{D: mqttQoS1CkOpen, P: pi, N: nonce, U: "dur-ns", Q: 5}})
			sess.maybeCompleteFastRecoveryLocked()
			if sess.pendingPublish[pi] != nil || sess.fastRecoveryNamesLocked("dur-ns", 5) {
				t.Fatal("a warm resume restored an allocation its own confirmed settlement discharged")
			}
		})
	}
}

// TestAProofNeverDischargesAFrameTheClientHoldsFromThisBinding: X's frame was consumed on this binding
// and its PUBACK is still owed when a settlement of X's source is proven by another route. The client
// holds X under its identifier, so the proof does not discharge X: a warm resume accepting bytes that
// name X restores it, and its own PUBACK settles it.
func TestAProofNeverDischargesAFrameTheClientHoldsFromThisBinding(t *testing.T) {
	sess, done := testRecoverySession(t, "fw-proof-consumed")
	defer done()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestoreObserving = sess.gen
	x := mqttNewFastAllocation("dur-pc", 5, "reply", testQoS1CkNonce('c'), sess.gen, mqttOfferOrigin{})
	x.fast.bound.Store(true) // its frame went out here
	sess.pendingPublish[4500] = x
	sess.fastRecoveryProveSourceLocked("dur-pc", 5, 0, _EMPTY_)
	delete(sess.pendingPublish, 4500) // the warm resume discards the binding's own
	defer func() { sess.fastRec = nil; delete(sess.pendingPublish, 4500); sess.cpending = nil }()
	e := mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: 4500, N: x.regNonce, U: "dur-pc", Q: 5}
	sess.fastRecoveryAcceptLocked([]mqttQoS1CheckpointEntry{e})
	if rec := sess.recLocked("dur-pc", 5); rec == nil || rec.state != mqttRecBlocked || rec.e.N != e.N {
		t.Fatalf("a proof discharged a frame the client holds from this binding: %+v", rec)
	}
}
