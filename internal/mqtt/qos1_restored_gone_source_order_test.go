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
	"encoding/base64"
	"fmt"
	"testing"
	"time"
)

// TestALaterDeliveryDoesNotWaitBehindARestoredAllocationWhoseSourceIsGone: a restored allocation
// whose source this binding's read found gone can never carry a frame here, so a later first
// delivery of its durable does not wait behind it. The allocation keeps its identifier.
//
// The fixture pins the consumer's ack floor below the gone source: W, delivered first and left
// unanswered, is refused at the resumed binding's Maximum Packet Size and so is never acknowledged
// either; X, delivered after it and also unanswered, is removed from the stream while the client is
// away (as a Message Expiry would remove it). Without the floor passing X nothing proves X settled,
// and Y, published after the resume, must still arrive well before the durable's AckWait.
func TestALaterDeliveryDoesNotWaitBehindARestoredAllocationWhoseSourceIsGone(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "rg-order", "rg/order"
	big := string(make([]byte, 512))

	c1, r1, _ := testHintConnect(t, o, id, 64, 0)
	defer c1.Close()
	testMQTTSubV5(t, c1, r1, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	pc, pr := testHintPublisher(t, o, id)
	defer pc.Close()
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, topic, []byte(big), nil)
	pw := testHintReadFirst(t, r1, topic, big)
	testMQTTPubV5Props(t, pc, pr, 1, false, 2, topic, []byte("X"), nil)
	px := testHintReadFirst(t, r1, topic, "X")
	sess := testMQTTResidentSession(t, s, id)
	testHintEntry(t, sess, pw)
	testHintEntry(t, sess, px)
	dur := testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	xseq := sess.pendingPublish[px].sseq
	sess.mu.Unlock()
	c1.Close()

	nc, js := testRecoveryJS(t, s)
	defer nc.Close()
	if err := js.DeleteMsg(mqttStreamName, xseq); err != nil {
		t.Fatalf("fixture: removing X: %v", err)
	}

	c2, r2, present := testHintConnect(t, o, id, 10, 128)
	defer c2.Close()
	if !present {
		t.Fatal("fixture: the session was not resumed")
	}
	sess = testMQTTResidentSession(t, s, id)
	// The route: W refused at this binding's packet size, X restored here with its source found gone.
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		w, x := sess.pendingPublish[pw], sess.pendingPublish[px]
		if w == nil || w.fast == nil || !w.fast.refusedHere {
			return fmt.Errorf("fixture: W at %d is not refused here: %+v", pw, w)
		}
		if x == nil || x.fast == nil || !x.fast.hintExcluded || x.fast.consumedHere() || x.sseq != xseq {
			return fmt.Errorf("fixture: X at %d is not restored with its source gone: %+v", px, x)
		}
		return nil
	})
	ci, err := js.ConsumerInfo(mqttStreamName, dur)
	if err != nil {
		t.Fatal(err)
	}
	if ci.AckFloor.Stream >= xseq {
		t.Fatalf("fixture: the ack floor %d passed X at %d, so the floor alone releases X", ci.AckFloor.Stream, xseq)
	}

	since := time.Now()
	testMQTTPubV5Props(t, pc, pr, 1, false, 3, topic, []byte("Y"), nil)
	py := testHintReadFirst(t, r2, topic, "Y")
	if el := time.Since(since); el > testHintPrompt {
		t.Fatalf("Y arrived %v after it was published: it waited behind X", el)
	}
	if py == px || py == pw {
		t.Fatalf("Y reused identifier %d, which W (%d) or X (%d) still holds", py, pw, px)
	}
	sess.mu.Lock()
	x := sess.pendingPublish[px]
	sess.mu.Unlock()
	if x == nil || x.sseq != xseq {
		t.Fatalf("X lost its identifier %d: %+v", px, x)
	}
}

// TestFindingARestoredSourceGoneReoffersTheDeliveryWaitingBehindIt: an offer withheld because an
// earlier restored record of its durable still waited is re-offered at once when this binding's read
// finds that record's source gone, not at its AckWait, whether the record stood installed or still
// Blocked. X1, earlier still, is refused here (as a Maximum Packet Size refusal leaves it), so it
// holds the ack floor below X2 without ordering anything; X2 is the last record the offer waits behind.
func TestFindingARestoredSourceGoneReoffersTheDeliveryWaitingBehindIt(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(fmt.Sprintf("blocked=%v", blocked), func(t *testing.T) {
			h := newTestHintRig(t, fmt.Sprintf("rg-wake-%v", blocked), 10, 2)
			if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
				t.Fatalf("fixture: %v", err)
			}
			later := h.seqs[1] + 100
			h.locked(func(sess *mqttSession) {
				h.entry(0).fast.refusedHere = true
				if blocked {
					// X2 back to Blocked behind an incomplete identifier inventory; the replay's read
					// takes a Blocked record's source too.
					delete(sess.pendingPublish, h.pis[1])
					sess.cpending.deleteIf(h.dur, h.seqs[1], h.pis[1])
					sess.recLocked(h.dur, h.seqs[1]).state = mqttRecBlocked
					sess.piSpaceIncomplete = true
				} else {
					h.arm(1) // the replay's read takes an armed allocation's source
				}
				if !sess.withholdForFastRecoveryLocked(h.dur, later, testInflightAckSubject(h.dur, later, 1)) {
					t.Fatal("fixture: the later offer was not withheld behind X2")
				}
			})
			h.replay()
			h.locked(func(sess *mqttSession) {
				rec := sess.recLocked(h.dur, h.seqs[1])
				if blocked && (rec == nil || rec.state != mqttRecBlocked || !rec.hintExcluded) {
					t.Fatalf("fixture: Blocked X2 was not found gone: %+v", rec)
				}
				if e := h.entry(1); !blocked && (e == nil || !e.fast.hintExcluded || e.sseq != h.seqs[1]) {
					t.Fatalf("fixture: X2 was not found gone and kept: %+v", e)
				}
			})
			h.nak(later, "the offer withheld behind X2")
		})
	}
}

// TestARestoredSourceFoundGoneIsNeverSentHere: once this binding's read found a restored allocation's
// source gone, a re-offer of it that was already on its way (queued in a callback before the message
// went) is neither withheld behind an earlier record nor sent, so a later delivery that no longer
// waits behind it is never overtaken by it. X1, earlier, waits normally.
func TestARestoredSourceFoundGoneIsNeverSentHere(t *testing.T) {
	h := newTestHintRig(t, "rg-never-sent", 10, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	h.locked(func(*mqttSession) { h.arm(1) })
	h.replay()
	h.locked(func(sess *mqttSession) {
		if e := h.entry(1); e == nil || !e.fast.hintExcluded {
			t.Fatalf("fixture: X2 was not found gone: %+v", e)
		}
		subj := testInflightAckSubject(h.dur, h.seqs[1], 2)
		if sess.withholdForFastRecoveryLocked(h.dur, h.seqs[1], subj) {
			t.Fatal("X2's late re-offer was withheld behind X1, where its re-offer would order later ones")
		}
		h.entry(1).jsAckSubject = subj
		if _, ok := sess.beginSendLocked(h.client, h.pis[1], h.dur, h.seqs[1]); ok {
			t.Fatal("X2's late re-offer was admitted to send although its source was found gone")
		}
		if e := h.entry(1); e == nil || e.sseq != h.seqs[1] {
			t.Fatalf("X2 lost its identifier: %+v", e)
		}
	})
}

// TestASectionOpenWhenTheSourceIsFoundGoneKeepsTheOrderUntilItEnds: a send section of the restored
// allocation opened before the read found its source gone may still write its frame, so a later
// delivery keeps waiting until that section ends, and is re-offered when it does.
func TestASectionOpenWhenTheSourceIsFoundGoneKeepsTheOrderUntilItEnds(t *testing.T) {
	h := newTestHintRig(t, "rg-open-section", 10, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	later := h.seqs[1] + 100
	h.locked(func(sess *mqttSession) {
		h.entry(0).fast.refusedHere = true
		h.arm(1)
		if !sess.withholdForFastRecoveryLocked(h.dur, later, testInflightAckSubject(h.dur, later, 1)) {
			t.Fatal("fixture: the later offer was not withheld behind X2")
		}
	})
	// The section opens while the read is out: after the scan took X2, before its result is applied.
	opened := false
	pause := func(at string) {
		if at == "reap-scanned" && !opened {
			opened = true
			h.locked(func(*mqttSession) { h.entry(1).sendNonce = "test-open-section" })
		}
	}
	mqttTestRestorePauseV.Store(&pause)
	defer mqttTestRestorePauseV.Store(nil)
	h.replay()
	if !opened {
		t.Fatal("fixture: the reap-scanned boundary was never reached")
	}
	h.locked(func(*mqttSession) {
		if e := h.entry(1); e == nil || !e.fast.hintExcluded {
			t.Fatalf("fixture: X2 was not found gone: %+v", e)
		}
	})
	h.noNakFor(time.Second, "X2's section is still open")
	h.locked(func(sess *mqttSession) {
		h.entry(1).sendNonce = _EMPTY_
		sess.fastRecoveryAfterSectionLocked(h.dur, h.seqs[1])
	})
	h.nak(later, "the offer withheld behind X2's ended section")
}

// TestAGoneSourcesOwnWithheldOfferLeavesNoMarker: a restored allocation's own re-offer, withheld
// behind X1 before the read found its source gone, is dropped from the order with it: when X1 stops
// ordering, no NAK of the gone source is sent and no NAKed-offer marker holds a later delivery for
// an AckWait.
func TestAGoneSourcesOwnWithheldOfferLeavesNoMarker(t *testing.T) {
	h := newTestHintRig(t, "rg-own-offer", 10, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	later := h.seqs[1] + 100
	k := mqttDeferredKey{jsDur: h.dur, sseq: h.seqs[1]}
	h.locked(func(sess *mqttSession) {
		h.arm(1)
		if !sess.withholdForFastRecoveryLocked(h.dur, h.seqs[1], testInflightAckSubject(h.dur, h.seqs[1], 2)) {
			t.Fatal("fixture: X2's own re-offer was not withheld behind X1")
		}
		// Markers an earlier offer of X2 may have left on either route.
		if sess.deferredNaked == nil {
			sess.deferredNaked = make(map[mqttDeferredKey]time.Time)
		}
		sess.deferredNaked[k] = time.Now()
		if sess.deferredFast == nil {
			sess.deferredFast = make(map[mqttDeferredKey]struct{})
		}
		sess.deferredFast[k] = struct{}{}
	})
	h.replay()
	h.locked(func(sess *mqttSession) {
		if e := h.entry(1); e == nil || !e.fast.hintExcluded {
			t.Fatalf("fixture: X2 was not found gone: %+v", e)
		}
		if _, ok := sess.deferredFast[k]; ok {
			t.Fatal("the gone X2 kept its withheld-offer order marker")
		}
		if _, ok := sess.deferredNaked[k]; ok {
			t.Fatal("the gone X2 kept its NAKed-offer marker")
		}
		h.entry(0).fast.refusedHere = true // X1 stops ordering
		sess.wakeRecoveryRepliesLocked()
		if _, ok := sess.deferredNaked[k]; ok {
			t.Fatal("the gone X2 left a NAKed-offer marker")
		}
		if sess.earlierWithheldLocked(h.dur, later) {
			t.Fatal("a later delivery is held behind the gone X2")
		}
	})
	h.noNakFor(time.Second, "X2's source is gone")
}

// TestARestoredSuccessorReofferedPastAGoneSourceLeavesNoOrderBehind: Y, a restored allocation whose
// offer waited behind X2, is re-offered when this binding's read finds X2's source gone. Once that
// re-offer reaches Y's own exchange, the NAK's marker is spent: Y's exchange orders what follows it,
// and a fresh Z of the durable does not keep waiting on the marker until AckWait.
func TestARestoredSuccessorReofferedPastAGoneSourceLeavesNoOrderBehind(t *testing.T) {
	h := newTestHintRig(t, "rg-successor", 10, 3)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	y, z := h.seqs[2], h.seqs[2]+100
	// JetStream answers the NAK below for real. Its re-offer waits here until the test has played its own,
	// or it could reach Y's exchange before the marker is looked at.
	release := make(chan struct{})
	offered := func(_ *subscription, reply string) {
		if sseq, _, _, _, _ := ackReplyInfo(reply); sseq == y {
			<-release
		}
	}
	mqttTestDeliveryOfferedHookV.Store(&offered)
	defer func() {
		mqttTestDeliveryOfferedHookV.Store(nil)
		close(release)
	}()
	h.locked(func(sess *mqttSession) {
		h.entry(0).fast.refusedHere = true
		h.arm(1)
		if !sess.withholdForFastRecoveryLocked(h.dur, y, testInflightAckSubject(h.dur, y, 2)) {
			t.Fatal("fixture: Y's offer was not withheld behind X2")
		}
	})
	h.replay()
	h.nak(y, "Y's offer withheld behind X2")
	h.locked(func(sess *mqttSession) {
		if _, ok := sess.deferredNaked[mqttDeferredKey{jsDur: h.dur, sseq: y}]; !ok {
			t.Fatal("fixture: Y's re-offer is not marked as on its way")
		}
		if pi, _ := sess.trackPublishAs(h.dur, testInflightAckSubject(h.dur, y, 3), mqttOfferOrigin{}, mqttRouteFast); pi != h.pis[2] {
			t.Fatalf("fixture: Y's re-offer did not reach its exchange at %d: got %d", h.pis[2], pi)
		}
		if _, ok := sess.deferredNaked[mqttDeferredKey{jsDur: h.dur, sseq: y}]; ok {
			t.Fatal("Y's marker outlived its re-offer reaching Y's exchange")
		}
		if sess.earlierWithheldLocked(h.dur, z) {
			t.Fatal("a fresh Z waits behind a withheld offer although Y's re-offer arrived")
		}
	})
}

// TestARestoredSourceTheFloorReleasesIsDeclinedWhenReofferedLate: a restored allocation whose source
// this binding found gone, released once the consumer's ack floor passes it, is remembered as
// settled: a re-offer of it queued before the floor moved is declined like an acknowledged source,
// never allocated afresh (with no allocation left, nothing else carries the exclusion).
func TestARestoredSourceTheFloorReleasesIsDeclinedWhenReofferedLate(t *testing.T) {
	h := newTestHintRig(t, "rg-floor-release", 10, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	h.locked(func(*mqttSession) { h.arm(1) })
	h.replay()
	h.locked(func(sess *mqttSession) {
		if e := h.entry(1); e == nil || !e.fast.hintExcluded {
			t.Fatalf("fixture: X2 was not found gone: %+v", e)
		}
	})
	h.sess.settleRestoredBelowFloor(h.dur, h.seqs[1], false) // a read whose ack floor passed X2
	h.locked(func(sess *mqttSession) {
		if e := h.entry(1); e != nil && e.sseq == h.seqs[1] {
			t.Fatalf("fixture: the floor did not release X2: %+v", e)
		}
		if !sess.sourceSettledHereLocked(h.dur, h.seqs[1]) {
			t.Fatal("X2's late re-offer would be allocated afresh: the released source is not remembered as settled")
		}
		// Not through the evicting acknowledgement record: the floor itself is what is kept.
		if sess.ackedSources.has(h.dur, h.seqs[1]) || sess.floorSettled[h.dur] < h.seqs[1] {
			t.Fatalf("the settled floor is not what declines X2: floor %d", sess.floorSettled[h.dur])
		}
	})
}

// TestAFloorReleasedSuccessorLeavesNoOrderBehind: Y, a restored allocation whose NAKed re-offer is
// still on its way, is released by the consumer's ack floor first. That re-offer will be declined as
// settled, so nothing waits on it: a fresh Z of the durable is not withheld until AckWait behind Y's
// NAKed-offer marker.
func TestAFloorReleasedSuccessorLeavesNoOrderBehind(t *testing.T) {
	h := newTestHintRig(t, "rg-floor-successor", 10, 2)
	y, z := h.seqs[1], h.seqs[1]+100
	h.locked(func(sess *mqttSession) {
		sess.noteDeferredNakedLocked(mqttDeferredKey{jsDur: h.dur, sseq: y})
		if !sess.earlierWithheldLocked(h.dur, z) {
			t.Fatal("fixture: Z does not wait behind Y's marker")
		}
	})
	h.sess.settleRestoredBelowFloor(h.dur, y, false) // a read whose ack floor passed Y
	h.locked(func(sess *mqttSession) {
		if !sess.sourceSettledHereLocked(h.dur, y) {
			t.Fatal("fixture: Y is not settled by the floor")
		}
		if sess.earlierWithheldLocked(h.dur, z) {
			t.Fatal("a fresh Z waits behind Y's marker although Y's re-offer will be declined as settled")
		}
	})
}

// TestAnUnarmedRestoredAllocationWithNoReplyIsReadForItsSource: a restored allocation that is neither
// armed nor carries a reply of its own (installed from a Blocked record whose saved reply the install
// NAKed, on a cold resume) is still read by this binding's scan, so its source found gone excludes it
// and a later delivery does not wait behind it indefinitely.
func TestAnUnarmedRestoredAllocationWithNoReplyIsReadForItsSource(t *testing.T) {
	h := newTestHintRig(t, "rg-unarmed-read", 10, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	later := h.seqs[1] + 100
	h.locked(func(sess *mqttSession) {
		h.entry(0).fast.refusedHere = true
		h.entry(1).jsAckSubject = _EMPTY_
		if h.entry(1).fast.hintArmed {
			t.Fatal("fixture: X2 is armed")
		}
		if !sess.recEarlierWaitsLocked(h.dur, later) {
			t.Fatal("fixture: a later delivery does not wait behind X2")
		}
	})
	h.replay()
	h.locked(func(sess *mqttSession) {
		if e := h.entry(1); e == nil || !e.fast.hintExcluded || e.sseq != h.seqs[1] {
			t.Fatalf("X2's source was not read: an unarmed allocation with no reply is out of the scan: %+v", e)
		}
		if sess.recEarlierWaitsLocked(h.dur, later) {
			t.Fatal("a later delivery still waits behind X2 although its source is gone")
		}
	})
}

// TestADeniedNakedReofferReoffersWhatWaitedBehindIt: a NAKed re-offer that arrives and is denied
// (or declined as settled) will never be delivered on this binding, so its marker ends there and the
// fresh offer withheld behind it is re-offered at once, not at AckWait.
func TestADeniedNakedReofferReoffersWhatWaitedBehindIt(t *testing.T) {
	h := newTestHintRig(t, "rg-denied-naked", 10, 1)
	y := h.seqs[0] + 50
	z := y + 1
	zSubj := testInflightAckSubject(h.dur, z, 1)
	h.locked(func(sess *mqttSession) {
		sess.noteDeferredNakedLocked(mqttDeferredKey{jsDur: h.dur, sseq: y})
		if pi, _ := sess.trackPublishAs(h.dur, zSubj, mqttOfferOrigin{}, mqttRouteFast); pi != 0 {
			t.Fatalf("fixture: Z was allocated at %d ahead of Y's re-offer", pi)
		}
		if _, ok := sess.deferred[mqttDeferredKey{jsDur: h.dur, sseq: z}]; !ok {
			t.Fatal("fixture: Z was not withheld behind Y")
		}
		sess.spendNakedMarkerLocked(h.dur, y) // the deny path's call
		if _, ok := sess.deferredNaked[mqttDeferredKey{jsDur: h.dur, sseq: y}]; ok {
			t.Fatal("Y's marker outlived its denied re-offer")
		}
	})
	h.nak(z, "Z, withheld behind Y's denied re-offer")
}

// TestAnAcknowledgedNakedReofferReoffersWhatWaitedBehindIt: a NAKed re-offer this session
// acknowledges instead of delivering (No Local, a first-delivery filter, a drain's decline) ends its
// marker at the acknowledgement, whichever path took it, and the offer withheld behind it is
// re-offered at once, not at AckWait.
func TestAnAcknowledgedNakedReofferReoffersWhatWaitedBehindIt(t *testing.T) {
	h := newTestHintRig(t, "rg-acked-naked", 10, 1)
	y := h.seqs[0] + 50
	z := y + 1
	h.locked(func(sess *mqttSession) {
		sess.noteDeferredNakedLocked(mqttDeferredKey{jsDur: h.dur, sseq: y})
		if pi, _ := sess.trackPublishAs(h.dur, testInflightAckSubject(h.dur, z, 1), mqttOfferOrigin{}, mqttRouteFast); pi != 0 {
			t.Fatalf("fixture: Z was allocated at %d ahead of Y's re-offer", pi)
		}
		sess.submitSourceAckLocked(testInflightAckSubject(h.dur, y, 2), nil)
		if _, ok := sess.deferredNaked[mqttDeferredKey{jsDur: h.dur, sseq: y}]; ok {
			t.Fatal("Y's marker outlived its acknowledgement")
		}
	})
	h.nak(z, "Z, withheld behind Y's acknowledged re-offer")
}

// offerWithExpiry has a message of two seconds, stored at stored, offered as (h.dur, sseq) to the
// durable's own subscription, and returns its reply.
func (h *testHintRig) offerWithExpiry(sseq uint64, stored time.Time) string {
	h.t.Helper()
	var sub *subscription
	h.client.mu.Lock()
	for _, s := range h.client.subs {
		if s.mqtt != nil && s.mqtt.jsDur == h.dur {
			sub = s
		}
	}
	h.client.mu.Unlock()
	if sub == nil {
		h.t.Fatal("fixture: no subscription over the durable")
	}
	hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":1\r\n" + mqttNatsHeaderProps + ":" +
		base64.StdEncoding.EncodeToString([]byte{5, mqttPropMessageExpiry, 0, 0, 0, 2}) + "\r\n\r\n")
	pc := &client{kind: JETSTREAM}
	pc.pa.hdr = len(hdr)
	reply := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.1.%d.0", mqttStreamName, h.dur, sseq, stored.UnixNano())
	mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo", reply, append(hdr, "Y"...))
	return reply
}

// testCleanWithheldExpiries notes expiries of offers long gone, which makes the session drop every one
// nothing is said to need. Session lock held.
func testCleanWithheldExpiries(sess *mqttSession) {
	for sseq := uint64(1); sseq <= 300; sseq++ {
		sess.noteWithheldExpiryLocked(mqttDeferredKey{jsDur: "gone", sseq: sseq}, 1)
	}
}

// TestARecoveredOffersExpiryEndsTheOrderBehindIt: a fresh Y waits behind a restored X, its reply kept, and
// is NAKed when X no longer orders. Its message expired out of the stream by then and never comes back.
// A fresh Z waits for Y until that expiry, not for AckWait (a minute here).
func TestARecoveredOffersExpiryEndsTheOrderBehindIt(t *testing.T) {
	h := newTestHintRig(t, "rg-expiry", 10, 1)
	y, stored := h.seqs[0]+50, time.Now()
	ky := mqttDeferredKey{jsDur: h.dur, sseq: y}
	reply := h.offerWithExpiry(y, stored)
	h.locked(func(sess *mqttSession) {
		if sess.fastRec == nil || sess.fastRec.orderReplies[ky] != reply {
			t.Fatal("fixture: Y's reply was not kept behind X")
		}
		testCleanWithheldExpiries(sess)
		h.entry(0).fast.refusedHere = true
		sess.wakeRecoveryRepliesLocked()
		if _, ok := sess.deferredNaked[ky]; !ok {
			t.Fatal("fixture: Y was not NAKed")
		}
	})
	if h.offerFresh(y + 1) {
		t.Fatal("Z was allocated ahead of Y, which is on its way back")
	}
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		if !h.offerFresh(y + 1) {
			return fmt.Errorf("Z still waits behind Y %v after Y was stored, with an expiry of 2 s", time.Since(stored))
		}
		return nil
	})
}

// offerFresh is one arrival of sseq at the allocation gate; it reports whether it was allocated.
func (h *testHintRig) offerFresh(sseq uint64) (allocated bool) {
	h.locked(func(sess *mqttSession) {
		pi, _ := sess.trackPublishAs(h.dur, testInflightAckSubject(h.dur, sseq, 1), mqttOfferOrigin{}, mqttRouteRegister)
		allocated = pi != 0
	})
	return allocated
}

// TestARecoveredOfferSettledMeanwhileOrdersNothing: a recovery keeps the reply of a Y this session
// settled, before the reply was kept or after. It NAKs Y as it would any other, and JetStream answers
// with nothing: a fresh Z does not wait for it.
func TestARecoveredOfferSettledMeanwhileOrdersNothing(t *testing.T) {
	for i, name := range []string{"settled before", "settled after"} {
		t.Run(name, func(t *testing.T) {
			h := newTestHintRig(t, fmt.Sprintf("rg-settled-%d", i), 10, 1)
			y := h.seqs[0] + 50
			settle := func() { h.locked(func(sess *mqttSession) { sess.recordAckedSourceLocked(h.dur, y) }) }
			if i == 0 {
				settle()
			}
			h.locked(func(sess *mqttSession) {
				if !sess.withholdForFastRecoveryLocked(h.dur, y, testInflightAckSubject(h.dur, y, 2)) {
					t.Fatal("fixture: Y's reply was not kept behind X")
				}
			})
			if i == 1 {
				settle()
			}
			h.locked(func(sess *mqttSession) {
				h.entry(0).fast.refusedHere = true
				sess.wakeRecoveryRepliesLocked()
			})
			h.nak(y, "Y's kept reply")
			if !h.offerFresh(y + 1) {
				t.Fatal("Z waits behind Y, which was settled")
			}
		})
	}
}
