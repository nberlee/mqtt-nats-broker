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
)

// A fresh ordinary QoS 1 offer on a durable fresh fast admission is blocked on
// (fastAdmissionBlockedLocked) is withheld: no identifier, no entry and no register. The rig's
// AckWait is a minute and every read here waits at most testMQTTTimeout, so a delivery observed
// came from the blocker's release, never from JetStream's redelivery.

// testRequireFastWithheld waits until the rig's next offer is withheld as a fast-caused marker and
// checks nothing was allocated for it.
func testRequireFastWithheld(t *testing.T, sess *mqttSession, dur string) mqttDeferredKey {
	t.Helper()
	var key mqttDeferredKey
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferredFast {
			if _, withheld := sess.deferred[k]; withheld && k.jsDur == dur {
				key = k
				return nil
			}
		}
		return errors.New("the offer was not withheld by the fast path")
	})
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if pi, _ := sess.cpending.lookup(key.jsDur, key.sseq); pi != 0 {
		t.Fatalf("a withheld offer was allocated identifier %d: %+v", pi, sess.pendingPublish[pi])
	}
	for pi, ack := range sess.pendingPublish {
		if ack != nil {
			t.Fatalf("an entry stands at %d while the only offer is withheld: %+v", pi, ack)
		}
	}
	return key
}

// testRigDurable is the rig subscription's durable.
func testRigDurable(t *testing.T, sess *mqttSession) (string, *ConsumerConfig) {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for sid, cc := range sess.cons {
		if cc != nil {
			return sid, cc
		}
	}
	t.Fatal("fixture: no consumer")
	return _EMPTY_, nil
}

// testRequireFastDelivery reads the rig's next PUBLISH and requires it to be payload on a fast entry.
func testRequireFastDelivery(t *testing.T, rig *testFastRig, payload string) {
	t.Helper()
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(payload))
	rig.sess.mu.Lock()
	ack := rig.sess.pendingPublish[pi]
	rig.sess.mu.Unlock()
	if ack == nil || ack.kind != mqttPendingFast {
		t.Fatalf("%s was not delivered on the fast path: %+v", payload, ack)
	}
}

// TestQoS1FastOfferDuringATentativeAdoptionWaitsForItsSettlement: a re-SUBSCRIBE adopting a drain is
// tentative until its membership save lands, and the stored record still names the drain
// (sess.adoptedDrains). An offer on that durable meanwhile is never a fast allocation, whose loss
// in a crash before either write the old drain would answer as unclaimed, and never a register:
// it is withheld, and the retention's release re-offers it at once. A fresh publication cannot
// reach that window (the subscription barrier holds it until the SUBSCRIBE completes), so the
// retained adoption is installed directly over the live subscription.
func TestQoS1FastOfferDuringATentativeAdoptionWaitsForItsSettlement(t *testing.T) {
	rig := newTestFastRig(t, "fw-tentative-adopt", time.Minute)
	sess := rig.sess
	sid, cc := testRigDurable(t, sess)
	sess.mu.Lock()
	if sess.adoptedDrains == nil {
		sess.adoptedDrains = make(map[string]*mqttDrain)
	}
	sess.adoptedDrains[sid] = &mqttDrain{cc: cc}
	sess.mu.Unlock()
	rig.publish(0)
	testRequireFastWithheld(t, sess, cc.Durable)
	sess.mu.Lock()
	sess.releaseAdoptedRetentionLocked(sid)
	sess.mu.Unlock()
	testRequireFastDelivery(t, rig, "m0")
}

// TestQoS1FastOfferOnATentativeConsumerWaitsForItsPacket: a consumer a SUBSCRIBE packet is creating
// is tentative until the packet's membership commits (a rollback deletes it). An offer on it is
// withheld, and the packet's end re-offers it at once. The window is opened directly on the rig's
// durable; a real SUBSCRIBE packet then runs and its end is the only wake.
func TestQoS1FastOfferOnATentativeConsumerWaitsForItsPacket(t *testing.T) {
	rig := newTestFastRig(t, "fw-tentative-cons", time.Minute)
	sess := rig.sess
	_, cc := testRigDurable(t, sess)
	sess.mu.Lock()
	sess.subPacketPreDurables = map[string]bool{} // every durable is the packet's tentative one
	sess.mu.Unlock()
	rig.publish(0)
	testRequireFastWithheld(t, sess, cc.Durable)
	testMQTTSub(t, 2, rig.c, rig.r, []*mqttFilter{{filter: "fw/other", qos: 1}}, []byte{1})
	testRequireFastDelivery(t, rig, "m0")
}

// TestQoS1FastOfferWaitsForTheResumesRestore: while a resume's checkpoint restore has not run, the
// checkpoint is not this binding's to extend, and a fresh offer is withheld rather than taking a
// register; the restore's end re-offers it. No serving binding reaches this window in production
// (CONNECT opens delivery after the restore), so it is opened on the live session directly.
func TestQoS1FastOfferWaitsForTheResumesRestore(t *testing.T) {
	rig := newTestFastRig(t, "fw-restore-pending", time.Minute)
	sess := rig.sess
	_, cc := testRigDurable(t, sess)
	sess.mu.Lock()
	sess.fastRestorePending = true
	sess.mu.Unlock()
	rig.publish(0)
	testRequireFastWithheld(t, sess, cc.Durable)
	sess.mu.Lock()
	sess.fastRestorePending = false
	sess.kickFastWithheldReleaseLocked()
	sess.mu.Unlock()
	testRequireFastDelivery(t, rig, "m0")
}

// TestQoS1FastOfferWithheldByAFailedUnsubscribeKeepsItsPlace: an UNSUBSCRIBE fences its durable
// while it covers the durable's fast state; an offer X arriving then is withheld. Staging the drain
// drops the durable's markers, and the packet's save definitely fails, so the membership comes
// back: X is still owed, and in its place. The fence's release re-offers it at once, and a later
// publication Y does not overtake it.
func TestQoS1FastOfferWithheldByAFailedUnsubscribeKeepsItsPlace(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-unsub-rollback", "fw/ur"
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: mqttV5ConnPropsSessionExpiry(300)},
		o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK reason = %v", reason)
	}
	if codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}}); len(codes) != 1 || codes[0] != 1 {
		t.Fatalf("SUBACK = %v", codes)
	}
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTResidentSession(t, s, id)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	// m0 stays unacknowledged: the durable has fast state, so the UNSUBSCRIBE covers and fences it.
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, []byte("m0"))
	if _, p, _, ok := testMQTTPollPublishV5(t, r, testMQTTTimeout); !ok || string(p) != "m0" {
		t.Fatalf("fixture: m0 not delivered (%q, %v)", p, ok)
	}
	_, cc := testRigDurable(t, sess)

	var covered atomic.Bool
	mqttTestFastCoverageHook.Set(func(hs *mqttSession) {
		if hs != sess || !covered.CompareAndSwap(false, true) {
			return
		}
		testMQTTPublish(t, pc, pr, 1, false, false, topic, 2, []byte("x"))
		testRequireFastWithheldBeside(t, sess, cc.Durable)
	})
	t.Cleanup(func() { mqttTestFastCoverageHook.Set(nil) })
	var failed atomic.Bool
	saveHook := func(hs *mqttSession) error {
		if hs == sess && covered.Load() && failed.CompareAndSwap(false, true) {
			return errors.New("test: the UNSUBSCRIBE's save definitely fails")
		}
		return nil
	}
	mqttTestSessSaveHookV.Store(&saveHook)
	t.Cleanup(func() { mqttTestSessSaveHookV.Store(nil) })

	codes := testMQTTUnsubV5(t, c, r, 2, []string{topic})
	if len(codes) != 1 || codes[0] != mqttReasonImplementationSpecificError {
		t.Fatalf("UNSUBACK = %v, want the save failure", codes)
	}
	if !covered.Load() || !failed.Load() {
		t.Fatalf("fixture: covered %v, save failed %v", covered.Load(), failed.Load())
	}
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 3, []byte("y"))
	for _, want := range []string{"x", "y"} {
		_, p, _, ok := testMQTTPollPublishV5(t, r, testMQTTTimeout)
		if !ok || string(p) != want {
			t.Fatalf("after the failed UNSUBSCRIBE got %q (delivered %v), want %q: x is owed first", p, ok, want)
		}
	}
}

// testRequireFastWithheldBeside is testRequireFastWithheld for a durable that already has an entry
// standing: it requires only that the newest offer is withheld and unallocated.
func testRequireFastWithheldBeside(t *testing.T, sess *mqttSession, dur string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		sess.mu.Lock()
		for k := range sess.deferredFast {
			if _, withheld := sess.deferred[k]; withheld && k.jsDur == dur {
				pi, _ := sess.cpending.lookup(k.jsDur, k.sseq)
				sess.mu.Unlock()
				if pi != 0 {
					t.Errorf("a withheld offer was allocated identifier %d", pi)
				}
				return
			}
		}
		sess.mu.Unlock()
		if time.Now().After(deadline) {
			t.Errorf("%s", fmt.Sprintf("the offer on fenced durable %q was not withheld", dur))
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// testSetConsumerInactivityLimit imposes or lifts the messages stream's consumer inactivity limit.
func testSetConsumerInactivityLimit(t *testing.T, sess *mqttSession, limit time.Duration) {
	t.Helper()
	si, err := sess.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		t.Fatalf("fixture: lookupStream: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = limit
	if _, err := sess.jsa.updateStream(&cfg); err != nil {
		t.Fatalf("fixture: setting the consumer inactivity limit to %v: %v", limit, err)
	}
}

// TestQoS1FastOfferUnderAConsumerInactivityLimitWaitsForItsLift: a source whose stream imposes a
// consumer inactivity limit is Unsafe for the fast path (nothing would hold its consumer against
// the timer). Its offers are withheld, never given a register, for as long as the limit stands:
// each AckWait re-offer judges the source again and withholds again. Once the limit is lifted, the
// next re-offer's judgment finds it Safe and the offer is delivered on the fast path.
func TestQoS1FastOfferUnderAConsumerInactivityLimitWaitsForItsLift(t *testing.T) {
	const ackWait = 2 * time.Second
	rig := newTestFastRig(t, "fw-inactivity-limit", ackWait)
	sess := rig.sess
	_, cc := testRigDurable(t, sess)
	testSetConsumerInactivityLimit(t, sess, time.Hour)
	// The verdict is judged first, so the offer below meets a standing Unsafe verdict rather than
	// starting the judgment itself (a pending verdict withholds on its own).
	sess.mu.Lock()
	sess.fastSourceVerdictLocked(cc.Durable)
	sess.mu.Unlock()
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if v := sess.fastSources[cc.Durable]; v == nil || v.state != mqttFastSourceUnsafe {
			return fmt.Errorf("the source verdict is not Unsafe under the limit: %+v", v)
		}
		return nil
	})
	rig.publish(0)
	testRequireFastWithheld(t, sess, cc.Durable)
	// Two AckWaits under the limit: re-offered, judged again, withheld again, nothing allocated.
	testMQTTExpectNothing(t, rig.r)
	time.Sleep(2 * ackWait)
	testMQTTExpectNothing(t, rig.r)
	testRequireFastWithheld(t, sess, cc.Durable)
	testSetConsumerInactivityLimit(t, sess, 0)
	testRequireFastDelivery(t, rig, "m0")
}

// TestQoS1FastOfferMeetingAnUnsafeVerdictAfterTheLiftTakesNoRegister: a limit lifted while the
// binding's Unsafe verdict still stands does not open a register route either. The offer meets the
// standing verdict and is withheld; its AckWait re-offer judges the source again, finds it Safe and
// is delivered on the fast path.
func TestQoS1FastOfferMeetingAnUnsafeVerdictAfterTheLiftTakesNoRegister(t *testing.T) {
	rig := newTestFastRig(t, "fw-inactivity-lifted", 2*time.Second)
	sess := rig.sess
	_, cc := testRigDurable(t, sess)
	testSetConsumerInactivityLimit(t, sess, time.Hour)
	sess.mu.Lock()
	sess.fastSourceVerdictLocked(cc.Durable)
	sess.mu.Unlock()
	checkFor(t, 10*time.Second, time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if v := sess.fastSources[cc.Durable]; v == nil || v.state != mqttFastSourceUnsafe {
			return fmt.Errorf("the source verdict is not Unsafe under the limit: %+v", v)
		}
		return nil
	})
	testSetConsumerInactivityLimit(t, sess, 0)
	rig.publish(0)
	testRequireFastDelivery(t, rig, "m0")
}
