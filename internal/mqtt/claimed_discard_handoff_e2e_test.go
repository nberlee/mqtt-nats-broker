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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A QoS 2 delivery whose send section is open when an UNSUBSCRIBE stages its drain is CLAIMED
// although nothing was written (the open section is not proven unsent). A Maximum Packet Size
// refusal then discards it proven-unsent, and the drain's finalizer, not the discard, releases its
// register: through a release request that survives a failed claim-removal save and a restart. A
// re-offer of the claimed source meanwhile is withheld, never given a fresh identifier (which would
// register the exchange again at the drain's grant).

const (
	testClaimedDiscardTopic   = "cd/t"
	testClaimedDiscardPayload = "a payload larger than the subscriber's Maximum Packet Size, so every framing of it is refused"
)

type testClaimedDiscardRig struct {
	t        *testing.T
	o        *Options
	s        *Server
	id       string
	c        net.Conn
	r        *mqttReader
	sess     *mqttSession
	pi       uint16
	release  chan struct{}
	failSave atomic.Bool
	// relPassed is set once the release request's save was let through.
	relPassed atomic.Bool
	// failedSaves counts the claim-removal saves the hook refused.
	failedSaves atomic.Int32
}

// newTestClaimedDiscardRig leaves the subscriber's QoS 2 delivery admitted, its send section held
// open before intent, and the subscription UNSUBSCRIBEd (its drain staged and committed with the
// delivery claimed). Releasing rig.release lets the section run into the size refusal.
func newTestClaimedDiscardRig(t *testing.T, id string) *testClaimedDiscardRig {
	t.Helper()
	return newTestClaimedDiscardRigAt(t, id, 0)
}

// newTestClaimedDiscardRigAt is newTestClaimedDiscardRig with an optional re-SUBSCRIBE at
// regrant (1 or 2) while the section is held, before the UNSUBSCRIBE, so the drain is staged at
// that grant.
func newTestClaimedDiscardRigAt(t *testing.T, id string, regrant byte) *testClaimedDiscardRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	rig := &testClaimedDiscardRig{t: t, o: o, s: s, id: id, release: make(chan struct{})}
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	pw.WriteByte(mqttPropMaxPacketSize)
	pw.WriteUint32(48)
	rig.c, rig.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: pw.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { rig.c.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(t, rig.r); rc != mqttReasonSuccess {
		t.Fatalf("CONNACK reason %#x", rc)
	}
	if codes := testMQTTSubV5(t, rig.c, rig.r, 1, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK = %v", codes)
	}
	testMQTTFlush(t, rig.c, nil, rig.r)
	rig.sess = testMQTTResidentSession(t, s, id)

	parked := make(chan uint16, 1)
	var once sync.Once
	restoreWindow := setMQTTTestMarkerSendWindowHook(func(hs *mqttSession, hpi uint16, window string) bool {
		if hs.id != id || window != mqttMarkerSendReserved {
			return true
		}
		once.Do(func() {
			parked <- hpi
			<-rig.release
		})
		return true
	})
	t.Cleanup(func() {
		select {
		case <-rig.release:
		default:
			close(rig.release)
		}
		restoreWindow()
	})
	// Only the CLAIM-REMOVAL save fails: the save that records the release request (the first
	// one made while the claim carries it) lands, and every later save fails while failSave is
	// set.
	saveHook := func(hs *mqttSession) error {
		if hs != rig.sess || !rig.failSave.Load() {
			return nil
		}
		if !rig.relPassed.Load() {
			hs.mu.Lock()
			st := rig.claimLocked()
			relSet := st != nil && st.rel != nil
			hs.mu.Unlock()
			if relSet {
				rig.relPassed.Store(true)
			}
			return nil
		}
		rig.failedSaves.Add(1)
		return errors.New("test: the claim-removal save definitely fails")
	}
	mqttTestSessSaveHookV.Store(&saveHook)
	t.Cleanup(func() { mqttTestSessSaveHookV.Store(nil) })

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { pc.Close() })
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, testClaimedDiscardTopic, 1, []byte(testClaimedDiscardPayload))
	select {
	case rig.pi = <-parked:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the delivery's send section never opened")
	}
	if regrant != 0 {
		if codes := testMQTTSubV5(t, rig.c, rig.r, 5, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: regrant}}); len(codes) != 1 || codes[0] != regrant {
			t.Fatalf("fixture: the re-SUBSCRIBE at QoS %d: SUBACK = %v", regrant, codes)
		}
	}
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testClaimedDiscardTopic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	rig.sess.mu.Lock()
	st := rig.claimLocked()
	claimedHere := st != nil && st.claimed && st.pi == rig.pi
	desc := fmt.Sprintf("%+v", st)
	rig.sess.mu.Unlock()
	if !claimedHere {
		t.Fatalf("fixture: the drain does not claim the open-section delivery at %d: %s", rig.pi, desc)
	}
	return rig
}

// claimLocked is the drain's claim on the rig's delivery, or nil.
func (rig *testClaimedDiscardRig) claimLocked() *drainSeq {
	for _, d := range rig.sess.drainByDur {
		for _, st := range d.seqs {
			if st != nil && st.pi == rig.pi {
				return st
			}
		}
	}
	return nil
}

// requireNoFreshAllocation fails if anything allocated an identifier for the rig's session over
// window (the claimed source's re-offers arrive every AckWait).
func (rig *testClaimedDiscardRig) requireNoFreshAllocation(window time.Duration) {
	rig.t.Helper()
	rig.sess.mu.Lock()
	before := rig.sess.last_pi
	rig.sess.mu.Unlock()
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		rig.sess.mu.Lock()
		after, n := rig.sess.last_pi, len(rig.sess.pendingPublish)
		rig.sess.mu.Unlock()
		if after != before || n != 0 {
			rig.t.Fatalf("a re-offer of the claimed source was allocated an identifier (last %d -> %d, %d entries)", before, after, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// requireRemovalFailed fails unless a claim-removal save was actually refused (the fixture
// reached the failure it is about).
func (rig *testClaimedDiscardRig) requireRemovalFailed() {
	rig.t.Helper()
	checkFor(rig.t, 10*time.Second, 5*time.Millisecond, func() error {
		if rig.failedSaves.Load() == 0 {
			return errors.New("no claim-removal save has been refused yet")
		}
		return nil
	})
}

// requireConverged waits until the claim is removed, the drain retired and the identifier free.
func (rig *testClaimedDiscardRig) requireConverged() {
	rig.t.Helper()
	checkFor(rig.t, 20*time.Second, 20*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if st := rig.claimLocked(); st != nil {
			return fmt.Errorf("the claim on %d stands: %+v", rig.pi, st)
		}
		if len(rig.sess.drains) != 0 {
			return fmt.Errorf("%d drain(s) outlived their last claim", len(rig.sess.drains))
		}
		if h := rig.sess.sendsInFlight[rig.pi]; h != nil && h.slotOwed != nil {
			return fmt.Errorf("identifier %d is still excluded", rig.pi)
		}
		return nil
	})
	subject := mqttInflightSubject(rig.sess.idHash, rig.sess.gen, rig.pi)
	if rec, _, err := rig.sess.asm.loadInflightRecord(subject); err == nil && rec != nil {
		rig.t.Fatalf("the discarded delivery's register outlived the claim: %+v", rec)
	}
}

// TestClaimedDiscardSurvivesAFailedClaimRemovalWithoutAFreshIdentifier: the claimed delivery is
// discarded at the size refusal, its claim-removal save definitely fails, and the claimed source
// is re-offered at every AckWait meanwhile: nothing allocates an identifier for it, the claim keeps
// its release request, and once storage answers the finalizer's retry removes the claim and frees
// the identifier.
func TestClaimedDiscardSurvivesAFailedClaimRemovalWithoutAFreshIdentifier(t *testing.T) {
	rig := newTestClaimedDiscardRig(t, "cd-failed-save")
	rig.failSave.Store(true)
	close(rig.release)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if rig.sess.pendingPublish[rig.pi] != nil {
			return errors.New("the oversized delivery has not been discarded yet")
		}
		st := rig.claimLocked()
		if st == nil || !st.claimed || st.rel == nil {
			return fmt.Errorf("the failed save must leave the claim with its release request: %+v", st)
		}
		return nil
	})
	rig.requireNoFreshAllocation(3 * time.Second)
	rig.requireRemovalFailed()
	rig.failSave.Store(false)
	rig.requireConverged()
}

// TestClaimedDiscardHoldsTheDrainAgainstAdoption: while a claimed discard's register release is
// outstanding, a positive-QoS re-SUBSCRIBE of the same filter is refused rather than adopting the
// drain (which would take the claim from the finalizer and leave the register to nobody); once the
// claim's removal lands, the filter is servable again.
func TestClaimedDiscardHoldsTheDrainAgainstAdoption(t *testing.T) {
	rig := newTestClaimedDiscardRig(t, "cd-adoption")
	rig.failSave.Store(true)
	close(rig.release)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if st := rig.claimLocked(); st == nil || !st.claimed || st.rel == nil {
			return fmt.Errorf("the release is not outstanding yet: %+v", st)
		}
		return nil
	})
	if codes := testMQTTSubV5(t, rig.c, rig.r, 3, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != mqttSubAckFailure {
		t.Fatalf("a re-SUBSCRIBE over an outstanding claimed release must fail, SUBACK = %v", codes)
	}
	rig.sess.mu.Lock()
	st := rig.claimLocked()
	stillClaimed := st != nil && st.claimed
	rig.sess.mu.Unlock()
	if !stillClaimed {
		t.Fatal("the re-SUBSCRIBE took the claim from the drain")
	}
	rig.requireRemovalFailed()
	rig.failSave.Store(false)
	rig.requireConverged()
	if codes := testMQTTSubV5(t, rig.c, rig.r, 4, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("once the claim's removal landed the filter must be servable, SUBACK = %v", codes)
	}
}

// TestClaimedDiscardConvergesAfterARestart: the broker restarts after the failed claim-removal
// save; recovery reads the claim's release request and finishes it, and nothing allocates an
// identifier for the claimed source on the resumed session.
func TestClaimedDiscardConvergesAfterARestart(t *testing.T) {
	rig := newTestClaimedDiscardRig(t, "cd-restart")
	rig.failSave.Store(true)
	close(rig.release)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if st := rig.claimLocked(); st == nil || !st.claimed || st.rel == nil {
			return fmt.Errorf("the release is not outstanding yet: %+v", st)
		}
		return nil
	})
	rig.c.Close()
	rig.requireRemovalFailed()
	rig.failSave.Store(false)
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.id, props: mqttV5ConnPropsSessionExpiry(3600)}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess || !present {
		t.Fatalf("resume: reason %#x, present %v", rc, present)
	}
	rig.c, rig.r = c, r
	rig.sess = testMQTTResidentSession(t, rig.s, rig.id)
	rig.requireConverged()
	rig.requireNoFreshAllocation(2 * time.Second)
}

// awaitUnrecordedHandOff waits until the discard has handed the register to the
// drain and every save has been refused, so no release request stands: the hand-off mark is the
// only thing the claim carries.
func (rig *testClaimedDiscardRig) awaitUnrecordedHandOff() {
	rig.t.Helper()
	checkFor(rig.t, 10*time.Second, 5*time.Millisecond, func() error {
		if rig.failedSaves.Load() == 0 {
			return errors.New("no release-request save has been refused yet")
		}
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if rig.sess.pendingPublish[rig.pi] != nil {
			return errors.New("the oversized delivery has not been discarded yet")
		}
		if st := rig.claimLocked(); st == nil || !st.claimed || !st.disposing || st.rel != nil {
			return fmt.Errorf("the claim does not carry an unrecorded hand-off: %+v", st)
		}
		return nil
	})
}

// TestClaimedDiscardHoldsTheDrainBeforeItsReleaseIsRecorded: between the hand-off and a recorded
// release request (here every save fails, so none is recorded), the hand-off alone holds the drain:
// a positive-QoS re-SUBSCRIBE is refused rather than adopting a drain whose register nobody would
// then release.
func TestClaimedDiscardHoldsTheDrainBeforeItsReleaseIsRecorded(t *testing.T) {
	rig := newTestClaimedDiscardRig(t, "cd-adoption-unrecorded")
	rig.relPassed.Store(true) // refuse every save, the release request's included
	rig.failSave.Store(true)
	close(rig.release)
	rig.awaitUnrecordedHandOff()
	if codes := testMQTTSubV5(t, rig.c, rig.r, 3, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != mqttSubAckFailure {
		t.Fatalf("a re-SUBSCRIBE over an unrecorded hand-off must fail, SUBACK = %v", codes)
	}
	rig.sess.mu.Lock()
	st := rig.claimLocked()
	stillClaimed := st != nil && st.claimed
	rig.sess.mu.Unlock()
	if !stillClaimed {
		t.Fatal("the re-SUBSCRIBE took the claim from the drain")
	}
	rig.failSave.Store(false)
	rig.requireConverged()
	if codes := testMQTTSubV5(t, rig.c, rig.r, 4, []mqttV5SubFilter{{topic: testClaimedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("once the claim's removal landed the filter must be servable, SUBACK = %v", codes)
	}
}

// TestClaimedDiscardConvergesAfterARestartBeforeItsReleaseIsRecorded: the broker restarts while no
// release request was ever recorded. The register and its marker survived the hand-off, so recovery
// rebuilds the claimed delivery's mapping; its resend meets the same size refusal, is handed off
// again, and converges with no register left behind.
func TestClaimedDiscardConvergesAfterARestartBeforeItsReleaseIsRecorded(t *testing.T) {
	rig := newTestClaimedDiscardRig(t, "cd-restart-unrecorded")
	rig.relPassed.Store(true)
	rig.failSave.Store(true)
	close(rig.release)
	rig.awaitUnrecordedHandOff()
	subject := mqttInflightSubject(rig.sess.idHash, rig.sess.gen, rig.pi)
	if rec, _, err := rig.sess.asm.loadInflightRecord(subject); err != nil || rec == nil {
		t.Fatalf("the handed-off register must survive until the drain releases it: %+v, %v", rec, err)
	}
	rig.c.Close()
	rig.failSave.Store(false)
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	pw.WriteByte(mqttPropMaxPacketSize)
	pw.WriteUint32(48)
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.id, props: pw.Bytes()}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess || !present {
		t.Fatalf("resume: reason %#x, present %v", rc, present)
	}
	rig.c, rig.r = c, r
	rig.sess = testMQTTResidentSession(t, rig.s, rig.id)
	rig.requireConverged()
	rig.requireNoFreshAllocation(2 * time.Second)
}

// TestClaimedDiscardUnderALoweredGrantWritesNoQoS1Register: the subscription is re-SUBSCRIBEd at
// QoS 1 while the QoS 2 delivery's section is held, so the drain is staged at grant 1 claiming a
// QoS 2 exchange. The discard and the failed claim removal then leave the claimed source to be
// re-offered at that grant: nothing allocates an identifier for it, so no register is written at
// QoS 1 (an in-flight QoS 2 message is never re-registered as QoS 1), and the release converges.
func TestClaimedDiscardUnderALoweredGrantWritesNoQoS1Register(t *testing.T) {
	rig := newTestClaimedDiscardRigAt(t, "cd-lowered-grant", 1)
	rig.sess.mu.Lock()
	var grant byte
	for _, d := range rig.sess.drainByDur {
		if d.seqs != nil {
			for _, st := range d.seqs {
				if st != nil && st.pi == rig.pi {
					grant = d.qos
				}
			}
		}
	}
	rig.sess.mu.Unlock()
	if grant != 1 {
		t.Fatalf("fixture: the drain claiming %d must be staged at grant 1, got %d", rig.pi, grant)
	}
	rig.failSave.Store(true)
	close(rig.release)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if st := rig.claimLocked(); st == nil || !st.claimed || st.rel == nil {
			return fmt.Errorf("the release is not outstanding yet: %+v", st)
		}
		return nil
	})
	rig.requireNoFreshAllocation(3 * time.Second)
	for pi := uint16(1); pi <= 4; pi++ {
		subject := mqttInflightSubject(rig.sess.idHash, rig.sess.gen, pi)
		if rec, _, err := rig.sess.asm.loadInflightRecord(subject); err == nil && rec != nil && rec.QoS != 2 {
			t.Fatalf("a register at QoS %d was written for identifier %d: %+v", rec.QoS, pi, rec)
		}
	}
	rig.requireRemovalFailed()
	rig.failSave.Store(false)
	rig.requireConverged()
}
