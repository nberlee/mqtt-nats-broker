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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testFastRig is one persistent 3.1.1 QoS 1 subscriber on "fw/t" and a clean publisher.
type testFastRig struct {
	t    *testing.T
	o    *Options
	s    *Server
	id   string
	c    net.Conn
	r    *mqttReader
	pc   net.Conn
	pr   *mqttReader
	sess *mqttSession
}

func newTestFastRig(t *testing.T, id string, ackWait time.Duration) *testFastRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = ackWait
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	rig := &testFastRig{t: t, o: o, s: s, id: id}
	rig.connect(false)
	testMQTTSub(t, 1, rig.c, rig.r, []*mqttFilter{{filter: "fw/t", qos: 1}}, []byte{1})
	testMQTTFlush(t, rig.c, nil, rig.r)
	rig.pc, rig.pr = testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { rig.pc.Close() })
	testMQTTCheckConnAck(t, rig.pr, mqttConnAckRCConnectionAccepted, false)
	return rig
}

func (rig *testFastRig) connect(present bool) {
	rig.t.Helper()
	rig.c, rig.r = testMQTTConnect(rig.t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	c := rig.c
	rig.t.Cleanup(func() { c.Close() })
	testMQTTCheckConnAck(rig.t, rig.r, mqttConnAckRCConnectionAccepted, present)
	rig.sess = testMQTTGetClient(rig.t, rig.s, rig.id).mqtt.sess
}

func (rig *testFastRig) publish(i int) {
	rig.t.Helper()
	testMQTTPublish(rig.t, rig.pc, rig.pr, 1, false, false, "fw/t", uint16(i%60000+1), []byte(fmt.Sprintf("m%d", i)))
}

// held reports whether pi is unavailable to a new allocation: an entry, a send hold or a settlement
// hold occupies it.
func (rig *testFastRig) held(pi uint16) bool {
	rig.sess.mu.Lock()
	defer rig.sess.mu.Unlock()
	return rig.sess.pendingPublish[pi] != nil || rig.sess.custody.holdsPI(pi) || rig.sess.sendReservedLocked(pi)
}

// settled reports that nothing of the fast path is left in flight.
func (rig *testFastRig) settled() bool {
	rig.sess.mu.Lock()
	defer rig.sess.mu.Unlock()
	return len(rig.sess.pendingPublish) == 0 && len(rig.sess.fastSettling) == 0
}

// TestQoS1FastPubAckBeforeTheFrameIsConsumedNeverSettles (I-a): a PUBACK is eligible only once a frame
// of the allocation was consumed on this binding, decided on arrival. One that arrives while the
// writer is held before the consume is ignored and never becomes valid; the PUBACK to the frame
// settles it.
func TestQoS1FastPubAckBeforeTheFrameIsConsumedNeverSettles(t *testing.T) {
	rig := newTestFastRig(t, "fw-early", time.Minute)
	reached, release := make(chan uint16, 1), make(chan struct{})
	var once sync.Once
	mqttTestFastSectionOpenHook.Set(func(sess *mqttSession, pi uint16) {
		if sess.id != rig.id {
			return
		}
		once.Do(func() {
			reached <- pi
			<-release
		})
	})
	t.Cleanup(func() {
		mqttTestFastSectionOpenHook.Set(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	rig.publish(0)
	var pi uint16
	select {
	case pi = <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the fast section never opened")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	// The read loop processes it while the section waits before its write.
	time.Sleep(200 * time.Millisecond)
	close(release)

	if got := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0")); got != pi {
		t.Fatalf("the frame went out under %d, want %d", got, pi)
	}
	time.Sleep(200 * time.Millisecond)
	rig.sess.mu.Lock()
	ack := rig.sess.pendingPublish[pi]
	open := ack != nil && ack.kind == mqttPendingFast && len(rig.sess.fastSettling) == 0
	rig.sess.mu.Unlock()
	if !open {
		t.Fatalf("the PUBACK sent before the frame was consumed settled the allocation: %+v", ack)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if !rig.settled() || rig.held(pi) {
			return errors.New("the PUBACK to the frame did not settle it")
		}
		return nil
	})
}

// TestQoS1FastPubAckReleasesAFastHold (I1): a possibly-attempted allocation removed by anything but
// its own PUBACK leaves a Fast Hold at its identifier, named by the checkpoint as a hold; the PUBACK
// for that frame releases the hold, and the checkpoint drops it.
func TestQoS1FastPubAckReleasesAFastHold(t *testing.T) {
	rig := newTestFastRig(t, "fw-hold", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))

	// A remover other than the PUBACK: the production I1 path every such remover takes.
	rig.sess.mu.Lock()
	rig.sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	ack := rig.sess.pendingPublish[pi]
	hold := ack != nil && ack.fastHold
	rig.sess.mu.Unlock()
	if !hold {
		t.Fatalf("a possibly-attempted fast allocation left no Fast Hold: %+v", ack)
	}
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].D == mqttQoS1CkHold && ck.E[0].P == pi
	})

	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if rig.held(pi) {
			return fmt.Errorf("identifier %d is still held after the PUBACK for its frame", pi)
		}
		return nil
	})
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
}

// TestQoS1FastSettlementRetriesALostConfirmationWithoutAReoffer: a PUBACK whose source confirmation
// is lost keeps its settlement record and its identifier, and the session's settlement driver
// confirms it again with no re-offer of the source (AckWait is a minute) and no client packet.
func TestQoS1FastSettlementRetriesALostConfirmationWithoutAReoffer(t *testing.T) {
	rig := newTestFastRig(t, "fw-retry", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	dur := testOnlyConsumerDurable(t, rig.sess)

	var drops atomic.Int32
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		return strings.Contains(reply, dur) && drops.Add(1) == 1
	})
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)

	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if drops.Load() == 0 {
			return errors.New("the confirmation was never submitted")
		}
		return nil
	})
	rig.sess.mu.Lock()
	settling := len(rig.sess.fastSettling)
	rig.sess.mu.Unlock()
	if settling != 1 || !rig.held(pi) {
		t.Fatalf("a lost confirmation must keep its settlement and identifier (settlements %d, held %v)", settling, rig.held(pi))
	}
	checkFor(t, 60*time.Second, 50*time.Millisecond, func() error {
		if !rig.settled() || rig.held(pi) {
			return errors.New("the settlement driver has not confirmed it yet")
		}
		return nil
	})
	if drops.Load() < 2 {
		t.Fatalf("the settlement ended without a second confirmation (%d submissions)", drops.Load())
	}
	testMQTTExpectNothing(t, rig.r)
}

// TestQoS1FastCleanStartReleasesItsSettlementsIdentifiers: a Clean Start that reuses the session
// object discards the old generation's fast settlements together with the identifier each holds by
// its nonce. Kept, the hold would outlive the only record that could release it, and the identifier
// would stay out of the new generation's allocation for the object's lifetime.
func TestQoS1FastCleanStartReleasesItsSettlementsIdentifiers(t *testing.T) {
	rig := newTestFastRig(t, "fw-clean-settle", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	dur := testOnlyConsumerDurable(t, rig.sess)

	var drops atomic.Int32
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if strings.Contains(reply, dur) {
			drops.Add(1)
			return true
		}
		return false
	})
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		settling := len(rig.sess.fastSettling)
		rig.sess.mu.Unlock()
		if drops.Load() == 0 || settling != 1 || !rig.held(pi) {
			return fmt.Errorf("no outstanding settlement holding %d yet (drops %d, settlements %d)", pi, drops.Load(), settling)
		}
		return nil
	})

	old := rig.sess
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	t.Cleanup(func() { c2.Close() })
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, false)
	if sess := testMQTTGetClient(t, rig.s, rig.id).mqtt.sess; sess != old {
		t.Fatal("fixture: the Clean Start did not reuse the session object")
	}
	old.mu.Lock()
	settling := len(old.fastSettling)
	reserved := old.sendReservedLocked(pi)
	old.mu.Unlock()
	if settling != 0 || reserved {
		t.Fatalf("after Clean Start: %d settlement(s), identifier %d still reserved %v", settling, pi, reserved)
	}
}

// TestQoS1FastSettlementEndsOnlyOnAProvenConsumerDeletion: a settlement whose confirmations keep
// failing stays, with its identifier held; only an authoritative consumer-not-found ends it.
func TestQoS1FastSettlementEndsOnlyOnAProvenConsumerDeletion(t *testing.T) {
	rig := newTestFastRig(t, "fw-cnf", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	dur := testOnlyConsumerDurable(t, rig.sess)

	var drops atomic.Int32
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if strings.Contains(reply, dur) {
			drops.Add(1)
			return true
		}
		return false
	})
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)

	// Two failed confirmations: a timeout does not end it.
	checkFor(t, 60*time.Second, 50*time.Millisecond, func() error {
		if drops.Load() < 2 {
			return fmt.Errorf("%d confirmation(s) submitted", drops.Load())
		}
		return nil
	})
	rig.sess.mu.Lock()
	settling := len(rig.sess.fastSettling)
	rig.sess.mu.Unlock()
	if settling != 1 || !rig.held(pi) {
		t.Fatalf("failed confirmations ended the settlement (settlements %d, held %v)", settling, rig.held(pi))
	}

	if _, err := rig.sess.jsa.deleteConsumer(mqttStreamName, dur, false, mqttDeleteForeground); err != nil {
		t.Fatalf("deleting the consumer: %v", err)
	}
	checkFor(t, 60*time.Second, 50*time.Millisecond, func() error {
		if !rig.settled() || rig.held(pi) {
			return errors.New("the settlement outlived its proven-deleted consumer")
		}
		return nil
	})
}

// TestQoS1FastCheckpointWritesAreNotPerDelivery: the checkpoint is written once at the end of a
// sending callback and coalesced otherwise, so a backlog delivered after a reconnect writes fewer
// snapshots than it sends frames, and a burst of PUBACKs writes a few coalesced snapshots, never one
// per PUBACK.
func TestQoS1FastCheckpointWritesAreNotPerDelivery(t *testing.T) {
	rig := newTestFastRig(t, "fw-count", time.Minute)
	const n = 40
	rig.c.Close()
	testReconcileClientGone(t, rig.s, rig.id)
	for i := 0; i < n; i++ {
		rig.publish(i)
	}
	var writes atomic.Int32
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, getHash(rig.id)) {
			writes.Add(1)
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })

	rig.connect(true)
	pis := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		pis = append(pis, testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(fmt.Sprintf("m%d", i))))
	}
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == n })
	sends := writes.Load()
	if sends >= n {
		t.Fatalf("%d checkpoint writes for %d deliveries: one per delivery", sends, n)
	}

	writes.Store(0)
	w := newMQTTWriter(0)
	for _, pi := range pis {
		w.WriteByte(mqttPacketPubAck)
		w.WriteVarInt(2)
		w.WriteUint16(pi)
	}
	if _, err := testMQTTWrite(rig.c, w.Bytes()); err != nil {
		t.Fatalf("writing the PUBACKs: %v", err)
	}
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("the PUBACKs have not settled")
		}
		return nil
	})
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
	if acks := writes.Load(); acks >= n/4 {
		t.Fatalf("%d checkpoint writes for %d PUBACKs: settlements are not coalesced", acks, n)
	} else {
		t.Logf("%d deliveries: %d writes; %d PUBACKs: %d writes", n, sends, n, acks)
	}
}

// TestQoS1FastMalformedCheckpointRefusesTheResume: a checkpoint body the format does not define is
// refused at the resume, never read around.
func TestQoS1FastMalformedCheckpointRefusesTheResume(t *testing.T) {
	rig := newTestFastRig(t, "fw-malformed", time.Minute)
	rig.sess.mu.Lock()
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	rig.c.Close()
	testReconcileClientGone(t, rig.s, rig.id)
	if _, err := rig.sess.jsa.storeMsg(mqttQoS1CheckpointSubject(getHash(rig.id), gen), 0, []byte(`{"v":1,"t":`)); err != nil {
		t.Fatalf("planting the malformed checkpoint: %v", err)
	}
	// WithError: a refusal that closes the connection is one of the two correct answers.
	c, _, cerr := testMQTTConnectRetryWithError(t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port, 0)
	if c != nil {
		defer c.Close()
	}
	if cerr == nil {
		testMQTTExpectRefusedResume(t, c)
	}
}

// TestQoS1FastLocalResumeCarriesWhatOnlyTheFinalFlushRecorded: a same-process resume writes the old
// tenure's final snapshot before its acceptance reads the checkpoint. With every earlier write of
// the delivery failed, the final flush is the only record of it, and the delivery still arrives
// under its identifier with DUP set.
func TestQoS1FastLocalResumeCarriesWhatOnlyTheFinalFlushRecorded(t *testing.T) {
	rig := newTestFastRig(t, "fw-final", time.Minute)
	var allow atomic.Bool
	var refused atomic.Int32
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if !strings.Contains(subject, getHash(rig.id)) || allow.Load() {
			return nil
		}
		refused.Add(1)
		return errors.New("test: the checkpoint write is refused")
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	mqttTestFastFinalFlushHook.Set(func(sess *mqttSession) {
		if sess.id == rig.id {
			allow.Store(true)
		}
	})
	t.Cleanup(func() { mqttTestFastFinalFlushHook.Set(nil) })

	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if refused.Load() == 0 {
			return errors.New("the callback's checkpoint write was not attempted")
		}
		return nil
	})
	if ck, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), rig.sess.gen); err != nil || len(ck.Body.E) != 0 {
		t.Fatalf("fixture: the delivery reached the checkpoint before the final flush: %+v (%v)", ck, err)
	}

	rig.c.Close()
	rig.connect(true)
	if !allow.Load() {
		t.Fatal("fixture: the resume ran no final flush")
	}
	if got := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1|mqttPubFlagDup, []byte("m0")); got != pi {
		t.Fatalf("the resumed delivery came under %d, want %d", got, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("not settled")
		}
		return nil
	})
}

// TestQoS1FastForeignTenureStopsTheWriterAndClosesAdmission: a checkpoint written under another
// tenure (a successor accepted over this binding) is never overwritten: the next write of this
// tenure reads it, stops its writer and closes fast admission, so a fresh QoS 1 offer is withheld.
func TestQoS1FastForeignTenureStopsTheWriterAndClosesAdmission(t *testing.T) {
	rig := newTestFastRig(t, "fw-foreign", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 })

	rig.sess.mu.Lock()
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	cur, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
	if err != nil {
		t.Fatalf("reading the checkpoint: %v", err)
	}
	foreign := mqttNewQoS1Checkpoint(mqttNewInflightNonce())
	body, err := mqttEncodeQoS1Checkpoint(foreign)
	if err != nil {
		t.Fatal(err)
	}
	subj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	if _, err := rig.sess.jsa.storeQoS1CheckpointCAS(subj, cur.Seq, body); err != nil {
		t.Fatalf("planting the successor's checkpoint: %v", err)
	}

	// A change of this tenure: its write meets the foreign checkpoint.
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if w := rig.sess.fastCk; w == nil || !w.stopped {
			return errors.New("the writer has not stopped")
		}
		return nil
	})
	if after, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen); err != nil || after.Body.T != foreign.T {
		t.Fatalf("the successor's checkpoint was overwritten: %+v (%v)", after, err)
	}
	rig.publish(1)
	testMQTTExpectNothingFor(t, rig.r, time.Second)
}

// TestQoS1FastBurstKeepsPublishOrderThroughWithheldOffers: a burst to a fresh binding meets offers
// withheld while the source verdict is pending (and while the checkpoint covers earlier sends); their
// NAKs remove their markers, and a later source's offer must still wait behind a NAKed one whose
// re-offer is on its way. Statistical: each round is a fresh binding, and the defect this pins showed
// in about one round in three.
func TestQoS1FastBurstKeepsPublishOrderThroughWithheldOffers(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "fw-order-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	const n = 100
	for round := 0; round < 8; round++ {
		id, topic := fmt.Sprintf("fw-order-%d", round), fmt.Sprintf("fw/order/%d", round)
		c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
		testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
		testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: topic, qos: 1}}, []byte{1})
		testMQTTFlush(t, c, nil, r)
		w := newMQTTWriter(0)
		for i := 0; i < n; i++ {
			p := []byte(fmt.Sprintf("m%d", i))
			w.WriteByte(mqttPacketPub | 0x2)
			w.WriteVarInt(2 + len(topic) + 2 + len(p))
			w.WriteBytes([]byte(topic))
			w.WriteUint16(uint16(i + 1))
			w.Write(p)
		}
		if _, err := testMQTTWrite(pc, w.Bytes()); err != nil {
			t.Fatalf("publishing the burst: %v", err)
		}
		for i := 0; i < n; i++ {
			_, pi, _, payload := testMQTTReadPubPacket(t, r)
			if want := fmt.Sprintf("m%d", i); string(payload) != want {
				t.Fatalf("round %d: delivery %d is %q, want %q: delivery order is not publish order", round, i, payload, want)
			}
			testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
		}
		// The publisher's PUBACKs.
		for i := 0; i < n; i++ {
			testMQTTReadPIPacket(mqttPacketPubAck, t, pr, uint16(i+1))
		}
		c.Close()
	}
}

// TestQoS1FastSettlementHoldsItsConsumerThroughRetirement: a settlement still confirming its source
// holds the consumer an UNSUBSCRIBE retires (draining refused under a consumer inactivity limit
// imposed after the delivery): nothing else of the delivery is left to hold it, the delete is
// withheld until the confirmation lands, and then the consumer is retired.
func TestQoS1FastSettlementHoldsItsConsumerThroughRetirement(t *testing.T) {
	rig := newTestFastRig(t, "fw-settle-hold", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	dur := testOnlyConsumerDurable(t, rig.sess)

	var dropping atomic.Bool
	dropping.Store(true)
	mqttTestSourceAckDropHook.Set(func(reply string) bool { return dropping.Load() && strings.Contains(reply, dur) })
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if len(rig.sess.fastSettling) != 1 || len(rig.sess.pendingPublish) != 0 {
			return errors.New("the PUBACK has not become a settlement")
		}
		return nil
	})

	si, err := rig.sess.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		t.Fatalf("lookupStream: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = time.Hour
	if _, err := rig.sess.jsa.updateStream(&cfg); err != nil {
		t.Fatalf("imposing the limit: %v", err)
	}
	testMQTTUnsub(t, 1, rig.c, rig.r, []*mqttFilter{{filter: "fw/t"}})
	testMQTTFlush(t, rig.c, nil, rig.r)
	if n := testDrainCount(rig.sess); n != 0 {
		t.Fatalf("fixture: a drain was staged (%d) under the limit", n)
	}
	time.Sleep(2 * time.Second)
	if ci, err := rig.sess.jsa.lookupConsumer(mqttStreamName, dur); err != nil || ci == nil {
		t.Fatalf("the consumer was deleted while a settlement still confirmed its source (err=%v)", err)
	}

	dropping.Store(false)
	checkFor(t, 60*time.Second, 100*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("the settlement has not confirmed")
		}
		if ci, err := rig.sess.jsa.lookupConsumer(mqttStreamName, dur); err == nil && ci != nil {
			return errors.New("the consumer outlived its last settlement")
		}
		return nil
	})
}

// TestQoS1FastUnreadCheckpointKeepsAdmissionClosed (I-c): an idle write (a settlement, no new send)
// whose expected-sequence write fails and whose re-read returns no answer leaves the writer without
// a base it can attribute; fast admission stays closed until a snapshot lands, although every ended
// callback's sends were already covered, and reopens with no further send once storage answers.
func TestQoS1FastUnreadCheckpointKeepsAdmissionClosed(t *testing.T) {
	rig := newTestFastRig(t, "fw-unread", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 })

	var failing atomic.Bool
	var reads atomic.Int32
	failing.Store(true)
	ckSubj := mqttQoS1CheckpointSubject(getHash(rig.id), rig.sess.gen)
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if subject == ckSubj && failing.Load() {
			return errors.New("test: the expected-sequence write is refused")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	restoreRead := setMQTTTestLoadLastMsgHook(func(_, subject string) error {
		if subject == ckSubj && failing.Load() {
			reads.Add(1)
			return errors.New("test: the checkpoint read returns no answer")
		}
		return nil
	})
	t.Cleanup(restoreRead)

	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if reads.Load() == 0 {
			return errors.New("the idle write's re-read has not run")
		}
		return nil
	})
	rig.publish(1)
	testMQTTExpectNothingFor(t, rig.r, time.Second)

	failing.Store(false)
	got := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m1"))
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, got)
}

// TestQoS1FastFirstBaseReadOfAForeignTenureStops (I-c): a writer's first base is a read showing its
// own tenure, open. When another tenure installed the checkpoint first (this acceptance's response
// lost, a successor accepted), the first write's read shows the foreign tenure: the writer stops,
// fast admission closes, and the successor's checkpoint is left as it is.
func TestQoS1FastFirstBaseReadOfAForeignTenureStops(t *testing.T) {
	rig := newTestFastRig(t, "fw-firstbase", time.Minute)
	rig.sess.mu.Lock()
	gen := rig.sess.gen
	base := uint64(0)
	if w := rig.sess.fastCk; w != nil {
		base = w.base
	}
	rig.sess.mu.Unlock()
	if base != 0 {
		t.Fatalf("fixture: the writer already has a base (%d); its first read is what this decides", base)
	}
	cur, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
	if err != nil {
		t.Fatalf("reading the checkpoint: %v", err)
	}
	foreign := mqttNewQoS1Checkpoint(mqttNewInflightNonce())
	body, err := mqttEncodeQoS1Checkpoint(foreign)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.sess.jsa.storeQoS1CheckpointCAS(mqttQoS1CheckpointSubject(getHash(rig.id), gen), cur.Seq, body); err != nil {
		t.Fatalf("planting the successor's checkpoint: %v", err)
	}

	rig.publish(0)
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if w := rig.sess.fastCk; w == nil || !w.stopped {
			return errors.New("the writer has not stopped on its first read")
		}
		return nil
	})
	if after, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen); err != nil || after.Body.T != foreign.T || len(after.Body.E) != 0 {
		t.Fatalf("the successor's checkpoint was overwritten: %+v (%v)", after, err)
	}
	rig.publish(1)
	testMQTTExpectNothingFor(t, rig.r, time.Second)
}

// TestQoS1FastAcceptRecomposesOverAPredecessorSnapshot (I-b): a resume carries the checkpoint it
// read into its acceptance at the sequence it read. A predecessor snapshot that lands between that
// read and the acceptance's commit moves the sequence, so the acceptance does not land over it: it
// recomposes over a fresh read, and the accepted checkpoint carries the predecessor's entry.
func TestQoS1FastAcceptRecomposesOverAPredecessorSnapshot(t *testing.T) {
	rig := newTestFastRig(t, "fw-recompose", time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.sess.mu.Lock()
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	rig.c.Close()
	testReconcileClientGone(t, rig.s, rig.id)

	const lateP = uint16(7)
	lateN := mqttNewInflightNonce()
	var planted atomic.Int32
	commit := func(at *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if at.Checkpoint == nil || at.Attempt == nil || at.Attempt.ID != rig.id || planted.Load() != 0 {
			return send()
		}
		planted.Add(1)
		// THE PREDECESSOR'S LATE SNAPSHOT, under the tenure the acceptance read, at the sequence
		// it read: it lands, and the acceptance's expected sequence no longer holds.
		prev, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
		if err != nil {
			t.Errorf("reading the checkpoint inside the acceptance: %v", err)
			return send()
		}
		late := mqttNewQoS1Checkpoint(prev.Body.T)
		late.E = []mqttQoS1CheckpointEntry{{D: mqttQoS1CkOpen, P: lateP, N: lateN, U: dur, Q: 999}}
		body, err := mqttEncodeQoS1Checkpoint(late)
		if err != nil {
			t.Error(err)
			return send()
		}
		if _, err := rig.sess.jsa.storeQoS1CheckpointCAS(mqttQoS1CheckpointSubject(getHash(rig.id), gen), prev.Seq, body); err != nil {
			t.Errorf("landing the predecessor's snapshot: %v", err)
		}
		return send()
	}
	rig.sess.jsa.testTransitionCommit.Store(&commit)
	t.Cleanup(func() { rig.sess.jsa.testTransitionCommit.Store(nil) })

	rig.connect(true)
	rig.sess.jsa.testTransitionCommit.Store(nil)
	if planted.Load() == 0 {
		t.Fatal("fixture: no acceptance carried a checkpoint member")
	}
	ck, err := rig.sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
	if err != nil {
		t.Fatalf("reading the accepted checkpoint: %v", err)
	}
	ent, _ := testMQTTGetClient(t, rig.s, rig.id).outboundEntitlement()
	if ck.Body.T != ent.Tenure {
		t.Fatalf("the checkpoint is under tenure %q, not the acceptance's %q", ck.Body.T, ent.Tenure)
	}
	found := false
	for _, e := range ck.Body.E {
		found = found || (e.P == lateP && e.N == lateN)
	}
	if !found {
		t.Fatalf("the accepted checkpoint lost the predecessor's late entry: %+v", ck.Body.E)
	}
}

// TestQoS1FastAdmissionReopensOnlyForTheRevisionALandedSnapshotCovers (I-c): a snapshot covers the
// frames consumed when it was TAKEN. An idle snapshot S (a settlement's) is taken and its write held;
// a callback then sends B and ends, so B's frame is ended and not in S. S landing must not reopen
// admission: it stays closed until B's own snapshot lands.
func TestQoS1FastAdmissionReopensOnlyForTheRevisionALandedSnapshotCovers(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id = "fw-revision"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "fw/a", qos: 1}, {filter: "fw/b", qos: 1}, {filter: "fw/c", qos: 1}}, []byte{1, 1, 1})
	testMQTTFlush(t, c, nil, r)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	sess := testMQTTGetClient(t, s, id).mqtt.sess
	// Every source's verdict lands first, so nothing below is withheld for want of one; x on fw/a
	// is left unanswered for the settlement that makes S.
	for i, topic := range []string{"fw/b", "fw/c"} {
		testMQTTPublish(t, pc, pr, 1, false, false, topic, uint16(i+1), []byte("warm"))
		pi := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1, []byte("warm"))
		testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	}
	testMQTTPublish(t, pc, pr, 1, false, false, "fw/a", 3, []byte("x"))
	xpi := testMQTTCheckPubMsgNoAck(t, c, r, "fw/a", mqttPubQos1, []byte("x"))
	atRest := func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		w := sess.fastCk
		if len(sess.pendingPublish) != 1 || len(sess.fastSettling) != 0 || w == nil || w.dirty || w.covered < w.ended {
			return errors.New("not at rest")
		}
		return nil
	}
	checkFor(t, 10*time.Second, 10*time.Millisecond, atRest)

	ckSubj := mqttQoS1CheckpointSubject(getHash(id), sess.gen)
	var writes atomic.Int32
	sHeld, sGo, bHeld, bGo := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if subject != ckSubj {
			return nil
		}
		switch writes.Add(1) {
		case 1:
			close(sHeld)
			<-sGo
		case 2:
			close(bHeld)
			<-bGo
		}
		return nil
	})
	t.Cleanup(func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		for _, ch := range []chan struct{}{sGo, bGo} {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
	})

	// S: the settlement's idle snapshot, taken and held.
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, xpi)
	reofferAwait(t, sHeld, "the settlement's snapshot S taken and its write held")
	// B goes out while S is in flight, and its callback ends.
	testMQTTPublish(t, pc, pr, 1, false, false, "fw/b", 10, []byte("b"))
	testMQTTCheckPubMsgNoAck(t, c, r, "fw/b", mqttPubQos1, []byte("b"))
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.fastCk.ended <= sess.fastCk.covered {
			return errors.New("B's callback has not ended")
		}
		return nil
	})
	close(sGo)
	reofferAwait(t, bHeld, "S landed and B's write held")

	sess.mu.Lock()
	covered, ended := sess.fastCk.covered, sess.fastCk.ended
	sess.mu.Unlock()
	if covered >= ended {
		t.Fatalf("S's landing covered %d of %d ended frames: it credited B's frame, which it never saw", covered, ended)
	}
	testMQTTPublish(t, pc, pr, 1, false, false, "fw/c", 12, []byte("c"))
	testMQTTExpectNothingFor(t, r, time.Second)

	close(bGo)
	testMQTTCheckPubMsgNoAck(t, c, r, "fw/c", mqttPubQos1, []byte("c"))
}

// testFastReservation is the writer's byte reservation now, and the frame bytes it starts from.
func testFastReservation(sess *mqttSession) (total, frame int) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	w := sess.fastCkWriterLocked()
	return sess.fastCkReservationLocked(w), mqttQoS1CheckpointFrameBytes(len(w.tenure))
}

// TestQoS1FastReservationKeepsSettledBytesUntilASnapshotDropsThem (I-c, M18): an allocation's bytes
// stay reserved after its PUBACK removed it, for as long as the last landed snapshot still names it.
func TestQoS1FastReservationKeepsSettledBytesUntilASnapshotDropsThem(t *testing.T) {
	rig := newTestFastRig(t, "fw-resv-settled", time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 })
	var refusing atomic.Bool
	refusing.Store(true)
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, getHash(rig.id)) && refusing.Load() {
			return errors.New("test: the checkpoint write is refused")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if !rig.settled() {
			return errors.New("not settled")
		}
		return nil
	})
	total, frame := testFastReservation(rig.sess)
	if want := frame + mqttQoS1CheckpointEntryWorstCase(len(dur)); total != want {
		t.Fatalf("the reservation is %d bytes, want %d: a settled allocation's bytes were freed while the landed snapshot still names it", total, want)
	}
	refusing.Store(false)
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
	if total, frame := testFastReservation(rig.sess); total != frame {
		t.Fatalf("the reservation is %d bytes after a snapshot dropped the entry, want %d", total, frame)
	}
}

// TestQoS1FastAdmissionRefusesAnAllocationPastTheByteBound (I-c): with the reservation near the
// checkpoint's bound (restored entries the session holds), a fresh allocation whose worst case does
// not fit is refused, so no snapshot can exceed the bound.
func TestQoS1FastAdmissionRefusesAnAllocationPastTheByteBound(t *testing.T) {
	rig := newTestFastRig(t, "fw-resv-cap", time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	worst := mqttQoS1CheckpointEntryWorstCase(len(dur))
	rig.sess.mu.Lock()
	defer rig.sess.mu.Unlock()
	w := rig.sess.fastCkWriterLocked()
	if !rig.sess.fastCkAdmitsLocked(worst) {
		t.Fatal("fixture: admission is closed at rest")
	}
	if rig.sess.pendingPublish == nil {
		rig.sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	var added []uint16
	defer func() {
		for _, pi := range added {
			delete(rig.sess.pendingPublish, pi)
		}
	}()
	for pi := uint16(1000); rig.sess.fastCkReservationLocked(w)+worst <= mqttQoS1CheckpointMaxBytes; pi++ {
		rig.sess.pendingPublish[pi] = mqttNewRestoredFastAllocation(dur, uint64(pi), mqttNewInflightNonce(), rig.sess.gen)
		added = append(added, pi)
	}
	if rig.sess.fastCkAdmitsLocked(worst) {
		t.Fatalf("an allocation was admitted with %d restored entries reserving %d bytes against a %d-byte bound",
			len(added), rig.sess.fastCkReservationLocked(w), mqttQoS1CheckpointMaxBytes)
	}
	if !rig.sess.fastCkAdmitsLocked(0) {
		t.Fatal("an allocation already resident (no new bytes) was refused under the bound")
	}
}

// testFastRetiringGeneration leaves rig's generation discarded by a clean start, certified and
// held outstanding (its automatic retirement held), with a fast delivery X in its checkpoint, and
// returns the generation. before, when set, runs after X is delivered and before the clean start.
func testFastRetiringGeneration(t *testing.T, rig *testFastRig, before func(pi uint16)) string {
	t.Helper()
	asm := rig.sess.asm
	asm.testHoldGenerationRetirement.Store(true)
	t.Cleanup(func() { asm.testHoldGenerationRetirement.Store(false) })
	rig.sess.mu.Lock()
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 })
	if before != nil {
		before(pi)
	}
	rig.c.Close()
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	checkFor(t, 30*time.Second, 50*time.Millisecond, func() error {
		asm.sweepOutboundRecovery(rig.s, nil)
		if cert, err := asm.jsa.loadGenCompletionCert(rig.id, asm.sessStreamEpoch, gen); err != nil || cert == nil {
			return fmt.Errorf("generation %q is not certified (%v)", gen, err)
		}
		return nil
	})
	return gen
}

// testFastCheckpointStands reports whether a record stands on gen's checkpoint subject.
func testFastCheckpointStands(t *testing.T, jsa *mqttJSA, id, gen string) bool {
	t.Helper()
	sm, err := jsa.loadLastMsgFor(mqttSessStreamName, mqttQoS1CheckpointSubject(getHash(id), gen))
	if err != nil && isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("reading the checkpoint subject: %v", err)
	}
	return err == nil && sm != nil
}

// testFastRetireFully drives gen's retirement until its entry is gone.
func testFastRetireFully(t *testing.T, rig *testFastRig, gen string) {
	t.Helper()
	asm := rig.sess.asm
	checkFor(t, 30*time.Second, 50*time.Millisecond, func() error {
		_ = asm.jsa.retireGeneration(rig.id, asm.sessStreamEpoch, gen, nil)
		if st, _ := asm.genStanding(rig.id, gen); st != mqttGenRetired {
			return fmt.Errorf("generation %q reads %v", gen, st)
		}
		return nil
	})
}

// TestQoS1FastRetirementCloseUnreadKeepsTheRetirementFenced (I-c): a retirement closes the discarded
// generation's checkpoint before it samples its purge bound; a close whose read returns no answer
// fails the step, so the generation is neither bounded nor purged, and the next pass completes it.
func TestQoS1FastRetirementCloseUnreadKeepsTheRetirementFenced(t *testing.T) {
	rig := newTestFastRig(t, "fw-close-unread", time.Minute)
	gen := testFastRetiringGeneration(t, rig, nil)
	asm := rig.sess.asm
	ckSubj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	var failing atomic.Bool
	failing.Store(true)
	restoreRead := setMQTTTestLoadLastMsgHook(func(_, subject string) error {
		if subject == ckSubj && failing.Load() {
			return errors.New("test: the checkpoint read returns no answer")
		}
		return nil
	})
	t.Cleanup(restoreRead)
	for i := 0; i < 3; i++ {
		if err := asm.jsa.retireGeneration(rig.id, asm.sessStreamEpoch, gen, nil); err == nil {
			t.Fatal("a retirement whose checkpoint close was unread completed")
		}
	}
	failing.Store(false)
	if st, _ := asm.genStanding(rig.id, gen); st != mqttGenOutstanding {
		t.Fatalf("the generation reads %v, want still outstanding", st)
	}
	if !testFastCheckpointStands(t, &asm.jsa, rig.id, gen) {
		t.Fatal("the checkpoint was purged although its close was never read")
	}
	testFastRetireFully(t, rig, gen)
	if testFastCheckpointStands(t, &asm.jsa, rig.id, gen) {
		t.Fatal("a record stands on the retired generation's checkpoint subject")
	}
}

// TestQoS1FastWriterPausedAcrossTheRetirementLandsNothing (I-c, M10): a writer of the discarded
// tenure whose write is paused while the retirement closes the checkpoint, samples its bound and
// purges, fails its expected sequence when it resumes; nothing stands on the subject after the purge.
func TestQoS1FastWriterPausedAcrossTheRetirementLandsNothing(t *testing.T) {
	rig := newTestFastRig(t, "fw-close-writer", time.Minute)
	ckSubj := ""
	held, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	var heldOnce sync.Once
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if subject != ckSubj || !armed.Load() {
			return nil
		}
		heldOnce.Do(func() {
			close(held)
			<-release
		})
		return nil
	})
	t.Cleanup(func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	gen := testFastRetiringGeneration(t, rig, func(pi uint16) {
		rig.sess.mu.Lock()
		ckSubj = mqttQoS1CheckpointSubject(getHash(rig.id), rig.sess.gen)
		rig.sess.mu.Unlock()
		armed.Store(true)
		// The settlement's idle write: held inside its expected-sequence write.
		testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
		reofferAwait(t, held, "the old tenure's write held")
		armed.Store(false)
	})
	testFastRetireFully(t, rig, gen)
	if testFastCheckpointStands(t, &rig.sess.asm.jsa, rig.id, gen) {
		t.Fatal("a record stands on the checkpoint subject right after the purge")
	}
	close(release)
	time.Sleep(500 * time.Millisecond)
	if testFastCheckpointStands(t, &rig.sess.asm.jsa, rig.id, gen) {
		t.Fatal("the paused writer's late write landed on the retired generation's checkpoint")
	}
}

// TestQoS1FastCloserPausedAcrossAnotherExecutorsPurgeLandsNothing (I-c): a closer paused between its
// read and its expected-sequence write, while another executor closes, samples the bound and purges,
// fails its expected sequence when it resumes, re-reads the subject absent and is done: nothing is
// recreated.
func TestQoS1FastCloserPausedAcrossAnotherExecutorsPurgeLandsNothing(t *testing.T) {
	rig := newTestFastRig(t, "fw-close-closer", time.Minute)
	gen := testFastRetiringGeneration(t, rig, nil)
	jsa := &rig.sess.asm.jsa
	ckSubj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	held, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if subject == ckSubj && armed.CompareAndSwap(true, false) {
			close(held)
			<-release
		}
		return nil
	})
	t.Cleanup(func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	done := make(chan error, 1)
	go func() { done <- jsa.closeQoS1Checkpoint(getHash(rig.id), gen) }()
	reofferAwait(t, held, "the paused closer between its read and its write")
	testFastRetireFully(t, rig, gen)
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the paused closer did not end cleanly: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the paused closer never returned")
	}
	if testFastCheckpointStands(t, jsa, rig.id, gen) {
		t.Fatal("the paused closer recreated the retired generation's checkpoint")
	}
}

// testFastRestoredRig delivers the payloads to rig's subscriber unanswered, waits for the checkpoint
// to name them, restarts the broker on its store, and reconnects; installed BEFORE the reconnect,
// offered records each offer's reply by source sequence. It returns the identifiers by payload.
func testFastRestoredRig(t *testing.T, rig *testFastRig, payloads []string, before func()) map[string]uint16 {
	t.Helper()
	pis := map[string]uint16{}
	for i, p := range payloads {
		testMQTTPublish(t, rig.pc, rig.pr, 1, false, false, "fw/t", uint16(i+1), []byte(p))
		pis[p] = testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte(p))
	}
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == len(payloads) })
	rig.c.Close()
	rig.pc.Close()
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	if before != nil {
		before()
	}
	rig.connect(true)
	return pis
}

// testFastOfferLog records, for one session, the latest reply of each source sequence offered.
type testFastOfferLog struct {
	mu    sync.Mutex
	reply map[uint64]string
}

func (l *testFastOfferLog) recordOffersOf(t *testing.T, id string) {
	l.reply = map[uint64]string{}
	h := func(sub *subscription, reply string) {
		if sub == nil || sub.client == nil || sub.client.mqtt == nil || sub.client.mqtt.sess == nil || sub.client.mqtt.sess.id != id {
			return
		}
		sseq, _, _, _, _ := ackReplyInfo(reply)
		l.mu.Lock()
		l.reply[sseq] = reply
		l.mu.Unlock()
	}
	mqttTestDeliveryOfferedHookV.Store(&h)
	t.Cleanup(func() { mqttTestDeliveryOfferedHookV.Store(nil) })
}

func (l *testFastOfferLog) await(t *testing.T, sseq uint64) string {
	t.Helper()
	var reply string
	checkFor(t, 30*time.Second, 10*time.Millisecond, func() error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if reply = l.reply[sseq]; reply == _EMPTY_ {
			return fmt.Errorf("no offer of sequence %d yet", sseq)
		}
		return nil
	})
	return reply
}

// TestQoS1FastFloorProofIsTheFloorAlone (I-a, M5a/M5b): a restored allocation nothing sent on this
// binding is released by its consumer's ack floor reaching its sequence, never by its message's
// presence or absence. With X acknowledged elsewhere (its message gone) but the floor pinned by an
// earlier unacknowledged W, X stays reserved; once W is acknowledged and the floor passes both, both
// identifiers are released.
func TestQoS1FastFloorProofIsTheFloorAlone(t *testing.T) {
	rig := newTestFastRig(t, "fw-floor", 2*time.Second)
	var log testFastOfferLog
	pis := testFastRestoredRig(t, rig, []string{"w", "x"}, func() {
		log.recordOffersOf(t, rig.id)
		// Every re-offer is declined before tracking: nothing is sent on this binding.
		t.Cleanup(setMQTTTestInflightPreSendHook(func(string, string) bool { return false }))
	})
	restored := func(p string) bool {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		return mqttRestoredUntransmitted(rig.sess.pendingPublish[pis[p]])
	}
	if !restored("w") || !restored("x") {
		t.Fatal("fixture: w and x are not both restored")
	}
	seqOf := func(p string) uint64 {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		return rig.sess.pendingPublish[pis[p]].sseq
	}
	seqW, seqX := seqOf("w"), seqOf("x")
	replyX := log.await(t, seqX)
	rig.sess.jsa.sendAck(replyX) // X confirmed elsewhere: its message leaves the interest-retained stream
	time.Sleep(7 * time.Second)  // past the restored-allocation observer's first two passes
	if !restored("x") {
		t.Fatal("x was released with the floor pinned below it by w: a message's absence proved its release")
	}
	replyW := log.await(t, seqW)
	rig.sess.jsa.sendAck(replyW)
	checkFor(t, 30*time.Second, 100*time.Millisecond, func() error {
		if rig.held(pis["w"]) || rig.held(pis["x"]) {
			return errors.New("the floor passed both and an identifier is still held")
		}
		return nil
	})
}

// TestQoS1FastFloorProofNeverFreesAFrameSentOnThisBinding (I-a, M5c/M5d): a restored allocation whose
// resend is in its send section when the floor passes it (the source confirmed elsewhere) is not
// released while the section is open, and once its frame was consumed on this binding the floor
// never frees its identifier: only the PUBACK to that frame does.
func TestQoS1FastFloorProofNeverFreesAFrameSentOnThisBinding(t *testing.T) {
	rig := newTestFastRig(t, "fw-floor-sent", 2*time.Second)
	var log testFastOfferLog
	opened, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	pis := testFastRestoredRig(t, rig, []string{"x"}, func() {
		log.recordOffersOf(t, rig.id)
		mqttTestFastSectionOpenHook.Set(func(sess *mqttSession, _ uint16) {
			if sess.id != rig.id {
				return
			}
			once.Do(func() {
				close(opened)
				<-release
			})
		})
		t.Cleanup(func() {
			mqttTestFastSectionOpenHook.Set(nil)
			select {
			case <-release:
			default:
				close(release)
			}
		})
	})
	pi := pis["x"]
	rig.sess.mu.Lock()
	seqX := rig.sess.pendingPublish[pi].sseq
	rig.sess.mu.Unlock()
	reofferAwait(t, opened, "x's resend section open before its consume")
	rig.sess.jsa.sendAck(log.await(t, seqX))
	time.Sleep(7 * time.Second)
	rig.sess.mu.Lock()
	ack := rig.sess.pendingPublish[pi]
	standing := ack != nil && ack.kind == mqttPendingFast && ack.fast.prev
	rig.sess.mu.Unlock()
	if !standing {
		t.Fatalf("the restored allocation at %d was released by the floor while its resend's section was open: %+v", pi, ack)
	}
	close(release)
	if got := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1|mqttPubFlagDup, []byte("x")); got != pi {
		t.Fatalf("the resend came under %d, want %d", got, pi)
	}
	time.Sleep(9 * time.Second)
	if !rig.held(pi) {
		t.Fatalf("identifier %d was released by the floor after its frame was consumed on this binding", pi)
	}
	// Y, with the allocator's next candidate forced onto X's identifier, does not take it.
	rig.sess.mu.Lock()
	rig.sess.last_pi = pi - 1
	rig.sess.mu.Unlock()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id + "-pub2", cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fw/t", 9, []byte("y"))
	ypi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("y"))
	if ypi == pi {
		t.Fatalf("y took identifier %d while x's sent frame still held it", pi)
	}
	// X's delayed PUBACK settles X alone.
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 30*time.Second, 50*time.Millisecond, func() error {
		if rig.held(pi) {
			return errors.New("the PUBACK to the sent frame did not release it")
		}
		return nil
	})
	rig.sess.mu.Lock()
	yack := rig.sess.pendingPublish[ypi]
	rig.sess.mu.Unlock()
	if yack == nil || yack.kind != mqttPendingFast {
		t.Fatalf("x's PUBACK disturbed y's allocation at %d: %+v", ypi, yack)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, ypi)
}

// TestQoS1FastProofAfterTheResendWroteNeverOmitsIt: restored X's resend wrote its frame here and its
// section has not ended yet when the floor proves X's source settled (confirmed elsewhere). The client
// now holds X at its identifier, so the checkpoint that lands for the proof must still name X there:
// a successor reading those bytes otherwise reuses the identifier the client holds.
func TestQoS1FastProofAfterTheResendWroteNeverOmitsIt(t *testing.T) {
	// Both orders: the proof's snapshot sampled after the frame was written, or before it is
	// consumed (the section can still put it on the wire).
	for _, written := range []bool{true, false} {
		t.Run(fmt.Sprintf("frameWritten=%v", written), func(t *testing.T) {
			testFastProofDuringAResend(t, written)
		})
	}
}

func testFastProofDuringAResend(t *testing.T, written bool) {
	rig := newTestFastRig(t, fmt.Sprintf("fw-proof-during-resend-%v", written), 2*time.Second)
	var log testFastOfferLog
	held, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	pis := testFastRestoredRig(t, rig, []string{"x"}, func() {
		log.recordOffersOf(t, rig.id)
		hook := func(sess *mqttSession, _ uint16) {
			if sess.id != rig.id {
				return
			}
			once.Do(func() {
				close(held)
				<-release
			})
		}
		knob := mqttTestFastSectionOpenHook
		if written {
			knob = mqttTestFastSectionWrittenHook
		}
		knob.Set(hook)
		t.Cleanup(func() {
			knob.Set(nil)
			releaseOnce.Do(func() { close(release) })
		})
	})
	pi := pis["x"]
	rig.sess.mu.Lock()
	x := rig.sess.pendingPublish[pi]
	seqX, nonce, dur := x.sseq, x.regNonce, x.jsDur
	rig.sess.mu.Unlock()
	reofferAwait(t, held, "x's resend section open")
	rig.sess.jsa.sendAck(log.await(t, seqX)) // confirmed elsewhere: the floor passes X
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		rec := rig.sess.recLocked(dur, seqX)
		w := rig.sess.fastCkWriterLocked()
		if rec == nil || rec.state != mqttRecProven {
			return errors.New("the floor has not proven X yet")
		}
		if w.dirty || w.retrying {
			return errors.New("the proof's checkpoint has not landed yet")
		}
		return nil
	})
	rig.sess.mu.Lock()
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	ck, err := rig.sess.jsa.loadQoS1Checkpoint(rig.sess.idHash, gen)
	if err != nil {
		t.Fatalf("reading the landed checkpoint: %v", err)
	}
	named := false
	for _, e := range ck.Body.E {
		named = named || (e.D == mqttQoS1CkOpen && e.P == pi && e.N == nonce)
	}
	if !named {
		t.Fatalf("the checkpoint landed for X's proof omits X at %d while its resend section can put it on the wire: %+v", pi, ck.Body.E)
	}
	releaseOnce.Do(func() { close(release) })
	if got := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1|mqttPubFlagDup, []byte("x")); got != pi {
		t.Fatalf("the resend came under %d, want %d", got, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
}

// TestQoS1FastUnreadWithNothingOwedStillRetries (I-c, round 1 F7): an unanswered read leaves
// admission closed even when every ended callback is covered and nothing is dirty; the retrier keeps
// writing until a snapshot lands, so admission reopens with no further send or settlement.
func TestQoS1FastUnreadWithNothingOwedStillRetries(t *testing.T) {
	rig := newTestFastRig(t, "fw-unread-idle", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		w := rig.sess.fastCk
		if !rig.sessSettledLocked() || w == nil || w.dirty || w.covered < w.ended || w.retrying {
			return errors.New("not at rest")
		}
		return nil
	})
	// The state a redundant write's failed read leaves: unread, nothing dirty, everything covered.
	rig.sess.mu.Lock()
	w := rig.sess.fastCkWriterLocked()
	w.unread = true
	rig.sess.kickFastCkRetrierLocked(w)
	rig.sess.mu.Unlock()
	rig.publish(1)
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m1"))
}

// sessSettledLocked is settled with the session lock held.
func (rig *testFastRig) sessSettledLocked() bool {
	return len(rig.sess.pendingPublish) == 0 && len(rig.sess.fastSettling) == 0
}

// TestQoS1FastReservationKeepsAnInFlightSnapshotsBytes (I-c, round 1 F8): a snapshot taken and not yet
// landed may still land, so the bytes of every entry it names stay reserved after the allocation
// itself settled, until a landing replaces them.
func TestQoS1FastReservationKeepsAnInFlightSnapshotsBytes(t *testing.T) {
	rig := newTestFastRig(t, "fw-resv-inflight", time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	ckSubj := mqttQoS1CheckpointSubject(getHash(rig.id), rig.sess.gen)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var armed atomic.Bool
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if subject != ckSubj || !armed.Load() {
			return nil
		}
		once.Do(func() {
			close(held)
			<-release
		})
		return nil
	})
	t.Cleanup(func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	armed.Store(true)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	reofferAwait(t, held, "the callback's snapshot naming the delivery held in flight")
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		if rig.sess.pendingPublish[pi] != nil {
			return errors.New("the PUBACK has not removed the allocation")
		}
		return nil
	})
	total, frame := testFastReservation(rig.sess)
	if want := frame + mqttQoS1CheckpointEntryWorstCase(len(dur)); total < want {
		t.Fatalf("the reservation is %d bytes, want at least %d: an in-flight snapshot's entry was released", total, want)
	}
}

// TestQoS1FastResumeReservesTheAcceptedCheckpointsBytes (I-c, round 1 F8): the checkpoint a resume
// accepted was written under its tenure with every entry it carried, holds included; until this
// tenure's first snapshot lands, those bytes stay reserved, although the restore drops the holds.
func TestQoS1FastResumeReservesTheAcceptedCheckpointsBytes(t *testing.T) {
	rig := newTestFastRig(t, "fw-resv-accepted", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	rig.sess.mu.Lock()
	rig.sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // a Fast Hold
	rig.sess.mu.Unlock()
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].D == mqttQoS1CkHold
	})
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, getHash(rig.id)) {
			return errors.New("test: no snapshot of the new tenure lands")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	rig.c.Close()
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	rig.connect(true)
	total, frame := testFastReservation(rig.sess)
	if want := frame + mqttQoS1CheckpointEntryWorstCase(0); total < want {
		t.Fatalf("the reservation is %d bytes, want at least %d: the accepted checkpoint's hold was released before a snapshot of this tenure landed", total, want)
	}
}

// TestQoS1FastRestoreLeavesAStoredPubRelsIdentifier (I-b, round 1 F2): a stale checkpoint entry whose
// identifier a stored PUBREL now holds is not installed: the durable exchange keeps the identifier,
// and its PUBREL is resent under it.
func TestQoS1FastRestoreLeavesAStoredPubRelsIdentifier(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id = "fw-pubrel-owner"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "fw/q1", qos: 1}, {filter: "fw/q2", qos: 2}}, []byte{1, 2})
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTGetClient(t, s, id).mqtt.sess
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fw/q1", 1, []byte("x"))
	p := testMQTTCheckPubMsgNoAck(t, c, r, "fw/q1", mqttPubQos1, []byte("x"))
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 && ck.E[0].P == p })
	// The checkpoint goes stale: X settles, and no later snapshot lands.
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, getHash(id)) {
			return errors.New("test: the stale checkpoint stays")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, p)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.pendingPublish[p] != nil || len(sess.fastSettling) != 0 || sess.sendReservedLocked(p) {
			return errors.New("x has not settled")
		}
		return nil
	})
	// Y, a QoS 2 delivery, takes X's identifier and stops at its PUBREL.
	sess.mu.Lock()
	sess.last_pi = p - 1
	sess.mu.Unlock()
	testMQTTPublish(t, pc, pr, 2, false, false, "fw/q2", 2, []byte("y"))
	if got := testMQTTCheckPubMsgNoAck(t, c, r, "fw/q2", mqttPubQoS2, []byte("y")); got != p {
		t.Fatalf("fixture: y took %d, not x's %d", got, p)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, p)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, p)
	c.Close()
	s = testRestartPreservingStore(t, s, o)
	c, r = testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	rs := testMQTTGetClient(t, s, id).mqtt.sess
	rs.mu.Lock()
	ack := rs.pendingPublish[p]
	rs.mu.Unlock()
	if ack != nil && ack.kind == mqttPendingFast {
		t.Fatalf("the stale checkpoint's x was installed at %d over y's stored PUBREL: %+v", p, ack)
	}
}

// TestQoS1FastPurgedRestoredHoldIgnoresAPubAckItNeverEarned (I-a, round 1 F5): a restored delivery a
// predecessor may have sent, purged by a consumer teardown before this binding resent it, becomes a
// Fast Hold; a PUBACK on this binding for its identifier answers no frame this binding consumed, so it
// releases neither the identifier nor the consumer.
func TestQoS1FastPurgedRestoredHoldIgnoresAPubAckItNeverEarned(t *testing.T) {
	rig := newTestFastRig(t, "fw-purged-hold", time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 1 })
	rig.c.Close()
	rig.pc.Close()
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	rig.connect(true)
	rig.sess.mu.Lock()
	restored := mqttRestoredUntransmitted(rig.sess.pendingPublish[pi])
	rig.sess.mu.Unlock()
	if !restored {
		t.Fatal("fixture: the delivery is not restored unsent on this binding")
	}
	si, err := rig.sess.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		t.Fatalf("lookupStream: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = time.Hour
	if _, err := rig.sess.jsa.updateStream(&cfg); err != nil {
		t.Fatalf("imposing the limit: %v", err)
	}
	testMQTTUnsub(t, 1, rig.c, rig.r, []*mqttFilter{{filter: "fw/t"}})
	testMQTTFlush(t, rig.c, nil, rig.r)
	rig.sess.mu.Lock()
	ack := rig.sess.pendingPublish[pi]
	hold := ack != nil && ack.fastHold
	rig.sess.mu.Unlock()
	if !hold {
		t.Fatalf("fixture: the purge left no Fast Hold at %d: %+v", pi, ack)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	time.Sleep(time.Second)
	rig.sess.mu.Lock()
	ack = rig.sess.pendingPublish[pi]
	rig.sess.mu.Unlock()
	if ack == nil || !ack.fastHold {
		t.Fatalf("a PUBACK for a frame this binding never consumed released the hold at %d", pi)
	}
	if ci, err := rig.sess.jsa.lookupConsumer(mqttStreamName, dur); err != nil || ci == nil {
		t.Fatalf("the consumer was retired under the hold: %v", err)
	}
}

// TestQoS1FastRestoreDifferenceLandsAReplacementSnapshot (I-c, round 2 R2-6): an accepted checkpoint
// entry the resume does not carry (a Fast Hold, which restore never installs) makes the writer
// dirty, so a replacement snapshot lands with no send and no PUBACK to trigger it, and the accepted
// bytes stop being reserved.
func TestQoS1FastRestoreDifferenceLandsAReplacementSnapshot(t *testing.T) {
	rig := newTestFastRig(t, "fw-restore-diff", time.Minute)
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	rig.sess.mu.Lock()
	rig.sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // a Fast Hold
	rig.sess.mu.Unlock()
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].D == mqttQoS1CkHold
	})
	rig.c.Close()
	rig.s = testRestartPreservingStore(t, rig.s, rig.o)
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	rig.connect(true)
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
	if total, frame := testFastReservation(rig.sess); total != frame {
		t.Fatalf("the reservation is %d bytes after the replacement landed, want the frame's %d", total, frame)
	}
}

// TestQoS1FastRefusedLicenceWithdrawsOnlyItsOwnAllocation (round 2 R2-7): a send refused its licence
// withdraws, back to a withheld offer, only the fresh allocation its own offer made: an entry at the
// same identifier and stream sequence that belongs to another durable, or another allocation, is
// left standing.
func TestQoS1FastRefusedLicenceWithdrawsOnlyItsOwnAllocation(t *testing.T) {
	rig := newTestFastRig(t, "fw-refused-own", time.Minute)
	cl := testMQTTGetClient(t, rig.s, rig.id)
	var sub *subscription
	cl.mu.Lock()
	for _, s := range cl.subs {
		if s.mqtt != nil && s.mqtt.jsDur != _EMPTY_ {
			sub = s
		}
	}
	cl.mu.Unlock()
	if sub == nil {
		t.Fatal("fixture: no QoS 1 subscription")
	}
	const pi, sseq = 9, 77
	sess := rig.sess
	sess.mu.Lock()
	otherDur := sub.mqtt.jsDur + "x"
	other := mqttNewFastAllocation(otherDur, sseq, "ack.other", testQoS1CkNonce('o'), sess.gen, mqttOfferOrigin{})
	if !sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectEmpty(), other) {
		sess.mu.Unlock()
		t.Fatal("fixture: the other durable's allocation was not installed")
	}
	sess.mapSourceLocked(otherDur, sseq, pi)
	sess.mu.Unlock()
	life := &mqttDeliveryLifecycle{sess: sess, c: cl}
	if sess.sendFastPublish(cl, cl, sub, pi, 1, sseq, "ack.mine", false, 0, []byte("fw/t"), []byte("x"), nil, life, testQoS1CkNonce('m')) {
		t.Fatal("fixture: a frame was consumed for an identifier another allocation holds")
	}
	sess.mu.Lock()
	got := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if got != other {
		t.Fatalf("the refused send withdrew another durable's allocation at %d: %+v", pi, got)
	}
}

// TestQoS1FastWorkersAreTheirGenerations (round 2 R2-8): the settlement driver and the restore
// observer each serve one generation. A retiring generation's worker still running does not stop a
// successor generation's kick from starting its own, and its exit does not clear the successor's.
func TestQoS1FastWorkersAreTheirGenerations(t *testing.T) {
	rig := newTestFastRig(t, "fw-worker-gen", time.Minute)
	sess := rig.sess
	const retiring = "retiring-generation"
	sess.mu.Lock()
	cur := sess.gen
	sess.fastSettleRetrying = retiring
	sess.fastRestoreObserving = retiring
	sess.mu.Unlock()

	sess.kickFastSettlementRetry()
	sess.mu.Lock()
	sess.startFastRestoreReleaseLocked(cur)
	settle, observe := sess.fastSettleRetrying, sess.fastRestoreObserving
	sess.mu.Unlock()
	if settle != cur || observe != cur {
		t.Fatalf("a retiring generation's worker kept the successor's from starting: driver %q, observer %q, want %q", settle, observe, cur)
	}

	// The successors have nothing to do and end; then, with the successor's flags pinned, the
	// retiring workers' exits (their generation is not served) must leave them.
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.fastSettleRetrying != _EMPTY_ || sess.fastRestoreObserving != _EMPTY_ {
			return errors.New("the successor workers still run")
		}
		return nil
	})
	sess.mu.Lock()
	sess.fastSettleRetrying, sess.fastRestoreObserving = cur, cur
	sess.mu.Unlock()
	sess.runFastSettlementRetry(retiring)
	sess.runFastRestoreRelease(retiring)
	sess.mu.Lock()
	settle, observe = sess.fastSettleRetrying, sess.fastRestoreObserving
	sess.mu.Unlock()
	if settle != cur || observe != cur {
		t.Fatalf("a retiring generation's worker exit cleared the successor's: driver %q, observer %q", settle, observe)
	}
}

// TestQoS1FastUnknownWriteOutcomeIsResolvedByTheWritersOwnLanding (I-c, round 2 R2-5): a checkpoint
// write whose response is lost has an unknown outcome even when the stored body is byte-equal to
// it: an older write of the same base could still be the one that landed, or land later. The writer
// resolves it only by its own expected-sequence write landing at a new sequence, never by crediting
// the equal bytes it read back: while that replacement is outstanding the send stays uncovered and
// admission closed, the replacement lands strictly past the ambiguous write with the writer's
// snapshot, and a delayed older write of the contested base then loses.
func TestQoS1FastUnknownWriteOutcomeIsResolvedByTheWritersOwnLanding(t *testing.T) {
	rig := newTestFastRig(t, "fw-unknown-outcome", time.Minute)
	sess := rig.sess
	var calls atomic.Int32
	var contested, ambiguous atomic.Uint64 // the lost write's base, and where it landed
	var lostBody atomic.Pointer[[]byte]
	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if !strings.Contains(subject, getHash(rig.id)) {
			return nil
		}
		switch calls.Add(1) {
		case 1:
			// The write lands and its response is lost.
			sm, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, subject)
			if err != nil {
				return err
			}
			contested.Store(sm.Sequence)
			b := append([]byte(nil), body...)
			lostBody.Store(&b)
			resp, err := sess.jsa.storeMsg(subject, -1, body)
			if err != nil {
				return err
			}
			ambiguous.Store(resp.Sequence)
			return errors.New("test: the write's response was lost")
		case 2:
			// The writer's replacement, held before it is sent.
			close(held)
			<-release
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	select {
	case <-held:
	case <-time.After(20 * time.Second):
		t.Fatalf("the lost write was never replaced by the writer's own write (%d write(s))", calls.Load())
	}
	sess.mu.Lock()
	gen := sess.gen
	w := sess.fastCk
	covered, ended, admits := w.covered, w.ended, sess.fastCkAdmitsLocked(0)
	sess.mu.Unlock()
	if ended == 0 || covered >= ended || admits {
		t.Fatalf("the ambiguous write was credited before the writer's replacement landed: covered %d, ended %d, admits %v",
			covered, ended, admits)
	}
	releaseOnce.Do(func() { close(release) })
	var landedAt uint64
	checkFor(t, 20*time.Second, 10*time.Millisecond, func() error {
		ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
		if err != nil {
			return err
		}
		sess.mu.Lock()
		base, covered, ended, admits := w.base, w.covered, w.ended, sess.fastCkAdmitsLocked(0)
		sess.mu.Unlock()
		if ck.Seq <= ambiguous.Load() || base != ck.Seq || covered < ended || !admits {
			return fmt.Errorf("no landing past %d yet: stored %d, base %d, covered %d/%d, admits %v",
				ambiguous.Load(), ck.Seq, base, covered, ended, admits)
		}
		found := false
		for _, e := range ck.Body.E {
			found = found || (e.D == mqttQoS1CkOpen && e.P == pi)
		}
		if !found {
			return fmt.Errorf("the landed snapshot does not carry %d: %+v", pi, ck.Body.E)
		}
		landedAt = ck.Seq
		return nil
	})
	// A delayed older write of the contested base now loses.
	mqttTestQoS1CheckpointStoreHook.Set(nil)
	subj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	if _, err := sess.jsa.storeQoS1CheckpointCAS(subj, contested.Load(), *lostBody.Load()); err == nil {
		t.Fatal("a delayed write of the contested base landed over the writer's replacement")
	}
	if ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen); err != nil || ck.Seq != landedAt {
		t.Fatalf("the replacement at %d was displaced: %+v, %v", landedAt, ck, err)
	}
}

// TestQoS1FastUnlandedWriteOutcomeIsResolvedByTheWritersOwnLanding (round 2 R2-5, round 4 R4-10): the
// other ordering of an unknown write outcome: the write never landed, so the read-back shows the
// base unchanged, and an older write of a different snapshot against that same base can still
// land while the writer's replacement is outstanding. Coverage and admission stay closed until the
// writer's own replacement lands; when the older write wins the base, the replacement fails its
// expected sequence and the writer lands again past it, with its own snapshot.
func TestQoS1FastUnlandedWriteOutcomeIsResolvedByTheWritersOwnLanding(t *testing.T) {
	rig := newTestFastRig(t, "fw-unlanded-outcome", time.Minute)
	sess := rig.sess
	var calls atomic.Int32
	var bypass atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if bypass.Load() || !strings.Contains(subject, getHash(rig.id)) {
			return nil
		}
		switch calls.Add(1) {
		case 1:
			return errors.New("test: the write's outcome is unknown (it did not land)")
		case 2:
			close(held)
			<-release
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	select {
	case <-held:
	case <-time.After(20 * time.Second):
		t.Fatalf("the unknown write was never replaced by the writer's own write (%d write(s))", calls.Load())
	}
	sess.mu.Lock()
	gen, w := sess.gen, sess.fastCk
	base, covered, ended, admits := w.base, w.covered, w.ended, sess.fastCkAdmitsLocked(0)
	tenure := w.tenure
	sess.mu.Unlock()
	if ended == 0 || covered >= ended || admits {
		t.Fatalf("the unknown write was credited before the writer's replacement landed: covered %d, ended %d, admits %v",
			covered, ended, admits)
	}
	// An older write of a different snapshot against the contested base lands first.
	bypass.Store(true)
	subj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	older := mqttNewQoS1Checkpoint(tenure)
	body, err := mqttEncodeQoS1Checkpoint(older)
	if err != nil {
		t.Fatal(err)
	}
	olderSeq, err := sess.jsa.storeQoS1CheckpointCAS(subj, base, body)
	if err != nil {
		t.Fatalf("fixture: the older write of base %d did not land: %v", base, err)
	}
	sess.mu.Lock()
	admits = sess.fastCkAdmitsLocked(0)
	sess.mu.Unlock()
	if admits {
		t.Fatal("admission reopened on another writer's landing")
	}
	releaseOnce.Do(func() { close(release) })
	checkFor(t, 20*time.Second, 10*time.Millisecond, func() error {
		ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
		if err != nil {
			return err
		}
		sess.mu.Lock()
		base, covered, ended, admits := w.base, w.covered, w.ended, sess.fastCkAdmitsLocked(0)
		sess.mu.Unlock()
		found := false
		for _, e := range ck.Body.E {
			found = found || (e.D == mqttQoS1CkOpen && e.P == pi)
		}
		if ck.Seq <= olderSeq || base != ck.Seq || covered < ended || !admits || !found {
			return fmt.Errorf("no own landing past the older write %d yet: stored %d (carries %d: %v), base %d, covered %d/%d, admits %v",
				olderSeq, ck.Seq, pi, found, base, covered, ended, admits)
		}
		return nil
	})
}

// TestQoS1FastEqualBytesAtAnUnconsumedBaseAreNotALanding (round 2 R2-5, round 5 writer witness): the
// stored checkpoint already holds bytes equal to the writer's next snapshot when that write's outcome
// is lost without landing. Equal bytes at the unchanged base prove nothing: an older write of a
// different snapshot against that base can still land, so the writer replaces it by its own write
// and the stored checkpoint ends up carrying the delivery again at a newer sequence.
func TestQoS1FastEqualBytesAtAnUnconsumedBaseAreNotALanding(t *testing.T) {
	rig := newTestFastRig(t, "fw-equal-unconsumed", time.Minute)
	sess := rig.sess
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	sess.mu.Lock()
	gen, w := sess.gen, sess.fastCk
	sess.mu.Unlock()
	carries := func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.D == mqttQoS1CkOpen && e.P == pi {
				return true
			}
		}
		return false
	}
	var base uint64
	checkFor(t, 20*time.Second, 10*time.Millisecond, func() error {
		ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
		if err != nil {
			return err
		}
		sess.mu.Lock()
		b, dirty := w.base, w.dirty
		sess.mu.Unlock()
		if !carries(ck.Body) || b != ck.Seq || dirty {
			return fmt.Errorf("the first snapshot has not landed: stored %d, base %d, dirty %v", ck.Seq, b, dirty)
		}
		base = ck.Seq
		return nil
	})
	var calls atomic.Int32
	var bypass atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if bypass.Load() || !strings.Contains(subject, getHash(rig.id)) {
			return nil
		}
		switch calls.Add(1) {
		case 1:
			return errors.New("test: the write's outcome is unknown (it did not land)")
		case 2:
			close(held)
			<-release
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	sess.mu.Lock()
	sess.markFastCheckpointDirtyLocked() // the next snapshot equals the stored one
	tenure := w.tenure
	sess.mu.Unlock()
	select {
	case <-held:
	case <-time.After(20 * time.Second):
		t.Fatalf("the unknown write was never replaced by the writer's own write (%d write(s))", calls.Load())
	}
	if ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen); err != nil || ck.Seq != base || !carries(ck.Body) {
		t.Fatalf("fixture: the base moved or lost its bytes: %+v, %v", ck, err)
	}
	// An older write of a different snapshot against the same base lands first.
	bypass.Store(true)
	body, err := mqttEncodeQoS1Checkpoint(mqttNewQoS1Checkpoint(tenure))
	if err != nil {
		t.Fatal(err)
	}
	olderSeq, err := sess.jsa.storeQoS1CheckpointCAS(mqttQoS1CheckpointSubject(getHash(rig.id), gen), base, body)
	if err != nil {
		t.Fatalf("fixture: the older write of base %d did not land: %v", base, err)
	}
	releaseOnce.Do(func() { close(release) })
	checkFor(t, 20*time.Second, 10*time.Millisecond, func() error {
		ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
		if err != nil {
			return err
		}
		sess.mu.Lock()
		b := w.base
		sess.mu.Unlock()
		if ck.Seq <= olderSeq || !carries(ck.Body) || b != ck.Seq {
			return fmt.Errorf("no own landing carrying %d past the older write %d: stored %d (carries %v), base %d",
				pi, olderSeq, ck.Seq, carries(ck.Body), b)
		}
		return nil
	})
}

// TestQoS1FastOfferDuringATentativeAdoptionTakesTheDurableRoute (I-b, round 2 R2-1, round 1 F1): a
// re-SUBSCRIBE adopting a drain is tentative until its membership save lands, and the stored record
// still names the drain (sess.adoptedDrains). An offer on that durable meanwhile is never a fast
// allocation, whose loss in a crash before either write the old drain would answer as unclaimed: it
// takes the durable route, whose register the drain machinery owns. A fresh publication cannot reach
// that window (the subscription barrier holds it until the SUBSCRIBE completes), so the retained
// adoption is installed directly over the live subscription and the next offer is observed.
func TestQoS1FastOfferDuringATentativeAdoptionTakesTheDurableRoute(t *testing.T) {
	rig := newTestFastRig(t, "fw-tentative-adopt", time.Minute)
	sess := rig.sess
	sess.mu.Lock()
	var sid string
	var cc *ConsumerConfig
	for k, v := range sess.cons {
		sid, cc = k, v
	}
	if cc == nil {
		sess.mu.Unlock()
		t.Fatal("fixture: no consumer")
	}
	if sess.adoptedDrains == nil {
		sess.adoptedDrains = make(map[string]*mqttDrain)
	}
	sess.adoptedDrains[sid] = &mqttDrain{cc: cc}
	sess.mu.Unlock()
	t.Cleanup(func() {
		sess.mu.Lock()
		delete(sess.adoptedDrains, sid)
		sess.mu.Unlock()
	})
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	sess.mu.Lock()
	ack := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if ack == nil || ack.kind == mqttPendingFast {
		t.Fatalf("an offer on a durable a tentative adoption names was not on the durable route: %+v", ack)
	}
}

// TestQoS1FastCapacityMarkerOrdersNothing (consult 10, the narrowed order rule): an offer withheld
// at the session's own in-flight cap is a plain capacity marker. It orders no later offer of its
// durable, so a shared member whose capacity re-offer goes elsewhere never waits out AckWait behind
// it; only a withhold the fast path caused does.
func TestQoS1FastCapacityMarkerOrdersNothing(t *testing.T) {
	rig := newTestFastRig(t, "fw-capacity-order", time.Minute)
	sess := rig.sess
	sess.mu.Lock()
	sess.rmax = 1
	sess.mu.Unlock()
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	sess.mu.Lock()
	dur := sess.pendingPublish[pi].jsDur
	sess.mu.Unlock()
	rig.publish(1)
	var key mqttDeferredKey
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferred {
			if k.jsDur == dur {
				key = k
				return nil
			}
		}
		return errors.New("m1 was not withheld at the cap")
	})
	sess.mu.Lock()
	_, fast := sess.deferredFast[key]
	orders := sess.earlierWithheldLocked(dur, key.sseq+1)
	sess.mu.Unlock()
	if fast || orders {
		t.Fatalf("a capacity marker orders later offers: fast-caused %v, orders %v", fast, orders)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m1"))
}

// TestQoS1FastPubAckCountsOnlyOnTheConsumingBinding (I-a, round 1 F5b): a PUBACK settles a fast
// allocation, or releases a Fast Hold, only when the frame it answers was consumed on the binding the
// PUBACK arrived on. A frame consumed on another binding (an old section's write, a predecessor's)
// is not this connection's to answer.
func TestQoS1FastPubAckCountsOnlyOnTheConsumingBinding(t *testing.T) {
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprintf("hold=%v", hold), func(t *testing.T) {
			rig := newTestFastRig(t, fmt.Sprintf("fw-binding-%v", hold), time.Minute)
			sess := rig.sess
			rig.publish(0)
			pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
			sess.mu.Lock()
			if hold {
				sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // a Fast Hold
			}
			ack := sess.pendingPublish[pi]
			if ack == nil || ack.fast == nil || !ack.fast.consumedHere() || ack.fastHold != hold {
				sess.mu.Unlock()
				t.Fatalf("fixture: no consumed fast entry at %d: %+v", pi, ack)
			}
			ack.fast.boundOn.Store(&mqttConnBinding{run: "another", conn: "binding"})
			sess.mu.Unlock()
			testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
			testMQTTFlush(t, rig.c, nil, rig.r)
			sess.mu.Lock()
			got, settling := sess.pendingPublish[pi], len(sess.fastSettling)
			sess.mu.Unlock()
			if got != ack || settling != 0 {
				t.Fatalf("a PUBACK for a frame another binding consumed was taken: entry %+v, %d settlement(s)", got, settling)
			}
		})
	}
}

// TestQoS1FastSnapshotNeverCreditsAFrameItOmits (I-c, round 1 F6): a frame consumed while a
// snapshot is being taken is either in that snapshot or not credited by its landing. The revision
// is sampled before the scan, so a consume in between lands in the snapshot uncredited; sampled
// after, the landing would credit a frame the stored checkpoint does not name and reopen admission
// over it.
func TestQoS1FastSnapshotNeverCreditsAFrameItOmits(t *testing.T) {
	rig := newTestFastRig(t, "fw-scan-order", time.Minute)
	sess := rig.sess
	opened, send := make(chan uint16, 1), make(chan struct{})
	var openOnce sync.Once
	mqttTestFastSectionOpenHook.Set(func(hs *mqttSession, pi uint16) {
		if hs != sess {
			return
		}
		openOnce.Do(func() {
			opened <- pi
			<-send
		})
	})
	t.Cleanup(func() { mqttTestFastSectionOpenHook.Set(nil) })
	var sendOnce sync.Once
	t.Cleanup(func() { sendOnce.Do(func() { close(send) }) })
	rig.publish(0)
	var pi uint16
	select {
	case pi = <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the send section never opened")
	}

	var armed atomic.Bool
	var landed atomic.Int32
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if !armed.Load() || !strings.Contains(subject, getHash(rig.id)) {
			return nil
		}
		if landed.Add(1) == 1 {
			return nil // the write taken across the consume lands
		}
		return errors.New("test: later writes are refused")
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	var consumed atomic.Bool
	var scanOnce sync.Once
	mqttTestFastCkScanHook.Set(func(hs *mqttSession) {
		if hs != sess {
			return
		}
		scanOnce.Do(func() {
			// Session lock held: the consume takes only the connection's write lock.
			ack := hs.pendingPublish[pi]
			sendOnce.Do(func() { close(send) })
			deadline := time.Now().Add(5 * time.Second)
			for ack != nil && ack.fast != nil && !ack.fast.consumedHere() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			consumed.Store(ack != nil && ack.fast != nil && ack.fast.consumedHere())
		})
	})
	t.Cleanup(func() { mqttTestFastCkScanHook.Set(nil) })
	armed.Store(true)
	sess.mu.Lock()
	sess.markFastCheckpointDirtyLocked()
	sess.mu.Unlock()
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		if landed.Load() == 0 {
			return errors.New("the write across the consume did not land")
		}
		return nil
	})
	if !consumed.Load() {
		t.Fatal("fixture: the frame was not consumed inside the snapshot window")
	}
	time.Sleep(200 * time.Millisecond) // the callback boundary's own write is refused
	sess.mu.Lock()
	gen := sess.gen
	admits := sess.fastCkAdmitsLocked(0)
	sess.mu.Unlock()
	ck, err := sess.jsa.loadQoS1Checkpoint(getHash(rig.id), gen)
	if err != nil {
		t.Fatal(err)
	}
	named := false
	for _, e := range ck.Body.E {
		named = named || e.P == pi
	}
	if admits && !named {
		t.Fatalf("admission reopened on a landing that credits the frame at %d without naming it: %+v", pi, ck.Body.E)
	}
}

// testFastRigSub is the rig's QoS 1 subscription and its consumer configuration.
func testFastRigSub(t *testing.T, rig *testFastRig) (*client, *subscription, *ConsumerConfig) {
	t.Helper()
	cl := testMQTTGetClient(t, rig.s, rig.id)
	var sub *subscription
	cl.mu.Lock()
	for _, s := range cl.subs {
		if s.mqtt != nil && s.mqtt.jsDur != _EMPTY_ {
			sub = s
		}
	}
	cl.mu.Unlock()
	if sub == nil {
		t.Fatal("fixture: no QoS 1 subscription")
	}
	rig.sess.mu.Lock()
	defer rig.sess.mu.Unlock()
	for _, cc := range rig.sess.cons {
		if cc != nil && cc.Durable == sub.mqtt.jsDur {
			return cl, sub, cc
		}
	}
	t.Fatal("fixture: no consumer for the subscription")
	return nil, nil, nil
}

// TestQoS1FastOrderWaitIsBoundedByTheDurablesAckWait (round 1 F12, F13): an offer withheld by the
// fast path, or NAKed and not yet re-offered, orders later offers of its durable for at most that
// durable's own AckWait, after which JetStream re-offers anything still pending anyway; a marker
// whose re-offer never comes (an expired message) does not hold the durable back forever, and the
// bound is the AckWait the consumer was created with, not the broker's current option.
func TestQoS1FastOrderWaitIsBoundedByTheDurablesAckWait(t *testing.T) {
	rig := newTestFastRig(t, "fw-order-horizon", time.Minute)
	_, sub, cc := testFastRigSub(t, rig)
	sess, dur := rig.sess, sub.mqtt.jsDur
	sess.mu.Lock()
	defer sess.mu.Unlock()
	saved := cc.AckWait
	cc.AckWait = 2 * time.Second // the durable was created under another AckWait than the broker's now
	defer func() { cc.AckWait = saved }()
	k := mqttDeferredKey{jsDur: dur, sseq: 500}
	for _, naked := range []bool{false, true} {
		for _, age := range []time.Duration{0, 5 * time.Second} {
			at := time.Now().Add(-age)
			delete(sess.deferred, k)
			delete(sess.deferredFast, k)
			delete(sess.deferredNaked, k)
			if naked {
				if sess.deferredNaked == nil {
					sess.deferredNaked = make(map[mqttDeferredKey]time.Time)
				}
				sess.deferredNaked[k] = at
			} else {
				if sess.deferred == nil {
					sess.deferred = make(map[mqttDeferredKey]string)
				}
				if sess.deferredFast == nil {
					sess.deferredFast = make(map[mqttDeferredKey]struct{})
				}
				if sess.deferredAt == nil {
					sess.deferredAt = make(map[mqttDeferredKey]time.Time)
				}
				sess.deferred[k] = "ack.500"
				sess.deferredFast[k] = struct{}{}
				sess.deferredAt[k] = at
			}
			got := sess.earlierWithheldLocked(dur, k.sseq+1)
			if want := age == 0; got != want {
				t.Errorf("NAKed %v, %v old, under the durable's 2s AckWait: orders %v, want %v", naked, age, got, want)
			}
		}
	}
	delete(sess.deferred, k)
	delete(sess.deferredFast, k)
	delete(sess.deferredAt, k)
	delete(sess.deferredNaked, k)
}

// TestQoS1FastRefusedLicenceReturnsTheOfferToItsPlace (round 1 F11): a fresh fast allocation refused
// its licence after it was tracked (admission closed in between) is proven unsent and goes back to
// being a fast-caused withheld offer, so a later offer of its durable waits behind it instead of
// overtaking it while it sits mapped until AckWait. An unrelated record transaction open at the
// time changes nothing (round 4 R4-8): a fresh, never-attempted allocation is a claim of no stored
// drain, so its withdrawal asks only whether a drain the record may name claims it.
func TestQoS1FastRefusedLicenceReturnsTheOfferToItsPlace(t *testing.T) {
	for _, txOpen := range []bool{false, true} {
		t.Run(fmt.Sprintf("recordTxOpen=%v", txOpen), func(t *testing.T) {
			testFastRefusedLicencePlace(t, txOpen)
		})
	}
}

func testFastRefusedLicencePlace(t *testing.T, txOpen bool) {
	rig := newTestFastRig(t, fmt.Sprintf("fw-refused-place-%v", txOpen), time.Minute)
	cl, sub, _ := testFastRigSub(t, rig)
	sess, dur := rig.sess, sub.mqtt.jsDur
	const pi, sseq = 9, 77
	nonce := testQoS1CkNonce('f')
	sess.mu.Lock()
	fresh := mqttNewFastAllocation(dur, sseq, "ack.77", nonce, sess.gen, mqttOfferOrigin{})
	if !sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectEmpty(), fresh) {
		sess.mu.Unlock()
		t.Fatal("fixture: the allocation was not installed")
	}
	sess.mapSourceLocked(dur, sseq, pi)
	w := sess.fastCkWriterLocked()
	w.unread = true // admission closed after the allocation was tracked
	sess.recordTxOpen = txOpen
	sess.mu.Unlock()
	life := &mqttDeliveryLifecycle{sess: sess, c: cl}
	sent := sess.sendFastPublish(cl, cl, sub, pi, 1, sseq, "ack.77", false, 0, []byte("fw/t"), []byte("x"), nil, life, nonce)
	sess.mu.Lock()
	w.unread = false
	sess.recordTxOpen = false
	got := sess.pendingPublish[pi]
	_, withheld := sess.deferred[mqttDeferredKey{dur, sseq}]
	orders := sess.earlierWithheldLocked(dur, sseq+1)
	sess.mu.Unlock()
	if sent {
		t.Fatal("fixture: a frame was consumed with admission closed")
	}
	if got != nil || !withheld || !orders {
		t.Fatalf("the refused allocation did not return to its place: entry %+v, withheld %v, orders later offers %v", got, withheld, orders)
	}
}

// TestQoS1FastAcceptanceLandingBehindTheResolversReadIsAdopted (round 1 F14): an acceptance whose
// acknowledgement was lost may land after the resolver read the authority as not yet landed. Its
// own QoS 1 checkpoint member then shows the checkpoint moved; that move is this attempt's, so the
// resolver reads the authority again, finds its own nonce, and adopts the landing with no second
// write, rather than recomposing over its own acceptance.
func TestQoS1FastAcceptanceLandingBehindTheResolversReadIsAdopted(t *testing.T) {
	e, done := testNewEnv(t, "accept-delayed-landing")
	defer done()
	e.bootstrap(t, "txn-1")
	id := e.id
	// A resume: no shared member moves with it, so only its own checkpoint member shows the landing.
	jsa := &e.asm.jsa
	al := jsa.loadOutboundAuthority(id, e.epoch)
	reg := jsa.loadLifecycleRegistryShard(e.epoch, mqttLifecycleRegistryShardFor(getHash(id)))
	recSubj := mqttSessSubject(e.asm.domainTk, getHash(id))
	smsg, lerr := jsa.loadLastMsgFor(mqttSessStreamName, recSubj)
	if lerr != nil || smsg == nil {
		t.Fatalf("reading the env's record: %v", lerr)
	}
	req := mqttAcceptRequest{
		ID: id, Epoch: e.epoch, Txn: "txn-delayed", Tenure: "tenure-delayed", Nonce: "intent-delayed",
		At: time.Now().UnixNano(), RecordExists: true,
	}
	if al.rec != nil {
		if ck, cerr := jsa.loadQoS1Checkpoint(getHash(id), al.rec.Gen); cerr == nil {
			req.Checkpoint = ck
		}
	}
	ca, err := jsa.composeAcceptance(req, al, reg)
	if err != nil {
		t.Fatalf("composing the resume: %v", err)
	}
	ca.T.Record = &mqttTransitionMember{subj: recSubj, expect: smsg.Sequence, body: smsg.Data}
	tr := ca.T
	if tr.Checkpoint == nil || tr.Registry != nil || tr.Prev == nil {
		t.Fatalf("fixture: not a resume carrying only its own checkpoint member: checkpoint %v, registry %v, prev %v",
			tr.Checkpoint != nil, tr.Registry != nil, tr.Prev != nil)
	}
	var once sync.Once
	var commitErr error
	mqttTestAcceptResolverReadHook.Set(func(hid string) {
		if hid != id {
			return
		}
		once.Do(func() { _, commitErr = e.asm.jsa.commitAuthorityTransition(tr) }) // the delayed landing
	})
	t.Cleanup(func() { mqttTestAcceptResolverReadHook.Set(nil) })
	sess, _, err := e.asm.createOrRestoreSession(id, e.asm.server().getOpts())
	if err != nil {
		t.Fatal(err)
	}
	allow := func() error { return nil }
	landed, retry, rerr := sess.resolveAcceptance(&e.asm.jsa,
		mqttSessSaveDetail{acceptShape: tr, rawErr: errors.New("test: the acknowledgement was lost")},
		tr.Attempt.Intent, allow, allow)
	if commitErr != nil {
		t.Fatalf("fixture: the delayed landing: %v", commitErr)
	}
	if !landed || retry != mqttAcceptNoRetry || rerr != nil {
		t.Fatalf("an acceptance landing behind the resolver's read resolved landed=%v retry=%v err=%v, want adopted", landed, retry, rerr)
	}
}

// TestQoS1FastUnsentDropRechecksUnderItsOwnLock (I1): a removal decided proven-unsent under an
// earlier lock (an expiry discard) does not remove a fast allocation whose frame was consumed in
// between: the decision is made again in the section that removes it, and the discard then leaves
// the source outstanding too, since the delivery it would settle still stands.
func TestQoS1FastUnsentDropRechecksUnderItsOwnLock(t *testing.T) {
	rig := newTestFastRig(t, "fw-unsent-recheck", time.Minute)
	sess := rig.sess
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	sess.mu.Lock()
	ack := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if ack == nil || ack.kind != mqttPendingFast || !ack.fast.consumedHere() {
		t.Fatalf("fixture: no consumed fast allocation at %d: %+v", pi, ack)
	}
	var acked atomic.Int32
	obs := func(reply string, positive bool) {
		if reply == ack.jsAckSubject {
			acked.Add(1)
		}
	}
	mqttTestSourceAckObserver.Store(&obs)
	t.Cleanup(func() { mqttTestSourceAckObserver.Store(nil) })
	cc := testMQTTGetClient(t, rig.s, rig.id)
	sess.discardUnsentDelivery(cc, pi, &mqttEntryIdentity{jsDur: ack.jsDur, sseq: ack.sseq, nonce: ack.regNonce}, mqttLicenceOf(cc), ack.jsAckSubject)
	sess.mu.Lock()
	got := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if got != ack {
		t.Fatalf("the consumed allocation at %d left: %+v", pi, got)
	}
	if n := acked.Load(); n != 0 {
		t.Fatalf("the source of a kept delivery was submitted %d time(s) by its discard", n)
	}
}

// TestQoS1FastStaleUnsentDiscardLeavesAnotherDeliverysHold (round 4 R4-3): an expiry discard decided
// under an earlier lock is bound to the allocation it sampled. When its identifier has meanwhile
// gone to another delivery that now stands as a Fast Hold (sent, its PUBACK outstanding), the
// discard removes nothing: dropping the hold would free the identifier for a third delivery whose
// frame that late PUBACK could then settle.
func TestQoS1FastStaleUnsentDiscardLeavesAnotherDeliverysHold(t *testing.T) {
	rig := newTestFastRig(t, "fw-stale-discard", time.Minute)
	sess := rig.sess
	rig.publish(0)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	sess.mu.Lock()
	y := sess.pendingPublish[pi]
	if y == nil || y.kind != mqttPendingFast || !y.fast.consumedHere() {
		sess.mu.Unlock()
		t.Fatalf("fixture: no consumed fast allocation at %d: %+v", pi, y)
	}
	sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // I1: a Fast Hold stands for Y
	hold := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if hold == nil || !hold.fastHold {
		t.Fatalf("fixture: no Fast Hold at %d: %+v", pi, hold)
	}
	cc := testMQTTGetClient(t, rig.s, rig.id)
	stale := &mqttEntryIdentity{jsDur: y.jsDur, sseq: y.sseq + 100, nonce: "stale-x"}
	sess.discardUnsentDelivery(cc, pi, stale, mqttLicenceOf(cc), "$JS.ACK.stale")
	sess.mu.Lock()
	got := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if got != hold {
		t.Fatalf("a stale discard removed another delivery's Fast Hold at %d: %+v", pi, got)
	}
}

// TestQoS1FastCapacityMarkerNakLeavesNoReofferBarrier (consult 10, shared member resume): a plain
// capacity marker NAKed when a slot frees is not recorded as a NAK awaiting its re-offer. In a shared
// group that re-offer may go to another member and never reach this session, so recording it would
// hold this member's next fresh offer of the durable back until AckWait; only a fast-caused withhold
// is ordered that way.
func TestQoS1FastCapacityMarkerNakLeavesNoReofferBarrier(t *testing.T) {
	rig := newTestFastRig(t, "fw-capacity-nak", time.Minute)
	_, sub, _ := testFastRigSub(t, rig)
	sess, dur := rig.sess, sub.mqtt.jsDur
	capacity := mqttDeferredKey{jsDur: dur, sseq: 900}
	fast := mqttDeferredKey{jsDur: dur, sseq: 950}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.recordWithheldAttemptLocked(dur, capacity.sseq, "ack.900", mqttOfferOrigin{})
	sess.recordFastWithheldLocked(dur, fast.sseq, "ack.950", mqttOfferOrigin{})
	if _, ok := sess.deferred[capacity]; !ok {
		t.Fatal("fixture: the capacity marker was not recorded")
	}
	if _, ok := sess.deferred[fast]; !ok {
		t.Fatal("fixture: the fast-caused marker was not recorded")
	}
	sess.deferredNaksLocked()
	_, capNaked := sess.deferredNaked[capacity]
	_, fastNaked := sess.deferredNaked[fast]
	if capNaked {
		t.Fatal("a capacity marker's NAK was recorded as a re-offer barrier")
	}
	if !fastNaked {
		t.Fatal("fixture: a fast-caused marker's NAK was not recorded as a re-offer barrier")
	}
	if sess.earlierWithheldLocked(dur, capacity.sseq+1) {
		t.Fatal("an offer after a NAKed capacity marker is held back")
	}
	delete(sess.deferredNaked, fast)
}

// TestQoS1FastSectionEndedByAResumeKeepsACheckpointedObligation: an ordinary fast send section
// open on a binding a same-process resume replaces, its allocation carried by the checkpoint the
// resume accepted, ends as a recovery drop. The resume's restore skipped that entry while the old
// section held the source, so the section's end is where the obligation continues: a restored
// allocation at the same identifier, whose re-offer is a redelivery (DUP set), never an answered
// removal that hands the source to a fresh allocation as a first delivery.
func TestQoS1FastSectionEndedByAResumeKeepsACheckpointedObligation(t *testing.T) {
	rig := newTestFastRig(t, "fw-recovery-drop-ck", time.Second)
	opened, release := make(chan uint16, 1), make(chan struct{})
	var once, releaseOnce sync.Once
	mqttTestFastSectionWrittenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs != rig.sess {
			return
		}
		once.Do(func() {
			opened <- hpi
			<-release
		})
	})
	t.Cleanup(func() { mqttTestFastSectionWrittenHook.Set(nil) })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.publish(0)
	var pi uint16
	select {
	case pi = <-opened:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: the delivery's send section never wrote its frame")
	}
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	rig.sess.mu.Lock()
	x := rig.sess.pendingPublish[pi]
	rig.sess.mu.Unlock()
	if x == nil || x.kind != mqttPendingFast || x.jsDur != dur {
		t.Fatalf("fixture: no fast allocation at %d: %+v", pi, x)
	}
	sseq := x.sseq
	// The resume's final flush waits for the old binding's open sections only up to the write
	// deadline; past it the resume goes on, and its restore condemns the still-open section.
	prevDeadline := mqttWriteDeadline.Get()
	mqttWriteDeadline.Set(300 * time.Millisecond)
	t.Cleanup(func() { mqttWriteDeadline.Set(prevDeadline) })
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mqttWriteDeadline.Set(prevDeadline)
	releaseOnce.Do(func() { close(release) })
	rs := testMQTTResidentSession(t, rig.s, rig.id)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if rs.sendReservedLocked(pi) {
			return errors.New("the old section is still open")
		}
		return nil
	})
	// The checkpoint the resume accepted carried X at its identifier.
	testQoS1FastWaitCheckpoint(t, rs, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.D == mqttQoS1CkOpen && e.P == pi && e.U == dur && e.Q == sseq {
				return true
			}
		}
		return false
	})
	// The source's re-offer (AckWait is a second) is X's redelivery at its identifier.
	flags, gotPI, _, payload := testMQTTGetPubMsgEx(t, c2, r2, "fw/t", nil)
	if string(payload) != "m0" || gotPI != pi || flags&mqttPubFlagDup == 0 {
		t.Fatalf("the checkpointed delivery came back as pi %d dup %v payload %q, want pi %d with DUP set",
			gotPI, flags&mqttPubFlagDup != 0, payload, pi)
	}
}

// TestQoS1FastSectionEndedByAResumeBeforeItsFrameReturnsTheSourceFresh: a fast send section a
// same-process resume condemns before any frame of its allocation was consumed leaves nothing on
// the client and nothing in a checkpoint, so its end simply removes it: the source's re-offer is a
// first delivery (DUP clear), never a restored allocation's redelivery. A record transaction open
// when the section ends (the resume's own, round 5 H5-7) changes nothing: no stored claim names it.
func TestQoS1FastSectionEndedByAResumeBeforeItsFrameReturnsTheSourceFresh(t *testing.T) {
	for _, txOpen := range []bool{false, true} {
		t.Run(fmt.Sprintf("recordTxOpen=%v", txOpen), func(t *testing.T) {
			testFastSectionEndedBeforeItsFrame(t, txOpen)
		})
	}
}

func testFastSectionEndedBeforeItsFrame(t *testing.T, txOpen bool) {
	rig := newTestFastRig(t, fmt.Sprintf("fw-recovery-drop-unsent-%v", txOpen), time.Second)
	opened, release := make(chan uint16, 1), make(chan struct{})
	var once, releaseOnce sync.Once
	mqttTestFastSectionOpenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs != rig.sess {
			return
		}
		once.Do(func() {
			opened <- hpi
			<-release
		})
	})
	t.Cleanup(func() { mqttTestFastSectionOpenHook.Set(nil) })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	rig.publish(0)
	var pi uint16
	select {
	case pi = <-opened:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: the delivery never opened a send section")
	}
	prevDeadline := mqttWriteDeadline.Get()
	mqttWriteDeadline.Set(300 * time.Millisecond)
	t.Cleanup(func() { mqttWriteDeadline.Set(prevDeadline) })
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mqttWriteDeadline.Set(prevDeadline)
	rs := testMQTTResidentSession(t, rig.s, rig.id)
	if txOpen {
		rs.mu.Lock()
		rs.recordTxOpen = true
		rs.mu.Unlock()
	}
	releaseOnce.Do(func() { close(release) })
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if rs.sendReservedLocked(pi) {
			return errors.New("the old section is still open")
		}
		return nil
	})
	if txOpen {
		rs.mu.Lock()
		rs.recordTxOpen = false
		rs.mu.Unlock()
	}
	flags, _, _, payload := testMQTTGetPubMsgEx(t, c2, r2, "fw/t", nil)
	if string(payload) != "m0" || flags&mqttPubFlagDup != 0 {
		t.Fatalf("the never-sent delivery came back dup %v payload %q, want a first delivery", flags&mqttPubFlagDup != 0, payload)
	}
}

// TestQoS1FastDisposalParkedOnAReplacedBindingLeavesNoHold (round 5): a denial parked on a fast send
// section whose frame was consumed on binding A ends after a same-process resume moved the session to
// binding B. No PUBACK on B can answer A's frame, so the section's end leaves no Fast Hold at the
// identifier: a hold there could never be released and would stop B at Receive Maximum.
func TestQoS1FastDisposalParkedOnAReplacedBindingLeavesNoHold(t *testing.T) {
	rig := newTestFastRig(t, "fw-parked-replaced", time.Minute)
	opened, release := make(chan uint16, 1), make(chan struct{})
	var once, releaseOnce sync.Once
	mqttTestFastSectionWrittenHook.Set(func(hs *mqttSession, hpi uint16) {
		if hs != rig.sess {
			return
		}
		once.Do(func() {
			opened <- hpi
			<-release
		})
	})
	t.Cleanup(func() { mqttTestFastSectionWrittenHook.Set(nil) })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.publish(0)
	var pi uint16
	select {
	case pi = <-opened:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: the delivery's send section never wrote its frame")
	}
	testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	rig.sess.mu.Lock()
	sseq := rig.sess.pendingPublish[pi].sseq
	rig.sess.mu.Unlock()
	reply := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.%d.0", mqttStreamName, dur, sseq, sseq, time.Now().UnixNano())
	rig.sess.releaseTransmittedIdentifier(testMQTTGetClient(t, rig.s, rig.id), dur, reply) // parked on the open section
	prevDeadline := mqttWriteDeadline.Get()
	mqttWriteDeadline.Set(300 * time.Millisecond)
	t.Cleanup(func() { mqttWriteDeadline.Set(prevDeadline) })
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mqttWriteDeadline.Set(prevDeadline)
	releaseOnce.Do(func() { close(release) })
	rs := testMQTTResidentSession(t, rig.s, rig.id)
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if rs.sendReservedLocked(pi) {
			return errors.New("the old section is still open")
		}
		return nil
	})
	rs.mu.Lock()
	e := rs.pendingPublish[pi]
	rs.mu.Unlock()
	if e != nil && e.fastHold {
		t.Fatalf("a frame binding A consumed left a Fast Hold at %d after the session moved to B: %+v", pi, e)
	}
}

// TestQoS1FastAdoptedDurableReturnsToTheFastPath (round 2 R2-1, the other side): the durable route
// a tentative adoption imposes lasts only until it settles. Once a re-SUBSCRIBE's membership has
// landed and its drained delivery is answered, the next fresh offer on the durable is fast again.
func TestQoS1FastAdoptedDurableReturnsToTheFastPath(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, topic = "fw-adopt-settled", "fw/as"
	conn, sess, pi := testDrainSetup(t, s, o, id, topic, 1)
	defer conn.c.Close()
	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 1}}, []byte{1})
	testMQTTFlush(t, conn.c, nil, conn.r)
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.adoptedDrains) != 0 || len(sess.drains) != 0 || len(sess.fastSettling) != 0 || sess.pendingPublish[pi] != nil {
			return fmt.Errorf("adoption not settled: adopted %d, drains %d, settling %d", len(sess.adoptedDrains), len(sess.drains), len(sess.fastSettling))
		}
		return nil
	})
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub2", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 7, []byte("fresh"))
	got := testMQTTCheckPubMsgNoAck(t, conn.c, conn.r, topic, mqttPubQos1, []byte("fresh"))
	sess.mu.Lock()
	ack := sess.pendingPublish[got]
	sess.mu.Unlock()
	if ack == nil || ack.kind != mqttPendingFast {
		t.Fatalf("a fresh offer after the adoption settled was not fast: %+v", ack)
	}
}

// TestQoS1FastNewerAllocationAfterASettlementOwnsItsIdentifier (consult 26, the two histories): X is
// delivered and its PUBACK settles it (a proof of X's source); a queued re-offer of X delivered after
// the acknowledged-source cache forgot X takes a NEWER allocation, whose frame the client receives
// and whose checkpoint lands. W, earlier and never acknowledged, pins the consumer floor. A warm
// resume whose final flush fails then accepts those bytes:
//   - without the newer frame's PUBACK, the client may hold it: the resume keeps its identifier and
//     nonce;
//   - with its PUBACK confirmed, it is settled: the resume restores nothing of it, and a later message
//     of the same subscription is delivered, not withheld behind it.
func TestQoS1FastNewerAllocationAfterASettlementOwnsItsIdentifier(t *testing.T) {
	for _, acked := range []bool{false, true} {
		t.Run(fmt.Sprintf("newerAcked=%v", acked), func(t *testing.T) {
			testFastNewerAllocationAfterASettlement(t, acked)
		})
	}
}

func testFastNewerAllocationAfterASettlement(t *testing.T, acked bool) {
	rig := newTestFastRig(t, fmt.Sprintf("fw-newer-after-proof-%v", acked), time.Minute)
	dur := testOnlyConsumerDurable(t, rig.sess)
	rig.publish(0) // W: never acknowledged, pins the floor below X
	wpi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	rig.publish(1) // X
	xpi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m1"))
	rig.sess.mu.Lock()
	seqX := rig.sess.pendingPublish[xpi].sseq
	gen := rig.sess.gen
	rig.sess.mu.Unlock()
	sm, err := rig.sess.jsa.loadMsg(mqttStreamName, seqX)
	if err != nil {
		t.Fatalf("fixture: reading X's message: %v", err)
	}
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 2 })
	// From here no checkpoint write lands with its answer: X's proof stays the only record of its
	// settlement. One write, the first naming the newer allocation, lands with its answer lost.
	const (
		storeFails = iota + 1
		storeLosesAnswer
	)
	ckSubj := mqttQoS1CheckpointSubject(getHash(rig.id), gen)
	var mode atomic.Int32
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, body []byte) error {
		if subject != ckSubj || mode.Load() == 0 {
			return nil
		}
		if mode.Load() == storeLosesAnswer {
			if ck, derr := mqttDecodeQoS1Checkpoint(body); derr == nil && slices.ContainsFunc(ck.E, func(e mqttQoS1CheckpointEntry) bool {
				return e.D == mqttQoS1CkOpen && e.Q == seqX
			}) {
				bb := append([]byte(hdrLine+CR_LF), body...)
				if _, serr := rig.sess.jsa.storeMsg(subject, len(hdrLine)+len(CR_LF), bb); serr != nil {
					t.Errorf("fixture: landing the write whose answer is lost: %v", serr)
				}
				mode.Store(storeFails)
				return errors.New("the checkpoint store's answer was lost")
			}
		}
		return errors.New("the checkpoint store is unavailable")
	})
	t.Cleanup(func() { mqttTestQoS1CheckpointStoreHook.Set(nil) })
	mode.Store(storeFails)
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, xpi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		defer rig.sess.mu.Unlock()
		_, settling := rig.sess.fastSettling[mqttDeferredKey{jsDur: dur, sseq: seqX}]
		if settling || rig.sess.pendingPublish[xpi] != nil {
			return errors.New("x's settlement has not confirmed yet")
		}
		return nil
	})
	// A queued re-offer of X arrives after the acknowledged-source cache forgot X (it is bounded).
	rig.sess.mu.Lock()
	rig.sess.ackedSources = mqttAckedSources{}
	rig.sess.mu.Unlock()
	cc := testMQTTGetClient(t, rig.s, rig.id)
	var sub *subscription
	cc.mu.Lock()
	for _, s := range cc.subs {
		if s.mqtt != nil && s.mqtt.jsDur == dur {
			sub = s
		}
	}
	cc.mu.Unlock()
	if sub == nil {
		t.Fatal("fixture: no delivery subscription for the durable")
	}
	mode.Store(storeLosesAnswer)
	pc := &client{kind: JETSTREAM}
	pc.pa.hdr = len(sm.Header)
	reply := fmt.Sprintf("$JS.ACK.%s.%s.2.%d.%d.%d.0", mqttStreamName, dur, seqX, seqX+100, time.Now().UnixNano())
	mqttDeliverMsgCbQoS12(sub, pc, nil, sm.Subject, reply, append(append([]byte{}, sm.Header...), sm.Data...))
	npi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m1"))
	rig.sess.mu.Lock()
	newer := rig.sess.pendingPublish[npi]
	rig.sess.mu.Unlock()
	if newer == nil || newer.kind != mqttPendingFast || newer.sseq != seqX {
		t.Fatalf("fixture: the re-offer took no fast allocation of X at %d: %+v", npi, newer)
	}
	nonce := newer.regNonce
	testQoS1FastWaitCheckpoint(t, rig.sess, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.D == mqttQoS1CkOpen && e.P == npi && e.N == nonce {
				return true
			}
		}
		return false
	})
	if acked {
		testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, npi)
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			rig.sess.mu.Lock()
			defer rig.sess.mu.Unlock()
			_, settling := rig.sess.fastSettling[mqttDeferredKey{jsDur: dur, sseq: seqX}]
			if settling || rig.sess.pendingPublish[npi] != nil {
				return errors.New("the newer allocation's settlement has not confirmed yet")
			}
			return nil
		})
	}
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id, cleanSess: false}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mode.Store(0) // the store is back: the resumed binding's own writes land
	rs := testMQTTResidentSession(t, rig.s, rig.id)
	rs.mu.Lock()
	cur := rs.pendingPublish[npi]
	names := rs.fastRecoveryNamesLocked(dur, seqX)
	rs.mu.Unlock()
	restored := (cur != nil && cur.kind == mqttPendingFast && cur.regNonce == nonce) || names
	if !acked {
		if !restored {
			t.Fatalf("the resume dropped the newer allocation at %d the client may hold: %+v", npi, cur)
		}
		return
	}
	if restored {
		t.Fatalf("the resume restored the newer allocation at %d over its own confirmed PUBACK: %+v", npi, cur)
	}
	// W's resend (the resume's NAK hint) comes first, then a later message is not held behind X.
	if got := testMQTTCheckPubMsgNoAck(t, c2, r2, "fw/t", mqttPubQos1|mqttPubFlagDup, []byte("m0")); got != wpi {
		t.Fatalf("w's resend came under %d, want %d", got, wpi)
	}
	pc2, pr2 := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id + "-pub2", cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer pc2.Close()
	testMQTTCheckConnAck(t, pr2, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc2, pr2, 1, false, false, "fw/t", 9, []byte("m2"))
	testMQTTCheckPubMsgNoAck(t, c2, r2, "fw/t", mqttPubQos1, []byte("m2"))
}
