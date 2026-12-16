//go:build mqtt_fulltests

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

package mqtt

import (
	"fmt"
	"testing"
	"time"
)

// TestQoS1FastRestoredDeliveryAcrossBrokersReplicated (I-a, round 1 F15, round 2 R2-9): an MQTT 5
// client with Receive Maximum 1 holds X unacknowledged at identifier p on broker A, with Y waiting
// behind it, and resumes on broker B, which restores X at p from A's checkpoint. X's source is then
// acknowledged from elsewhere (A's late confirmation, played by a direct acknowledgement), moving the
// consumer's floor past X, in either order against B's resend:
//
//   - before it: no frame of X was consumed on B, so the floor alone ends it, p and the single
//     in-flight slot are released, and Y is sent with no PUBACK for X;
//   - after it: B consumed X's frame at p, so the floor ends the source, never the frame: p and the
//     slot stay held until the client's PUBACK on B, and Y is not sent before it (that PUBACK would
//     otherwise settle Y).
func TestQoS1FastRestoredDeliveryAcrossBrokersReplicated(t *testing.T) {
	testSkipUnlessClusterFailover(t)
	c := testNewJetStreamCluster(t, 3)
	ackWait := func(o *Options) { o.MQTT.AckWait = 2 * time.Second }
	a := c.startBroker(t, 0, ackWait)
	b := c.startBroker(t, 1, ackWait)
	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
	for _, confirmFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("confirmedBeforeResend=%v", confirmFirst), func(t *testing.T) {
			testFastRestoredAcrossBrokers(t, a, b, confirmFirst)
		})
	}
}

func testFastRestoredAcrossBrokers(t *testing.T, a, b *testClusterBroker, confirmFirst bool) {
	id := fmt.Sprintf("fw-rm1-brokers-%v", confirmFirst)
	topic := fmt.Sprintf("fwc/%v", confirmFirst)
	props := mqttV5PropsSessionExpiryReceiveMax(600, 1)
	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: props}, a.opts.MQTT.Host, a.opts.MQTT.Port)
	testMQTTReadConnAckV5(t, ra)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id + "-pub", cleanStart: true}, a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer pc.Close()
	testMQTTReadConnAckV5(t, pr)
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, topic, []byte("X"), nil)
	_, p := testMQTTReadPublishV5(t, ra, topic, []byte("X"))
	testMQTTPubV5Props(t, pc, pr, 1, false, 2, topic, []byte("Y"), nil)
	sa := testMQTTResidentSession(t, a.s, id)
	sa.mu.Lock()
	var xReply, dur string
	var xSeq uint64
	if e := sa.pendingPublish[p]; e != nil {
		xReply, dur, xSeq = e.jsAckSubject, e.jsDur, e.sseq
	}
	sa.mu.Unlock()
	if xReply == _EMPTY_ || dur == _EMPTY_ || xSeq == 0 {
		t.Fatalf("fixture: A's allocation at %d carries no source", p)
	}
	testQoS1FastWaitCheckpoint(t, sa, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.P == p && e.D == mqttQoS1CkOpen {
				return true
			}
		}
		return false
	})
	ca.Close()
	// confirm acknowledges X's source from elsewhere and waits until the consumer's reported ack
	// floor has reached X: the precondition each ordering is about, observed rather than assumed.
	confirm := func() {
		t.Helper()
		if err := b.nc.Publish(xReply, []byte("+ACK")); err != nil {
			t.Fatal(err)
		}
		js, err := b.nc.JetStream()
		if err != nil {
			t.Fatal(err)
		}
		checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
			ci, err := js.ConsumerInfo(mqttStreamName, dur)
			if err != nil {
				return err
			}
			if ci.AckFloor.Stream < xSeq {
				return fmt.Errorf("the consumer's ack floor is %d, X is %d", ci.AckFloor.Stream, xSeq)
			}
			return nil
		})
	}
	restoredX := func(sb *mqttSession) error {
		sb.mu.Lock()
		defer sb.mu.Unlock()
		e := sb.pendingPublish[p]
		if e == nil || e.kind != mqttPendingFast || e.fast == nil || !e.fast.prev || e.jsDur != dur || e.sseq != xSeq {
			return fmt.Errorf("B holds no restored X at %d: %+v", p, e)
		}
		return nil
	}
	if confirmFirst {
		confirm()
	}

	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: props}, b.opts.MQTT.Host, b.opts.MQTT.Port)
	defer cb.Close()
	if present, _, _ := testMQTTReadConnAckV5(t, rb); !present {
		t.Fatal("fixture: no session on B")
	}
	sb := testMQTTResidentSession(t, b.s, id)
	if confirmFirst {
		// B restored X at p from A's checkpoint (its release observer first looks after
		// mqttActionReconcileDelay), although the floor had already passed X.
		if err := restoredX(sb); err != nil {
			t.Fatal(err)
		}
		// Never consumed on B: the floor alone releases p and the slot, and Y follows with no PUBACK
		// for X; X itself is never sent again.
		testMQTTReadPublishV5(t, rb, topic, []byte("Y"))
		// Y used the client's only Receive Maximum unit, so p's restored X was released BEFORE Y was
		// admitted: at Y's arrival B holds nothing of X (no entry, no recovery record owing it).
		sb.mu.Lock()
		e := sb.pendingPublish[p]
		owes := false
		sb.recEach(func(rec *mqttRecEntry) { owes = owes || (rec.owed() && rec.e.P == p) })
		sb.mu.Unlock()
		if (e != nil && e.jsDur == dur && e.sseq == xSeq) || owes {
			t.Fatalf("Y was admitted while X still held %d: entry %+v, owed %v", p, e, owes)
		}
		return
	}
	flags, got := testFastReadPublishHeaderV5(t, rb, topic, []byte("X"))
	if got != p || flags&mqttPubFlagDup == 0 {
		t.Fatalf("B resent X at %d dup=%v, want %d with DUP", got, flags&mqttPubFlagDup != 0, p)
	}
	confirm()
	// Past the floor, and past more than an AckWait for Y's re-offer to come: B consumed X's frame at
	// p, so the floor ends the source, never the frame, and the sole slot stays X's.
	testMQTTExpectNothingFor(t, rb, 2*mqttActionReconcileDelay+time.Second)
	sb.mu.Lock()
	e := sb.pendingPublish[p]
	held := e != nil && e.kind == mqttPendingFast && e.jsDur == dur && e.sseq == xSeq && e.fast.consumedHere()
	sb.mu.Unlock()
	if !held {
		t.Fatalf("B released identifier %d, whose frame it sent, on the floor proof alone: %+v", p, e)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, p)
	testMQTTReadPublishV5(t, rb, topic, []byte("Y"))
}

// testFastReadPublishHeaderV5 reads one MQTT 5 PUBLISH and returns its fixed header byte, DUP
// included, and its packet identifier.
func testFastReadPublishHeaderV5(t *testing.T, r *mqttReader, expTopic string, expPayload []byte) (byte, uint16) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("expected PUBLISH, got %x", pt)
	}
	start := r.pos
	topic, err := r.readBytes("topic", false)
	if err != nil || string(topic) != expTopic {
		t.Fatalf("topic %q (%v), want %q", topic, err, expTopic)
	}
	pi, err := r.readUint16("pi")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.readProperties(mqttPropsContextPubOut); err != nil {
		t.Fatal(err)
	}
	n := pl - (r.pos - start)
	got := r.buf[r.pos : r.pos+n]
	r.pos += n
	if string(got) != string(expPayload) {
		t.Fatalf("payload %q, want %q", got, expPayload)
	}
	return b, pi
}
