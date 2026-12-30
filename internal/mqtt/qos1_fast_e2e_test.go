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
	"fmt"
	"sort"
	"testing"
	"time"
)

// testQoS1FastOutboundSubjects lists the session's outbound subjects: its registers and markers, and
// every outbound record class of the client.
func testQoS1FastOutboundSubjects(t *testing.T, sess *mqttSession) map[string]struct{} {
	t.Helper()
	out := map[string]struct{}{}
	for _, f := range []string{
		mqttInflightStreamSubjectPrefix + sess.idHash + ".>",
		mqttOutboundRecordSubjectPrefix() + "*." + sess.idHash + ".>",
	} {
		subs, _, err := sess.jsa.streamSubjects(mqttSessStreamName, f)
		if err != nil {
			t.Fatalf("listing %s: %v", f, err)
		}
		for s := range subs {
			out[s] = struct{}{}
		}
	}
	return out
}

// TestQoS1FastDeliveryWritesNoPerDeliveryRecord: an ordinary QoS 1 delivery goes out under an
// in-memory allocation, with DUP clear, and neither its send nor its PUBACK writes a register, an
// unsent marker, an exchange or an action; the PUBACK settles its source with confirmation and
// releases the identifier.
func TestQoS1FastDeliveryWritesNoPerDeliveryRecord(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "fastsub", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "fast/x", qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)

	sess := testMQTTGetClient(t, s, "fastsub").mqtt.sess
	before := testQoS1FastOutboundSubjects(t, sess)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "fastpub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fast/x", 1, []byte("fast1"))

	pi := testMQTTCheckPubMsgNoAck(t, c, r, "fast/x", mqttPubQos1, []byte("fast1"))
	sess.mu.Lock()
	ack := sess.pendingPublish[pi]
	kind := mqttPendingHold
	if ack != nil {
		kind = ack.kind
	}
	sess.mu.Unlock()
	if kind != mqttPendingFast {
		t.Fatalf("identifier %d is held by kind %d, want a fast allocation", pi, kind)
	}

	// The sending callback's boundary write names the allocation as possibly on the wire.
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].D == mqttQoS1CkOpen && ck.E[0].P == pi && ck.E[0].Q != 0
	})

	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	// The idle flush drops it once the PUBACK removed it.
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
	deadline := time.Now().Add(10 * time.Second)
	for {
		sess.mu.Lock()
		settled := len(sess.pendingPublish) == 0 && len(sess.fastSettling) == 0
		sess.mu.Unlock()
		if settled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the PUBACK did not settle the fast allocation")
		}
		time.Sleep(10 * time.Millisecond)
	}

	after := testQoS1FastOutboundSubjects(t, sess)
	var added []string
	for s := range after {
		if _, ok := before[s]; !ok {
			added = append(added, s)
		}
	}
	sort.Strings(added)
	if len(added) != 0 {
		t.Fatalf("a fast delivery wrote per-delivery records: %v", added)
	}
}

// testQoS1FastWaitCheckpoint waits until the session's generation checkpoint satisfies ok.
func testQoS1FastWaitCheckpoint(t *testing.T, sess *mqttSession, ok func(*mqttQoS1Checkpoint) bool) {
	t.Helper()
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	deadline := time.Now().Add(10 * time.Second)
	var last *mqttQoS1Checkpoint
	for {
		if ck, err := sess.jsa.loadQoS1Checkpoint(sess.idHash, gen); err == nil {
			last = ck.Body
			if ok(ck.Body) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the QoS 1 checkpoint never reached the expected state; last: %+v", last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestQoS1FastResumeResendsTheCheckpointedDeliveryUnderItsIdentifier: a fast delivery the
// checkpoint names is, after the connection is lost and the session resumed, sent again under the
// SAME packet identifier with DUP set ([MQTT-4.4.0-1]), on its source's next offer.
func TestQoS1FastResumeResendsTheCheckpointedDeliveryUnderItsIdentifier(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "fastresume", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "fast/r", qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTGetClient(t, s, "fastresume").mqtt.sess

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "fastresumepub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fast/r", 1, []byte("again"))

	pi := testMQTTCheckPubMsgNoAck(t, c, r, "fast/r", mqttPubQos1, []byte("again"))
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].P == pi
	})
	c.Close()

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "fastresume", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	got := testMQTTCheckPubMsgNoAck(t, c2, r2, "fast/r", mqttPubQos1|mqttPubFlagDup, []byte("again"))
	if got != pi {
		t.Fatalf("the resumed delivery came under identifier %d, want its original %d", got, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, got)
	sess = testMQTTGetClient(t, s, "fastresume").mqtt.sess
	deadline := time.Now().Add(10 * time.Second)
	for {
		sess.mu.Lock()
		settled := len(sess.pendingPublish) == 0 && len(sess.fastSettling) == 0
		sess.mu.Unlock()
		if settled {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the resumed delivery's PUBACK did not settle it")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestQoS1FastEarlyPubAckOnAResumedConnectionWaitsForTheResend: a restored fast allocation's PUBACK
// counts only once a frame of it was consumed on the new binding (I-a: an acknowledgement settles
// only its own allocation, and a predecessor's frame under the same identifier may not have been
// this one). A PUBACK the client sends on the resumed connection before the resend is ignored; the
// resend follows under the identifier with DUP, and the PUBACK to it settles.
func TestQoS1FastEarlyPubAckOnAResumedConnectionWaitsForTheResend(t *testing.T) {
	o := testMQTTDefaultOptions()
	// Long enough that the PUBACK and its flush below are handled before the resend's AckWait
	// re-offer, also under -race; the resend itself then waits for it.
	o.MQTT.AckWait = 3 * time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	const id = "fastearly"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "fast/e", qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTGetClient(t, s, id).mqtt.sess

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fast/e", 1, []byte("early"))
	pc.Close()
	pi := testMQTTCheckPubMsgNoAck(t, c, r, "fast/e", mqttPubQos1, []byte("early"))
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		return len(ck.E) == 1 && ck.E[0].P == pi
	})
	c.Close()

	// The resend waits for AckWait, so the PUBACK below is deterministically early: the redelivery
	// hint a restored allocation NAKs at once, also after a restart, is suppressed.
	mqttTestRestoredHintHook.Set(func(sess *mqttSession, _ string) bool { return sess.id != id })
	t.Cleanup(func() { mqttTestRestoredHintHook.Set(nil) })
	s = testRestartPreservingStore(t, s, o)
	c, r = testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	sess = testMQTTGetClient(t, s, id).mqtt.sess
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	testMQTTFlush(t, c, nil, r)
	sess.mu.Lock()
	ack := sess.pendingPublish[pi]
	restored := ack != nil && ack.kind == mqttPendingFast && ack.fast.prev
	settling := len(sess.fastSettling)
	sess.mu.Unlock()
	if !restored || settling != 0 {
		t.Fatalf("the early PUBACK settled the restored allocation (restored entry %v, settlements %d)", restored, settling)
	}

	got := testMQTTCheckPubMsgNoAck(t, c, r, "fast/e", mqttPubQos1|mqttPubFlagDup, []byte("early"))
	if got != pi {
		t.Fatalf("the resend came under identifier %d, want its original %d", got, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, got)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.pendingPublish) != 0 || len(sess.fastSettling) != 0 {
			return fmt.Errorf("the PUBACK to the resend did not settle it")
		}
		return nil
	})
}

// testOnlyConsumerDurable is the session's single subscription consumer.
func testOnlyConsumerDurable(t testing.TB, sess *mqttSession) string {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.cons) != 1 {
		t.Fatalf("fixture: expected exactly one consumer, got %d", len(sess.cons))
	}
	for _, cc := range sess.cons {
		return cc.Durable
	}
	return _EMPTY_
}
