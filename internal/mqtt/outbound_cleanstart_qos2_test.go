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
	"sync"
	"testing"
	"time"
)

// issue #115: a clean start over a session with a QoS 2 delivery past PUBREC is ACCEPTED, and the
// predecessor generation is discarded and retired.

// testPredecessor is one ordinary QoS 2 delivery past PUBREC on a persistent session whose
// connection has gone: the state a clean start then discards.
type testPredecessor struct {
	asm *mqttAccountSessionManager
	gen string
	src string
}

func testCapture(t *testing.T, sess *mqttSession, pi uint16) *testPredecessor {
	t.Helper()
	p := &testPredecessor{asm: sess.asm}
	// What the discard leaves is inspected afterwards, which the generation's retirement would
	// purge once its root retires.
	sess.asm.testHoldGenerationRetirement.Store(true)
	sess.mu.Lock()
	p.gen = sess.gen
	for _, cc := range sess.cons {
		p.src = cc.Durable
	}
	sess.mu.Unlock()
	if p.src == _EMPTY_ {
		t.Fatal("fixture: the session holds no source consumer")
	}
	// The PUBREL the client read followed the PUBREC's record.
	stored := _EMPTY_
	for _, x := range testStoredWindow(t, sess).E {
		if x.P == pi {
			stored = x.S
		}
	}
	if stored != mqttQoS2WinReleased {
		t.Fatalf("fixture: the stored window holds packet identifier %d at %q, want past PUBREC", pi, stored)
	}
	return p
}

// discardedAndRetired waits for the predecessor generation's discard to complete: the delivery
// discarded with the generation, its source consumer retired, the generation certified and its window
// gone.
func (p *testPredecessor) discardedAndRetired(t *testing.T, s *Server, cid string) {
	t.Helper()
	f := &testDiscardFix{s: s, asm: p.asm, id: cid, gen: p.gen, src: p.src}
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		for _, e := range []error{
			f.obligationDiscarded(t),
			f.retired(t, mqttOwnedStreamMsgs, mqttStreamName, p.src),
			f.certified(t),
		} {
			if e != nil {
				return e
			}
		}
		return nil
	})
	f.requireWindowRetired(t)
}

// T1: the bullet's reproduction (v5, Session Expiry 60, one ordinary QoS 2 delivery past PUBREC,
// then a Clean Start) on one broker.
func TestCleanStartOverAnOrdinaryQoS2SessionIsAccepted(t *testing.T) {
	const cid = "f113-t1"
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted || present {
		t.Fatalf("fixture CONNACK: rc %d present %v", rc, present)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "f113/t1", opts: 2}})

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: cid + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, "f113/t1", 1, []byte("held"))

	_, _, _, pi, _ := testMQTTReadPubV5Packet(t, r)
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
	_, sess := testResidentSession(t, s, cid)
	p := testCapture(t, sess, pi)
	c.Close()

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	present, rc, _ := testMQTTReadConnAckV5(t, r2)
	if rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("the clean start over an ordinary QoS 2 session was refused: reason code 0x%x", rc)
	}
	if present {
		t.Fatal("a clean start reported Session Present")
	}
	_, sess2 := testResidentSession(t, s, cid)
	sess2.mu.Lock()
	gen2 := sess2.gen
	sess2.mu.Unlock()
	if gen2 == p.gen {
		t.Fatalf("the clean start kept generation %q", p.gen)
	}
	if cl, _, st := p.asm.jsa.loadGenClosure(cid, p.asm.sessStreamEpoch, p.gen); st != mqttOutboundValid || cl == nil {
		t.Fatalf("the predecessor generation was not closed with Discard: %+v (%v)", cl, st)
	}
	p.discardedAndRetired(t, s, cid)
	if pt, _, ok := testMQTTReadPacketReady(r2, 2*time.Second); ok {
		t.Fatalf("the clean-started session received packet 0x%x from the discarded generation", pt&mqttPacketMask)
	}
}

// T2: the same refusal on a PEER broker, the route issue #107 WP-F W2's discarded-generation witness
// found it on: a persistent 3.1.1 QoS 2 session past PUBREC on broker A, then a clean-session
// CONNECT on broker B sharing A's JetStream. B's finalize must close A's generation with Discard.
func TestCleanStartOnAPeerOverAnOrdinaryQoS2SessionIsAccepted(t *testing.T) {
	const cid = "f113-t2"
	oA := testMQTTDefaultOptions()
	oA.MQTT.AckWait = time.Second
	sA := testMQTTRunServer(t, oA)
	defer testMQTTShutdownServer(sA) // owns the shared nats-server: shut down last
	oB := testMQTTDefaultOptions()
	oB.MQTT.AckWait = time.Second
	testSetStoreDir(oB, testStoreDir(oA))
	sB := testMQTTRunServer(t, oB)
	defer sB.Shutdown()

	// B's session manager, reached through a throwaway client before the witness's client arrives.
	probe, probeR := testMQTTConnect(t, &mqttConnInfo{clientID: cid + "-probe", cleanSess: true}, oB.MQTT.Host, oB.MQTT.Port)
	testMQTTCheckConnAck(t, probeR, mqttConnAckRCConnectionAccepted, false)
	asmB := testMQTTGetAccountSessionManager(t, sB, cid+"-probe")
	probe.Close()

	sub, subr := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, oA.MQTT.Host, oA.MQTT.Port)
	defer sub.Close()
	testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "f113/t2", qos: 2}}, []byte{2})
	testMQTTFlush(t, sub, nil, subr)
	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: cid + "-pub", cleanSess: true}, oA.MQTT.Host, oA.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "f113/t2", 1, []byte("held"))
	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "f113/t2", mqttPubQoS2, []byte("held"))
	_, sessA := testResidentSession(t, sA, cid)
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	p := testCapture(t, sessA, pi)
	epoch := p.asm.sessStreamEpoch

	var mu sync.Mutex
	var closerTxn string
	var closerSeq uint64
	testArmTransitionSeam(t, &asmB.jsa, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		seq, err := send()
		if err == nil && tr.Closure != nil && tr.Closure.Gen == p.gen {
			mu.Lock()
			closerTxn, closerSeq = tr.Closure.Txn, seq
			mu.Unlock()
		}
		return seq, err
	})
	sub.Close()

	cB, rB := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: true}, oB.MQTT.Host, oB.MQTT.Port)
	defer cB.Close()
	testMQTTCheckConnAck(t, rB, mqttConnAckRCConnectionAccepted, false)

	cl, clSeq, st := asmB.jsa.loadGenClosure(cid, epoch, p.gen)
	if st != mqttOutboundValid || cl == nil {
		t.Fatalf("the peer's clean start did not close A's generation with Discard: %+v (%v)", cl, st)
	}
	mu.Lock()
	txn, seq := closerTxn, closerSeq
	mu.Unlock()
	// The seam returns the sequence of the batch's LAST member; the closure is one of its members,
	// so it stands at or below that sequence.
	if txn == _EMPTY_ || txn != cl.Txn || clSeq > seq {
		t.Fatalf("the discarding closure (txn %q, seq %d) was not written by B's finalize (txn %q, batch ending at seq %d)", cl.Txn, clSeq, txn, seq)
	}
	if pt, _, ok := testMQTTReadPacketReady(rB, 3*time.Second); ok {
		t.Fatalf("the clean-started session on B received packet 0x%x from the discarded generation", pt&mqttPacketMask)
	}
}
