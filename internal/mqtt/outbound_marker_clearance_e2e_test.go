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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// issue #247, end to end: a broker stopped between its flush's batched acquisition and its writes
// strands nothing its successor cannot deliver.

// testHoldNoCertificates keeps every closure certificate from being persisted, the state a killed
// broker leaves: nothing but the markers can end its tokens.
func testHoldNoCertificates(t *testing.T) {
	t.Helper()
	h := func(*mqttDurableCloseCert) bool { return false }
	prev := mqttTestCloseCertPersistV.Swap(&h)
	t.Cleanup(func() { mqttTestCloseCertPersistV.Store(prev) })
}

// testReadDeliveries reads PUBLISHes on one connection until want distinct payloads arrived,
// answering each exchange, and returns the flags of the FIRST frame written under each identifier:
// an identifier is reused once its exchange completes, so only its first frame is the delivery it
// was holding.
func testReadDeliveries(t *testing.T, c net.Conn, r *mqttReader, topic string, want int, within time.Duration) map[uint16]byte {
	t.Helper()
	got := map[string]bool{}
	first := map[uint16]byte{}
	deadline := time.Now().Add(within)
	for len(got) < want {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d messages arrived within %v", len(got), want, within)
		}
		b, pl, ok := testMQTTReadPacketReady(r, time.Until(deadline))
		if !ok {
			continue
		}
		switch b & mqttPacketMask {
		case mqttPacketPubRel:
			pi, err := r.readUint16("packet identifier")
			if err != nil {
				t.Fatal(err)
			}
			testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
			continue
		case mqttPacketPub:
		default:
			t.Fatalf("expected a PUBLISH, got %x", b&mqttPacketMask)
		}
		flags, pi, _, payload := testMQTTGetPubMsgExEx(t, nil, r, b, pl, topic, nil)
		got[string(payload)] = true
		if _, seen := first[pi]; !seen {
			first[pi] = flags
		}
		if mqttGetQoS(flags) == 2 {
			testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
		} else {
			testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
		}
	}
	return first
}

// A broker that acquired a whole flush and then stopped (never resumed, never certified: killed)
// leaves its successor nothing it cannot deliver: the successor consumes each stranded delivery's
// still-standing marker, ends the token, and sends it with DUP under its original identifier. When
// the stopped broker then resumes, it writes nothing more.
func TestStrandedBatchOfAStoppedBrokerIsDeliveredByItsSuccessor(t *testing.T) {
	const n = 16
	testHoldNoCertificates(t)
	testStrandedBatchIsDelivered(t, newTestBatchPeers(t, "mpc-e2e-qos2", n), n)
}

func testStrandedBatchIsDelivered(t *testing.T, p *testBatchPeers, n int) {
	held, release := make(chan struct{}), make(chan struct{})
	var once, rel sync.Once
	var sessA atomic.Pointer[mqttSession]
	var stranded atomic.Pointer[[]uint16]
	mqttTestAcquisitionBatchPauseHook.Set(func(s *mqttSession, pis []uint16) {
		if s.id != p.cid || len(pis) < 2 || (sessA.Load() != nil && sessA.Load() != s) {
			return
		}
		sessA.CompareAndSwap(nil, s)
		once.Do(func() {
			cp := append([]uint16(nil), pis...)
			stranded.Store(&cp)
			close(held)
			<-release
		})
	})
	t.Cleanup(func() { mqttTestAcquisitionBatchPauseHook.Set(nil) })
	t.Cleanup(func() { rel.Do(func() { close(release) }) })
	var lateWrites atomic.Int32
	window := func(s *mqttSession, pi uint16, w string) bool {
		if s == sessA.Load() && w == mqttMarkerSendIntent {
			select {
			case <-held:
				lateWrites.Add(1)
			default:
			}
		}
		return true
	}
	mqttTestMarkerSendWindowHookV.Store(&window)
	t.Cleanup(func() { mqttTestMarkerSendWindowHookV.Store(nil) })

	cA, rA := testMQTTConnectFor(t, testPeersFilter, &mqttConnInfo{clientID: p.cid, cleanSess: false}, p.oA.MQTT.Host, p.oA.MQTT.Port)
	t.Cleanup(func() { cA.Close() })
	testMQTTCheckConnAck(t, rA, mqttConnAckRCConnectionAccepted, true)
	select {
	case <-held:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: A never acquired a multi-participant flush")
	}
	pis := *stranded.Load()
	// What A wrote before the held flush is not this test's subject.
	for {
		b, pl, ok := testMQTTReadPacketReady(rA, 300*time.Millisecond)
		if !ok {
			break
		}
		if pt := b & mqttPacketMask; pt != mqttPacketPub {
			t.Fatalf("fixture: A wrote packet type %x before the takeover", pt)
		}
		rA.pos += pl
	}
	// A STAYS STOPPED through the whole takeover: only B can deliver the stranded flush.
	cB, rB := p.takeOver(t, func() {})
	first := testReadDeliveries(t, cB, rB, "ab/t", n, 60*time.Second)
	for _, pi := range pis {
		flags, sent := first[pi]
		if !sent {
			t.Fatalf("stranded identifier %d of %v was never written by B", pi, pis)
		}
		if flags&mqttPubFlagDup == 0 {
			t.Errorf("stranded identifier %d was first written by B without DUP", pi)
		}
	}
	// Now the stopped broker resumes: it records no intent and writes nothing.
	rel.Do(func() { close(release) })
	if _, _, ok := testMQTTReadPacketReady(rA, time.Second); ok {
		t.Fatal("the stopped broker wrote on its old connection after it resumed")
	}
	if k := lateWrites.Load(); k != 0 {
		t.Fatalf("the stopped broker passed intent %d times after its successor took the flush", k)
	}
}

// A holder whose output is still open does not write a delivery whose marker somebody else
// consumed: its intent is Taken. The delivery is resent later, with DUP, under its identifier.
func TestHolderWritesNothingOnAMarkerSomebodyElseConsumed(t *testing.T) {
	rig := newTestBatchRig(t, "mpc-e2e-taken", 1, func(o *Options) { o.MQTT.AckWait = time.Second })
	sess := rig.sess()
	rec := testRecordAcquisitions(t, sess)
	var taken atomic.Pointer[[]uint16]
	var once sync.Once
	testOnAcquireBatchPause(t, sess, rec, func(pis []uint16) {
		if len(pis) < 2 {
			return
		}
		once.Do(func() {
			// The flush is acquired and nothing is written: consume its first two markers as a
			// successor would, by a delete that is not the holder's.
			victims := append([]uint16(nil), pis[:2]...)
			for _, pi := range victims {
				sess.mu.Lock()
				ack := sess.pendingPublish[pi]
				var subject string
				var seq uint64
				if ack != nil {
					subject, seq = ack.slot.name.subject, ack.markerSeq
				}
				sess.mu.Unlock()
				if seq == 0 {
					rec.fail("fixture: participant %d holds no marker", pi)
					return
				}
				if err := sess.asm.jsa.deleteMsg(mqttSessStreamName, seq, true); err != nil {
					rec.fail("consuming the marker of %s: %v", subject, err)
				}
			}
			taken.Store(&victims)
		})
	})
	var mu sync.Mutex
	writes := map[uint16]int{}
	window := func(s *mqttSession, pi uint16, w string) bool {
		if s == sess && w == mqttMarkerSendWrote {
			mu.Lock()
			writes[pi]++
			mu.Unlock()
		}
		return true
	}
	mqttTestMarkerSendWindowHookV.Store(&window)
	t.Cleanup(func() { mqttTestMarkerSendWindowHookV.Store(nil) })
	const n = 16
	rig.backlog(n)
	first := testReadDeliveries(t, rig.sc, rig.sr, "ab/t", n, 60*time.Second)
	rec.check(t)
	victims := taken.Load()
	if victims == nil {
		t.Fatal("fixture: no multi-participant flush was taken")
	}
	for _, pi := range *victims {
		if flags, ok := first[pi]; !ok || flags&mqttPubFlagDup == 0 {
			t.Errorf("identifier %d, whose marker was consumed elsewhere, was first written without DUP (written %v)", pi, ok)
		}
	}
	// A frame reaches the client before its writer's hook counts it, and a victim's can be the last
	// one read above.
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		mu.Lock()
		defer mu.Unlock()
		for _, pi := range *victims {
			if writes[pi] == 0 {
				return fmt.Errorf("identifier %d was read but its write was never counted", pi)
			}
		}
		return nil
	})
	mu.Lock()
	defer mu.Unlock()
	for _, pi := range *victims {
		if writes[pi] != 1 {
			t.Errorf("identifier %d was written %d times, want once: the DUP retransmission only", pi, writes[pi])
		}
	}
}

// The same for a shared-group QoS 1 member, whose fresh deliveries are acquired in a batch too
// (issue #244 stage 2).
func TestStrandedSharedQoS1BatchOfAStoppedBrokerIsDeliveredByItsSuccessor(t *testing.T) {
	const n = 16
	testHoldNoCertificates(t)
	cid := "mpc-e2e-shared"
	oA := testMQTTDefaultOptionsV5()
	oA.MQTT.AckWait = time.Second
	sA := testMQTTRunServer(t, oA)
	t.Cleanup(func() { testMQTTShutdownServer(sA) })
	oB := testMQTTDefaultOptionsV5()
	oB.MQTT.AckWait = time.Second
	testSetStoreDir(oB, testStoreDir(oA))
	sB := testMQTTRunServer(t, oB)
	t.Cleanup(func() { sB.Shutdown() })
	// A shared group offers only to a connected member, so the member stays connected and the burst
	// arrives while it serves.
	cA, rA := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, props: mqttV5ConnPropsSessionExpiry(300)}, oA.MQTT.Host, oA.MQTT.Port)
	t.Cleanup(func() { cA.Close() })
	testMQTTReadConnAckV5(t, rA)
	testMQTTSubV5(t, cA, rA, 1, []mqttV5SubFilter{{topic: "$share/g/sh/t", opts: 1}})
	sess := testMQTTResidentSession(t, sA, cid)
	held, release := make(chan struct{}), make(chan struct{})
	var once, rel sync.Once
	var stranded atomic.Pointer[[]uint16]
	mqttTestAcquisitionBatchPauseHook.Set(func(s *mqttSession, pis []uint16) {
		if s != sess || len(pis) < 2 {
			return
		}
		once.Do(func() {
			cp := append([]uint16(nil), pis...)
			stranded.Store(&cp)
			close(held)
			<-release
		})
	})
	t.Cleanup(func() { mqttTestAcquisitionBatchPauseHook.Set(nil) })
	t.Cleanup(func() { rel.Do(func() { close(release) }) })
	// The first flush waits until the whole burst is published, so the offers behind it queue and
	// the next flush collects a batch.
	published := make(chan struct{})
	var firstFlush sync.Once
	mqttTestDeliveryFlushHook.Set(func(s *mqttSession, _ int) {
		if s == sess {
			firstFlush.Do(func() {
				select {
				case <-published:
				case <-time.After(10 * time.Second):
				}
			})
		}
	})
	t.Cleanup(func() { mqttTestDeliveryFlushHook.Set(nil) })
	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid + "-pub", cleanStart: true}, oA.MQTT.Host, oA.MQTT.Port)
	t.Cleanup(func() { pc.Close() })
	testMQTTReadConnAckV5(t, pr)
	for i := 0; i < n; i++ {
		testMQTTPubV5Props(t, pc, pr, 1, false, uint16(i+1), "sh/t", []byte{byte('a' + i)}, nil)
	}
	close(published)
	select {
	case <-held:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: A never acquired a multi-participant shared flush")
	}
	pis := *stranded.Load()
	// What A wrote before the held flush is not this test's subject.
	for {
		_, pl, ok := testMQTTReadPacketReady(rA, 300*time.Millisecond)
		if !ok {
			break
		}
		rA.pos += pl
	}
	cB, rB := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, props: mqttV5ConnPropsSessionExpiry(300)}, oB.MQTT.Host, oB.MQTT.Port)
	t.Cleanup(func() { cB.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, rB); !present || rc != 0 {
		t.Fatalf("the takeover on B was not a resume: present %v rc %x", present, rc)
	}
	strandedSet := map[uint16]bool{}
	for _, pi := range pis {
		strandedSet[pi] = true
	}
	deadline := time.Now().Add(60 * time.Second)
	resent := map[uint16]bool{}
	for len(resent) < len(pis) {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of the %d stranded identifiers %v were resent", len(resent), len(pis), pis)
		}
		b, pl, ok := testMQTTReadPacketReady(rB, time.Until(deadline))
		if !ok {
			continue
		}
		if b&mqttPacketMask != mqttPacketPub {
			r := rB
			r.pos += pl
			continue
		}
		_, pi, _ := testBatchParsePublishV5(t, rB, b, pl)
		if strandedSet[pi] && !resent[pi] { // only B's first frame under it is the stranded delivery
			if b&mqttPubFlagDup == 0 {
				t.Errorf("stranded identifier %d was resent without DUP", pi)
			}
			resent[pi] = true
		}
		testMQTTSendPIPacket(mqttPacketPubAck, t, cB, pi)
	}
	rel.Do(func() { close(release) })
	// A's takeover close may still reach the old connection (a DISCONNECT); a PUBLISH may not.
	for {
		b, pl, ok := testMQTTReadPacketReady(rA, time.Second)
		if !ok {
			break
		}
		if b&mqttPacketMask == mqttPacketPub {
			t.Fatal("the stopped broker wrote a PUBLISH on its old connection after it resumed")
		}
		rA.pos += pl
	}
}
