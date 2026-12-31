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

// Publish order at the client's Receive Maximum ([MQTT-4.6.0-5], [MQTT-4.6.0-6]), read off the wire:
// a backlog well above the limit is delivered in the order it was published.

package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// testReceiveMaxOrder delivers n messages, spread over subs subscriptions of one client with Receive
// Maximum rmax, and requires per topic publish order, no loss, no duplicate, never more than rmax
// unanswered, and no pause near an AckWait. The messages are published at each of qoss in turn, to
// subscriptions at the highest. batch: the client answers only once rmax are unanswered.
func testReceiveMaxOrder(t *testing.T, r inboundAckBenchRig, qoss []byte, n, rmax, subs int, batch bool) {
	t.Helper()
	granted := slices.Max(qoss)
	id := fmt.Sprintf("rmorder-%d-%d-%v", len(qoss), granted, batch)
	c, mr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id,
		props: append(mqttV5ConnPropsSessionExpiry(3600), mqttV5ConnPropsReceiveMax(uint16(rmax))...)}, r.host, r.port)
	defer c.Close()
	testMQTTReadConnAckV5(t, mr)
	for i := 0; i < subs; i++ {
		testMQTTSubV5(t, c, mr, uint16(i+1), []mqttV5SubFilter{{topic: fmt.Sprintf("%s/t%d", id, i), opts: granted}})
	}
	nc, err := nats.Connect(r.tapURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	var naks atomic.Int64
	if _, err := nc.Subscribe("$JS.ACK.>", func(m *nats.Msg) {
		if bytes.HasPrefix(m.Data, AckNak) {
			naks.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		m := nats.NewMsg(fmt.Sprintf("%s%s.t%d", mqttStreamSubjectPrefix, id, i%subs))
		m.Header.Set(mqttNatsHeader, strconv.Itoa(int(qoss[i%len(qoss)])))
		m.Data = []byte(strconv.Itoa(i))
		if _, err := r.js.PublishMsgAsync(m); err != nil {
			t.Fatal(err)
		}
	}
	// One connection publishes, so the stream stores them in this order.
	const pause = mqttDefaultAckWait / 2
	br := bufio.NewReader(io.MultiReader(bytes.NewReader(mr.buf[mr.pos:]), c))
	next := make([]int, subs) // the next payload due per topic
	for i := range next {
		next[i] = i
	}
	unanswered := 0
	var held []byte
	for got := 0; got < n; {
		_ = c.SetReadDeadline(time.Now().Add(pause))
		b, body, err := inboundAckBenchReadPacket(br)
		if err != nil {
			t.Fatalf("after %d of %d messages, with %d unanswered: %v", got, n, unanswered, err)
		}
		switch b & mqttPacketMask {
		case mqttPacketPub:
			rest := body[2+int(binary.BigEndian.Uint16(body)):]
			k, err := strconv.Atoi(string(rest[3:])) // identifier, empty properties, payload
			if err != nil || b&mqttPubFlagDup != 0 {
				t.Fatalf("PUBLISH %#x with payload %q: %v", b, rest[3:], err)
			}
			if want := next[k%subs]; k != want {
				t.Fatalf("message %d of topic %d arrived when %d was due", k, k%subs, want)
			}
			next[k%subs] += subs
			got++
			unanswered++
			if unanswered > rmax {
				t.Fatalf("%d messages unanswered at Receive Maximum %d", unanswered, rmax)
			}
			answer, qos := byte(mqttPacketPubAck), mqttGetQoS(b&mqttPacketFlagMask)
			if qos == 2 {
				answer = mqttPacketPubRec
			}
			held = append(held, answer, 2, rest[0], rest[1])
			if !batch || len(held) == 4*rmax || got == n {
				for i := 0; i < len(held); i += 4 {
					if held[i] == mqttPacketPubAck {
						unanswered--
					}
				}
				_, err = c.Write(held)
				held = nil
			}
			if err != nil {
				t.Fatal(err)
			}
		case mqttPacketPubRel:
			unanswered--
			if _, err := c.Write([]byte{mqttPacketPubComp, 2, body[0], body[1]}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected packet %#x", b)
		}
	}
	if naks.Load() == 0 {
		t.Fatal("fixture: nothing was withheld, so no order was put to the test")
	}
}

func testReceiveMaxOrderCases(t *testing.T, start func(*testing.T) inboundAckBenchRig, qos2 int) {
	r := start(t)
	t.Run("qos2", func(t *testing.T) { testReceiveMaxOrder(t, r, []byte{2}, qos2, 10, 1, false) })
	// One durable, both routes: the fast path for QoS 1, the register for QoS 2.
	t.Run("qos1 and qos2", func(t *testing.T) { testReceiveMaxOrder(t, r, []byte{1, 2}, qos2, 10, 1, false) })
	// One QoS 1 subscription is offered no more than the limit; three together are offered more.
	t.Run("qos1", func(t *testing.T) { testReceiveMaxOrder(t, r, []byte{1}, 3000, 10, 3, false) })
	t.Run("qos1 answered in batches", func(t *testing.T) { testReceiveMaxOrder(t, r, []byte{1}, 3000, 10, 3, true) })
}

func TestReceiveMaximumKeepsPublishOrder(t *testing.T) {
	testReceiveMaxOrderCases(t, inboundAckBenchStandalone, 60)
}

func TestReceiveMaximumKeepsPublishOrderReplicated(t *testing.T) {
	testSkipUnlessClusterFailover(t)
	testReceiveMaxOrderCases(t, inboundAckBenchR3, 100)
}

// Two messages wait at the Receive Maximum and the first expires there, reaped by the stream: its NAK
// is answered by nothing. The slot the client frees brings the second, not an AckWait later.
func TestAMessageExpiredAtTheReceiveMaximumDelaysNoOther(t *testing.T) {
	rig := newTestFastRig(t, "rmorder-expired", time.Minute)
	sess := rig.sess
	sess.mu.Lock()
	sess.rmax = 1 // below what the consumer was created to offer, as after a resume that lowered it
	sess.mu.Unlock()
	pc, pr := testHintPublisher(t, rig.o, rig.id+"-v5")
	defer pc.Close()
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, "fw/t", []byte("m0"), nil)
	pi := testMQTTCheckPubMsgNoAck(t, rig.c, rig.r, "fw/t", mqttPubQos1, []byte("m0"))
	testMQTTPubV5Props(t, pc, pr, 1, false, 2, "fw/t", []byte("m1"), mqttV5PropsWithExpiry(1))
	testMQTTPubV5Props(t, pc, pr, 1, false, 3, "fw/t", []byte("m2"), nil)
	withheld := func() (keys []uint64) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferred {
			keys = append(keys, k.sseq)
		}
		slices.Sort(keys)
		return keys
	}
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		if n := len(withheld()); n != 2 {
			return fmt.Errorf("%d messages withheld at the cap, want 2", n)
		}
		return nil
	})
	expired := withheld()[0]
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		if _, err := sess.jsa.loadMsg(mqttStreamName, expired); err == nil {
			return fmt.Errorf("the stream still stores message %d", expired)
		}
		return nil
	})
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, pi)
	if _, _, ready := testMQTTReadPacketReady(rig.r, 10*time.Second); !ready {
		t.Fatal("m2 did not arrive within 10 s of the slot the client freed (AckWait is a minute)")
	}
}

// While a dependency of every admission is unreadable, each refusal withholds the offer again. The client
// sends nothing, so only the retry delay paces the repeats; once the dependency is back the messages
// arrive, in order.
func TestARefusedDependencyIsNotRetriedAtRoundTripSpeed(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const id, n = "rmorder-refused", 20
	c, r, _ := testHintConnect(t, o, id, 64, 0)
	defer c.Close()
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "refused/t", opts: 2}})
	nc, js := testRecoveryJS(t, s)
	defer nc.Close()
	own := mqttNameOwnershipSubject(mqttOwnedStreamMsgs, testOnlyConsumerDurable(t, testMQTTResidentSession(t, s, id)))
	rec, err := js.GetLastMsg(mqttSessStreamName, own)
	if err != nil {
		t.Fatalf("fixture: reading the ownership: %v", err)
	}
	if err := js.DeleteMsg(mqttSessStreamName, rec.Sequence); err != nil {
		t.Fatalf("fixture: deleting the ownership: %v", err)
	}
	var naks atomic.Int64
	if _, err := nc.Subscribe("$JS.ACK."+mqttStreamName+".>", func(m *nats.Msg) {
		if bytes.HasPrefix(m.Data, AckNak) {
			naks.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		m := nats.NewMsg(mqttStreamSubjectPrefix + "refused.t")
		m.Header.Set(mqttNatsHeader, "2")
		m.Data = []byte(fmt.Sprintf("m%02d", i))
		if _, err := js.PublishMsg(m); err != nil {
			t.Fatal(err)
		}
	}
	const delays = 3
	time.Sleep(delays * mqttWithheldRetry)
	// One pass per delay asks for all of them once; the offers of the first are still arriving.
	if got := naks.Load(); got == 0 || got > (delays+1)*n {
		t.Fatalf("%d NAKs for %d messages in %d retry delays, want 1 to %d", got, n, delays, (delays+1)*n)
	}
	if _, err := js.Publish(own, rec.Data); err != nil {
		t.Fatalf("fixture: restoring the ownership: %v", err)
	}
	for i := 0; i < n; i++ {
		testHintReadFirst(t, r, "refused/t", fmt.Sprintf("m%02d", i))
	}
}

// An admission whose outcome is unknown keeps its source's place while its continuity record decides
// it: a later source is not allocated ahead of it. The record's end gives the place up or renews it.
func TestAnUndecidedAdmissionKeepsItsPlace(t *testing.T) {
	w := testW5bStandingPopulation(t, "rmorder-continuity")
	e, dur, sseq := w.e, testRealPubRelSrcDur, uint64(testRealPubRelSrcSeq)
	e.sess.mu.Lock()
	pi, _ := e.sess.trackPublish(dur, testInflightAckSubject(dur, sseq+1, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi != 0 {
		t.Fatal("a later source was allocated ahead of one whose admission is undecided")
	}
	w.readFault.Store(false)
	w.resolveFault.Store(false)
	testCustodyKick(e.sess)
	testCustodyEventually(t, "the continuity record decides the first admission", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return len(e.sess.admissionContinuity) == 0
	})
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if hold := e.sess.orderHoldLocked(dur, sseq+1); !hold.naked {
		t.Fatalf("the source NAKed by its continuity record holds a later one as %+v, want on its way back", hold)
	}
}

// The record outlives the place its source had (an AckWait), and starts a new one with its NAK. What the
// session knows of the message's expiry is still there to end that one.
func TestAnUndecidedAdmissionKeepsItsExpiry(t *testing.T) {
	w := testW5bStandingPopulation(t, "rmorder-continuity-expiry")
	e, k := w.e, mqttDeferredKey{testRealPubRelSrcDur, uint64(testRealPubRelSrcSeq)}
	e.sess.mu.Lock()
	e.sess.noteWithheldExpiryLocked(k, 1) // expired long ago
	delete(e.sess.deferredNaked, k)       // the place lapsed
	testCleanWithheldExpiries(e.sess)
	e.sess.mu.Unlock()
	w.readFault.Store(false)
	w.resolveFault.Store(false)
	testCustodyKick(e.sess)
	testCustodyEventually(t, "the continuity record decides the first admission", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return len(e.sess.admissionContinuity) == 0
	})
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if _, naked := e.sess.deferredNaked[k]; !naked {
		t.Fatal("fixture: the record's end started no place")
	}
	if e.sess.earlierWithheldLocked(k.jsDur, k.sseq+1) {
		t.Fatal("a later source waits behind one whose message has expired")
	}
}
