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
	"math/rand"
	"sync/atomic"
	"testing"
	"time"
)

// receiveAgain reads the next packet, the resend of payload at qos under identifier pi.
func (p *testWindowPair) receiveAgain(payload string, qos byte, pi uint16) {
	p.t.Helper()
	flags, _, got, at, _ := testMQTTReadPubV5Packet(p.t, p.r)
	if string(got) != payload || at != pi || mqttGetQoS(flags) != qos || flags&mqttPubFlagDup == 0 {
		p.t.Fatalf("received %q at %d with flags %x, want %q again, at QoS %d under %d", got, at, flags, payload, qos, pi)
	}
}

// A client that resumes gets its unanswered PUBLISHes again in the order they were first sent, whatever
// their QoS ([MQTT-4.4.0-1], [MQTT-4.6.0-1]), and as many at a time as its Receive Maximum allows, which it
// may have lowered: then each answer brings the next one. The QoS 2 ones come from the stream and the QoS 1
// ones from their consumer, at another broker as at the same one.
func TestQoS2WindowResendsBothQualitiesInTheirOrder(t *testing.T) {
	for _, tc := range []struct {
		qos  string // of each delivery left unanswered
		rmax uint16 // of the resumed connection
	}{
		{"21", 10}, {"12", 10}, {"2112", 10}, {"1221", 10},
		{"21", 1}, {"12", 1}, {"2112", 2}, {"1221", 2}, {"1122", 1},
	} {
		for _, same := range []bool{false, true} {
			t.Run(fmt.Sprintf("QoS %s, Receive Maximum %d, same broker %v", tc.qos, tc.rmax, same), func(t *testing.T) {
				testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
					var owed []testResendDelivery
					for i, q := range tc.qos {
						s := testResendDelivery{payload: fmt.Sprintf("m%d", i), qos: byte(q - '0')}
						p.publish(s.qos, s.payload)
						if s.qos == 2 {
							s.pi = p.receive(s.payload, false)
						} else {
							s.pi = p.receiveQoS1(s.payload)
						}
						owed = append(owed, s)
					}
					p.publish(1, "later")
					owed = append(owed, testResendDelivery{payload: "later", qos: 1, pi: p.receiveQoS1("later")})

					p.props = mqttV5ConnPropsReceiveMax(tc.rmax)
					at := p.b
					if same {
						at = p.a
					}
					p.move(at)
					next := func() {
						t.Helper()
						s := owed[0]
						owed = owed[1:]
						p.receiveAgain(s.payload, s.qos, s.pi)
					}
					answer := func(s testResendDelivery) {
						if s.qos == 2 {
							p.finish(s.pi)
						} else {
							p.answer(mqttPacketPubAck, s.pi)
						}
					}
					all := append([]testResendDelivery(nil), owed...)
					for range min(len(all), int(tc.rmax)) {
						next()
					}
					p.quiet(300 * time.Millisecond)
					for _, s := range all {
						answer(s)
						if len(owed) > 0 {
							next()
						}
					}
					p.settled(at)
				})
			})
		}
	}
}

// The messages read ahead are a bound on the memory, not on what a client is sent: one with room for more gets
// all its deliveries again before it answers any.
func TestQoS2WindowResendsMoreThanItReadsAhead(t *testing.T) {
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		pis := make([]uint16, 2*mqttQoS2WinReadAhead+5)
		for i := range pis {
			p.publish(2, fmt.Sprint(i))
			pis[i] = p.receive(fmt.Sprint(i), false)
		}
		p.move(p.b)
		for i, pi := range pis {
			p.receiveAgain(fmt.Sprint(i), 2, pi)
		}
		for _, pi := range pis {
			p.finish(pi)
		}
		p.settled(p.b)
	})
}

// A broker can die after the client's PUBACK was confirmed to JetStream and before the checkpoint says so. Its
// successor then takes the delivery for an unanswered one, and while another subscriber keeps the message and
// an older one holds the consumer's floor, nothing tells that no offer of it will come. The QoS 2 ones behind it
// wait for one AckWait together, also for a QoS 1 one between them, and the places in the Receive Maximum are
// free then too.
func TestQoS2WindowAQoS1ResendThatNeverComesHoldsNothingBackForGood(t *testing.T) {
	const ackWait = 2 * time.Second
	testOnWindowPairs(t, ackWait, func(t *testing.T, p *testWindowPair) {
		p.keepStored()
		p.publish(2, "older")
		older := p.receive("older", false)
		p.publish(1, "lost")
		lostPI := p.receiveQoS1("lost")
		p.publish(2, "behind")
		behind := p.receive("behind", false)
		p.publish(1, "next")
		next := p.receiveQoS1("next")
		p.publish(2, "last")
		last := p.receive("last", false)
		sa := p.sess(p.a)
		testQoS1FastWaitCheckpoint(t, sa, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 2 })
		sa.mu.Lock()
		reply := sa.pendingPublish[lostPI].jsAckSubject
		sa.mu.Unlock()
		p.c.Close()
		if _, err := p.a.s.nrc.Request(reply, []byte(AckAck), 5*time.Second); err != nil {
			t.Fatalf("fixture: acknowledging the QoS 1 message: %v", err)
		}
		p.props = mqttV5ConnPropsReceiveMax(3)
		p.connect(p.b, true)
		start := time.Now()
		p.receiveAgain("older", 2, older)
		p.receiveAgain("behind", 2, behind)
		p.receiveAgain("last", 2, last)
		if took := time.Since(start); took < ackWait-500*time.Millisecond || took > 2*ackWait-500*time.Millisecond {
			t.Fatalf("the later deliveries were sent after %v, want them to wait one AckWait of %v", took, ackWait)
		}
		p.finish(behind)
		p.finish(last)
		p.finish(older) // and with it the consumer's floor passes the one that was lost
		p.receiveAgain("next", 1, next)
		p.answer(mqttPacketPubAck, next)
		p.settled(p.b)
	})
}

// JetStream offers a pending message again at its AckWait, asked or not. A QoS 1 resend that comes that way
// while an earlier QoS 2 one waits for its message is not sent ahead of it, and not forgotten either.
func TestQoS2WindowAQoS1ResendNobodyAskedForKeepsItsPlace(t *testing.T) {
	testOnWindowPairs(t, time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "first")
		first := p.receive("first", false)
		p.publish(1, "second")
		second := p.receiveQoS1("second")
		p.c.Close()
		oc, or := testMQTTConnect(t, &mqttConnInfo{clientID: "win-other", cleanSess: true}, p.b.o.MQTT.Host, p.b.o.MQTT.Port)
		defer oc.Close()
		testMQTTCheckConnAck(t, or, mqttConnAckRCConnectionAccepted, false)
		jsa := testMQTTGetAccountSessionManager(t, p.b.s, "win-other").jsa
		var offered atomic.Int32
		hook := func(sub *subscription, _ string) {
			if sub.client != nil && sub.client.srv == p.b.s {
				offered.Add(1)
			}
		}
		mqttTestDeliveryOfferedHookV.Store(&hook)
		defer mqttTestDeliveryOfferedHookV.Store(nil)
		unanswered := func(subject string, _ []byte) bool {
			return subject == fmt.Sprintf(JSApiMsgGetT, mqttStreamName) && offered.Load() < 2
		}
		jsa.testDropRequest.Store(&unanswered)
		defer jsa.testDropRequest.Store(nil)
		p.connect(p.b, true)
		p.receiveAgain("first", 2, first)
		if offered.Load() < 2 {
			t.Fatal("fixture: no offer came while the message was not read")
		}
		p.receiveAgain("second", 1, second)
		p.answer(mqttPacketPubAck, second)
		p.finish(first)
		p.settled(p.b)
	})
}

// A delivery whose message is gone keeps its identifier and its unit, and the client was not sent it on this
// connection: at a Receive Maximum of 1 the one behind it goes all the same, at either level.
func TestQoS2WindowADeliveryWithoutItsMessageTakesNoPlaceFromTheResends(t *testing.T) {
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("QoS %d behind it", qos), func(t *testing.T) {
			testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
				p.publish(2, "gone")
				gone := p.receive("gone", false)
				p.publish(qos, "behind")
				var behind uint16
				if qos == 1 {
					behind = p.receiveQoS1("behind")
				} else {
					behind = p.receive("behind", false)
				}
				sa := p.sess(p.a)
				var seq uint64
				for _, e := range testStoredWindow(t, sa).E {
					if e.P == gone {
						seq = e.Q
					}
				}
				p.c.Close()
				if err := sa.jsa.deleteMsg(mqttStreamName, seq, true); err != nil {
					t.Fatalf("deleting the message: %v", err)
				}
				p.props = mqttV5ConnPropsReceiveMax(1)
				p.connect(p.b, true)
				p.receiveAgain("behind", qos, behind)
			})
		})
	}
}

// A checkpoint that is behind names a QoS 1 exchange that is over, at an identifier the window has given to
// another delivery since. That entry waits for the identifier. It is no traffic of this connection, so at a
// Receive Maximum of 1 it may not keep back the very deliveries whose end frees it.
func TestQoS2WindowACheckpointEntryThatWaitsForItsIdentifierTakesNoPlace(t *testing.T) {
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "older")
		older := p.receive("older", false)
		p.publish(1, "over")
		over := p.receiveQoS1("over")
		sa := p.sess(p.a)
		var behind *mqttQoS1Checkpoint
		testQoS1FastWaitCheckpoint(t, sa, func(ck *mqttQoS1Checkpoint) bool {
			behind = ck
			return len(ck.E) == 1 && ck.E[0].P == over
		})
		p.answer(mqttPacketPubAck, over)
		testQoS1FastWaitCheckpoint(t, sa, func(ck *mqttQoS1Checkpoint) bool { return len(ck.E) == 0 })
		sa.mu.Lock()
		sa.last_pi, sa.allocatedPI = over-1, over-1 // as after a run through all the identifiers
		idHash, gen := sa.idHash, sa.gen
		sa.mu.Unlock()
		p.publish(2, "same")
		if pi := p.receive("same", false); pi != over {
			t.Fatalf("fixture: the delivery has identifier %d, want %d", pi, over)
		}
		p.c.Close()
		body, err := mqttEncodeQoS1Checkpoint(behind)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sa.jsa.storeMsg(mqttQoS1CheckpointSubject(idHash, gen), 0, body); err != nil {
			t.Fatalf("taking back the checkpoint: %v", err)
		}
		p.props = mqttV5ConnPropsReceiveMax(1)
		p.connect(p.b, true)
		p.receiveAgain("older", 2, older)
		p.finish(older)
		p.receiveAgain("same", 2, over)
		p.finish(over)
		p.settled(p.b)
	})
}

// testResendDelivery is a message a client got under an identifier.
type testResendDelivery struct {
	payload string
	qos     byte
	pi      uint16
}

// Whatever mix of deliveries a client leaves unanswered, at whichever broker it comes back and however it sets its
// Receive Maximum, it gets them again in their order, as many at a time as it allows, each answer bringing the
// next one, and new messages after that.
func TestQoS2WindowResendsInOrderAcrossRandomTakeovers(t *testing.T) {
	prevJail := mqttSessJailDur.Get()
	mqttSessJailDur.Set(time.Nanosecond)
	t.Cleanup(func() { mqttSessJailDur.Set(prevJail) })
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		seed := time.Now().UnixNano()
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewSource(seed))
		at := []testWindowBroker{p.a, p.b}
		var unanswered []testResendDelivery // in the order of their first PUBLISH
		n, resent, where := 0, 0, 0
		for range 60 {
			rmax := []int{1, 2, 3, 8}[rng.Intn(4)]
			p.props, where = mqttV5ConnPropsReceiveMax(uint16(rmax)), rng.Intn(2)
			p.move(at[where])
			owed := unanswered
			var open []testResendDelivery // sent on this connection
			answer := func() {
				i := rng.Intn(len(open))
				d := open[i]
				open = append(open[:i:i], open[i+1:]...)
				if d.qos == 2 {
					p.finish(d.pi)
				} else {
					p.answer(mqttPacketPubAck, d.pi)
				}
			}
			for len(owed) > 0 {
				if len(open) == rmax {
					answer()
				}
				p.receiveAgain(owed[0].payload, owed[0].qos, owed[0].pi)
				open, owed = append(open, owed[0]), owed[1:]
				resent++
			}
			for range rng.Intn(6) {
				if len(open) == rmax {
					answer()
				}
				n++
				d := testResendDelivery{payload: fmt.Sprint("m", n), qos: byte(1 + rng.Intn(2))}
				p.publish(d.qos, d.payload)
				if d.qos == 2 {
					d.pi = p.receive(d.payload, false)
				} else {
					d.pi = p.receiveQoS1(d.payload)
				}
				open = append(open, d)
			}
			for len(open) > 0 && rng.Intn(3) == 0 {
				answer()
			}
			unanswered = open
			testAwaitUnanswered(t, p.sess(at[where]), open)
		}
		if resent < 50 {
			t.Fatalf("only %d deliveries were sent again, so the run proves little", resent)
		}
	})
}

// testAwaitUnanswered waits until the session, and the records another broker would read, know the answers to all
// but these deliveries: an answer on its way is lost with its connection, and counts as none. The checkpoint's
// writer has to be idle first. A count alone also fits the checkpoint from before a delivery that was sent and
// answered since, and the broker that reads the one written in between restores that delivery as unanswered.
func testAwaitUnanswered(t *testing.T, sess *mqttSession, open []testResendDelivery) {
	t.Helper()
	fast := map[uint16]bool{}
	for _, d := range open {
		if d.qos == 1 {
			fast[d.pi] = true
		}
	}
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if got := sess.receiveMaxOccupancyLocked(); got != len(open) {
			return fmt.Errorf("%d deliveries are unanswered, want %d", got, len(open))
		}
		if w := sess.fastCkWriterLocked(); w.dirty || w.covered < w.ended || len(w.inflight) != 0 {
			return fmt.Errorf("a write of the QoS 1 checkpoint is owed or on its way")
		}
		return nil
	})
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		named := 0
		for _, e := range ck.E {
			if fast[e.P] {
				named++
			}
		}
		return named == len(fast) && len(ck.E) == named
	})
}
