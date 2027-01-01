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
	"sync"
	"testing"
	"time"
)

// A QoS 1 resend can take longer than AckWait from its licence to its first byte. It is on its way all that
// time: at a Receive Maximum of 1 the QoS 2 one behind it waits for its PUBACK.
func TestQoS2WindowWaitsForAQoS1ResendThatIsBeingWritten(t *testing.T) {
	const ackWait = time.Second
	testOnWindowPairs(t, ackWait, func(t *testing.T, p *testWindowPair) {
		p.publish(1, "first")
		first := p.receiveQoS1("first")
		p.publish(2, "second")
		second := p.receive("second", false)
		p.c.Close()
		opened, write := make(chan struct{}), make(chan struct{})
		var once, letGo sync.Once
		mqttTestFastSectionOpenHook.Set(func(sess *mqttSession, _ uint16) {
			if sess.id == p.id {
				once.Do(func() {
					close(opened)
					<-write
				})
			}
		})
		defer mqttTestFastSectionOpenHook.Set(nil)
		defer letGo.Do(func() { close(write) })
		p.props = mqttV5ConnPropsReceiveMax(1)
		p.connect(p.b, true)
		select {
		case <-opened:
		case <-time.After(10 * time.Second):
			t.Fatal("fixture: the QoS 1 delivery is not sent again")
		}
		p.quiet(2 * ackWait)
		letGo.Do(func() { close(write) })
		p.receiveAgain("first", 1, first)
		p.quiet(2 * ackWait)
		p.answer(mqttPacketPubAck, first)
		p.receiveAgain("second", 2, second)
		p.finish(second)
		p.settled(p.b)
	})
}

const testWindowSharedTopic = testWindowTopic + "-shared"

func (p *testWindowPair) subscribeShared() {
	p.t.Helper()
	filter := "$share/g/" + testWindowSharedTopic
	if codes := testMQTTSubV5(p.t, p.c, p.r, 2, []mqttV5SubFilter{{topic: filter, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		p.t.Fatalf("SUBACK %v, want QoS 2 granted", codes)
	}
}

func (p *testWindowPair) publishShared(qos byte, payload string) {
	p.t.Helper()
	p.sent++
	testMQTTPublish(p.t, p.pc, p.pr, qos, false, false, testWindowSharedTopic, p.sent, []byte(payload))
}

// A shared delivery whose message is gone keeps its identifier and its unit as well, and was not sent on this
// connection either: the resend behind it has the client's one place.
func TestASharedDeliveryWithoutItsMessageTakesNoPlace(t *testing.T) {
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		p.subscribeShared()
		p.publishShared(1, "gone")
		gone := p.receiveQoS1("gone")
		p.publish(2, "behind")
		behind := p.receive("behind", false)
		sa := p.sess(p.a)
		sa.mu.Lock()
		seq := sa.pendingPublish[gone].sseq
		sa.mu.Unlock()
		p.c.Close()
		if err := sa.jsa.deleteMsg(mqttStreamName, seq, true); err != nil {
			t.Fatalf("deleting the message: %v", err)
		}
		p.props = mqttV5ConnPropsReceiveMax(1)
		p.connect(p.b, true)
		p.receiveAgain("behind", 2, behind)
		p.finish(behind)
	})
}

// What a resume sends again from a stored copy goes out before the client's answers are read, so it is not held
// to the Receive Maximum. It counts all the same: nothing else goes until as much of it is answered.
func TestStoredDeliveriesCountForTheResendsBehindThem(t *testing.T) {
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		p.subscribeShared()
		p.publish(2, "first")
		first := p.receive("first", false)
		p.publishShared(2, "stored-1")
		one := p.receive("stored-1", false)
		p.publishShared(2, "stored-2")
		two := p.receive("stored-2", false)
		p.props = mqttV5ConnPropsReceiveMax(1)
		p.move(p.b)
		p.receiveAgain("stored-1", 2, one)
		p.receiveAgain("stored-2", 2, two)
		p.quiet(time.Second)
		p.finish(one)
		p.quiet(time.Second)
		p.finish(two)
		p.receiveAgain("first", 2, first)
		p.finish(first)
	})
}

// testQuotaClient is a client that counts what it has not answered, as Spec5 [4.9] has the sender do.
type testQuotaClient struct {
	p        *testWindowPair
	rmax     int
	open     map[uint16]byte // the PUBLISHes of this connection not answered for good, by QoS
	released map[uint16]bool // those at QoS 2 whose PUBREC was sent
	got      map[string]bool // every payload ever received
	standing uint16          // the identifier of the QoS 2 delivery that is not answered for now, if one stands
}

// read takes one packet if one comes within d.
func (q *testQuotaClient) read(d time.Duration) bool {
	t := q.p.t
	t.Helper()
	b, pl, ok := testMQTTReadPacketReady(q.p.r, d)
	if !ok {
		return false
	}
	switch b & mqttPacketMask {
	case mqttPacketPub:
		flags, _, payload, pi, _ := testMQTTParsePubV5Packet(t, q.p.r, b, pl)
		if _, again := q.open[pi]; again {
			t.Fatalf("%q came twice on one connection, at identifier %d", payload, pi)
		}
		if len(q.open) == q.rmax {
			t.Fatalf("%q came with %d PUBLISHes unanswered, the client's Receive Maximum", payload, q.rmax)
		}
		q.open[pi], q.got[string(payload)] = mqttGetQoS(flags), true
	case mqttPacketPubRel:
		pi, err := q.p.r.readUint16("packet identifier")
		if err != nil {
			t.Fatal(err)
		}
		q.p.answer(mqttPacketPubComp, pi)
		if q.released[pi] { // else it is that of a PUBREC an earlier connection sent
			delete(q.open, pi)
			delete(q.released, pi)
		}
	default:
		t.Fatalf("unexpected packet %x", b)
	}
	return true
}

// answer answers one of the deliveries that wait for it, if there is one.
func (q *testQuotaClient) answer() {
	for pi, qos := range q.open {
		switch {
		case pi == q.standing:
		case qos == 1:
			q.p.answer(mqttPacketPubAck, pi)
			delete(q.open, pi)
			return
		case !q.released[pi]:
			q.p.answer(mqttPacketPubRec, pi)
			q.released[pi] = true
			return
		}
	}
}

// stand has an ordinary QoS 2 delivery stand unanswered on this connection, if none does: its entry is in the
// record the next resume reads, so that connection has a send quota. Publishing one is not enough, a full
// Receive Maximum keeps it out of the window: the client answers what it was sent, one by one, and waits for
// the PUBLISH. What comes meanwhile passes the same checks as at any other time, and a delivery that does not
// come to a client that answers everything is a message that never comes.
func (q *testQuotaClient) stand(publish func() string) {
	t := q.p.t
	t.Helper()
	var payload string
	for end := time.Now().Add(30 * time.Second); q.standing == 0; {
		for pi, qos := range q.open {
			if qos == 2 && !q.released[pi] {
				q.standing = pi
				return
			}
		}
		if payload == _EMPTY_ {
			payload = publish()
		}
		if time.Now().After(end) {
			t.Fatalf("%q did not come in 30 seconds to a client that answered all it was sent", payload)
		}
		if !q.read(50 * time.Millisecond) {
			q.answer()
		}
	}
}

// resume moves the client to a broker with a Receive Maximum. A delivery of the window stands unanswered, so the
// connection has a send quota of its own from the start: without one, nothing holds it to its Receive Maximum.
func (q *testQuotaClient) resume(to testWindowBroker, rmax int) {
	t := q.p.t
	t.Helper()
	q.rmax, q.open, q.released = rmax, map[uint16]byte{}, map[uint16]bool{}
	q.p.props = mqttV5ConnPropsReceiveMax(uint16(rmax))
	q.p.move(to)
	sess := q.p.sess(to)
	sess.mu.Lock()
	quota := sess.c != nil && sess.win != nil && sess.win.cc == sess.c && sess.win.quota != nil
	sess.mu.Unlock()
	if !quota {
		t.Fatal("a connection that resumed with a delivery of the window unanswered has no send quota")
	}
}

// A client that comes back with a QoS 2 delivery of the window unanswered is sent no more PUBLISHes than its
// Receive Maximum on any connection, whatever else it left unanswered, ordinary and shared, and however it sets
// the limit, also while JetStream offers them again at AckWait on its own, and every message comes. The send
// quota holds it to that, and a connection has one when its resume restored an exchange of the window: before
// each move one such delivery stands unanswered here, and after half of the moves it is answered, so that the
// connection goes on with an empty window. A connection without a quota has no such promise
// (docs/CONFORMANCE.md, "A lowered Receive Maximum can see more resends than it allows"): asserted for every
// connection, this failed about one run in ten.
func TestAConnectionThatRestoredAWindowDeliveryIsSentNoMoreThanItsReceiveMaximum(t *testing.T) {
	prevJail := mqttSessJailDur.Get()
	mqttSessJailDur.Set(time.Nanosecond)
	t.Cleanup(func() { mqttSessJailDur.Set(prevJail) })
	const ackWait = time.Second
	testOnWindowPairs(t, ackWait, func(t *testing.T, p *testWindowPair) {
		p.subscribeShared()
		seed := time.Now().UnixNano()
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewSource(seed))
		at := []testWindowBroker{p.a, p.b}
		q := &testQuotaClient{p: p, got: map[string]bool{}, rmax: 65535, open: map[uint16]byte{}, released: map[uint16]bool{}}
		n, full := 0, 0
		publish := func(kind int) string {
			n++
			payload := fmt.Sprint("m", n)
			if kind < 2 {
				p.publish(byte(1+kind), payload)
			} else {
				p.publishShared(1, payload) // one at QoS 2 is sent again from its stored copy, unchecked
			}
			return payload
		}
		standing := func() string { return publish(1) }

		// The lowered limit: a delivery of each kind unanswered, then a Receive Maximum of 1 for longer than two
		// AckWaits, in which JetStream offers each of them again on its own.
		for _, kind := range []int{1, 0, 2, 2} {
			publish(kind)
		}
		for end := time.Now().Add(30 * time.Second); len(q.open) < 4; {
			if !q.read(50*time.Millisecond) && time.Now().After(end) {
				t.Fatalf("fixture: %d of the first 4 deliveries came", len(q.open))
			}
		}
		q.stand(standing)
		q.resume(p.b, 1)
		for end := time.Now().Add(5 * ackWait / 2); time.Now().Before(end); {
			q.read(50 * time.Millisecond)
		}
		if len(q.open) != 1 {
			t.Fatalf("%d PUBLISHes came in two AckWaits at a Receive Maximum of 1 with four deliveries unanswered, want 1", len(q.open))
		}

		for range 14 {
			q.stand(standing)
			q.resume(at[rng.Intn(2)], 1+rng.Intn(4))
			if rng.Intn(2) == 0 {
				q.standing = 0 // answered as any other from here: the window can empty on this connection
			}
			for range rng.Intn(6) {
				publish(rng.Intn(4))
			}
			for end := time.Now().Add(time.Duration(rng.Intn(2500)) * time.Millisecond); time.Now().Before(end); {
				if !q.read(50*time.Millisecond) && rng.Intn(4) == 0 {
					q.answer()
				}
				// By more than the delivery that stands: at a Receive Maximum of 1 that one alone fills it.
				if _, stands := q.open[q.standing]; len(q.open) == q.rmax && (q.rmax > 1 || !stands) {
					full++
				}
			}
		}
		if full == 0 {
			t.Fatal("no connection reached its Receive Maximum by more than the delivery that stands, so the run proves nothing")
		}
		q.standing = 0
		checkFor(t, 60*time.Second, 0, func() error {
			for q.read(100 * time.Millisecond) {
			}
			for range q.open {
				q.answer()
			}
			if len(q.got) != n || len(q.open) != 0 {
				return fmt.Errorf("%d of %d messages came, %d are unanswered", len(q.got), n, len(q.open))
			}
			return nil
		})
	})
}
