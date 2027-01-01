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
	"net"
	"sync"
	"testing"
	"time"
	"weak"
)

// TestARestoredQoS2DeliveryIsRedeliveredAtOnceOnATakeover: a QoS 2 delivery X the client left
// unanswered before PUBREC on broker A is taken over by the same client ID on broker B, whose session
// starts empty and rebuilds X from its QoS 2 window. B must redeliver X at once, under its
// original identifier with DUP, not after the source consumer's AckWait.
func TestARestoredQoS2DeliveryIsRedeliveredAtOnceOnATakeover(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rr-q2-takeover", "rr/q2/takeover"
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	pc, pr := testHintPublisher(t, a.opts, id)
	testMQTTPubV5Props(t, pc, pr, 2, false, 1, topic, []byte("X"), nil)
	pc.Close()
	p := testHintReadFirst(t, ra, topic, "X")
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0) // A's connection is still open: a live takeover
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	testHintReadRedelivery(t, rb, topic, "X", p, time.Now())
}

// testRestoredPath is the record a takeover rebuilds an unanswered delivery from, and what asks for its
// payload: the QoS 2 window for an ordinary QoS 2 delivery, and the in-flight register with its replay hint
// for one of a shared group at QoS 1.
type testRestoredPath struct {
	name, filter string // what goes before the topic in the filter
	qos          byte
}

var (
	testRestoredFromWindow   = testRestoredPath{"QoS 2 window", "", 2}
	testRestoredFromRegister = testRestoredPath{"shared QoS 1 register", "$share/rr/", 1}
	testRestoredPaths        = []testRestoredPath{testRestoredFromWindow, testRestoredFromRegister}
)

// complete answers pi's exchange to its end on c.
func (p testRestoredPath) complete(t *testing.T, c net.Conn, r *mqttReader, pi uint16) {
	t.Helper()
	if p.qos == 2 {
		testRegisterRestoredComplete(t, c, r, pi)
		return
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
}

// testRegisterRestoredDeliverUnanswered subscribes id on a with Receive Maximum rm, publishes payloads
// and reads the first n of them on a without answering, all on path. It returns the connection (still
// open) and the identifiers read, in order.
func testRegisterRestoredDeliverUnanswered(t *testing.T, a *testClusterBroker, path testRestoredPath, id, topic string, rm uint16, n int, payloads ...string) (net.Conn, []uint16) {
	t.Helper()
	ca, ra, _ := testHintConnect(t, a.opts, id, rm, 0)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: path.filter + topic, opts: path.qos}})
	pc, pr := testHintPublisher(t, a.opts, id)
	defer pc.Close()
	for i, pl := range payloads {
		testMQTTPubV5Props(t, pc, pr, path.qos, false, uint16(i+1), topic, []byte(pl), nil)
	}
	var pis []uint16
	for _, pl := range payloads[:n] {
		pis = append(pis, testHintReadFirst(t, ra, topic, pl))
	}
	return ca, pis
}

// testRegisterRestoredComplete answers pi's QoS 2 exchange to its end on c.
func testRegisterRestoredComplete(t *testing.T, c net.Conn, r *mqttReader, pi uint16) {
	t.Helper()
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	ackLayoutReadPubRel(t, r, testHintPrompt, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
}

// Saturated: A holds four unanswered deliveries at its Receive Maximum of 4, with two more behind
// them on the consumer. B restores the four and redelivers them at once under their identifiers with
// DUP; answering each to its end brings the two behind them as first transmissions, all well inside
// the AckWait.
func TestRestoredQoS2DeliveriesAtTheReceiveMaximumAreRedeliveredAtOnceOnATakeover(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rr-q2-saturated", "rr/q2/saturated"
	ca, pis := testRegisterRestoredDeliverUnanswered(t, a, testRestoredFromWindow, id, topic, 4, 4, "X1", "X2", "X3", "X4", "X5", "X6")
	defer ca.Close()
	cb, rb, present := testHintConnect(t, b.opts, id, 4, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	resumed := time.Now()
	for i, pl := range []string{"X1", "X2", "X3", "X4"} {
		testHintReadRedelivery(t, rb, topic, pl, pis[i], resumed)
	}
	// Answer everything to its end; X5 and X6 arrive as the restored exchanges complete.
	for _, p := range pis {
		testMQTTSendPIPacket(mqttPacketPubRec, t, cb, p)
	}
	fresh := map[string]bool{}
	open := len(pis)
	for open > 0 || len(fresh) < 2 {
		pt, pl, ready := testMQTTReadPacketReady(rb, testHintPrompt)
		if !ready {
			t.Fatalf("stalled with %d exchanges open and %d of 2 later deliveries read", open, len(fresh))
		}
		start := rb.pos
		p, err := rb.readUint16("pi")
		switch pt & mqttPacketMask {
		case mqttPacketPubRel:
			if err != nil {
				t.Fatal(err)
			}
			rb.pos = start + pl
			testMQTTSendPIPacket(mqttPacketPubComp, t, cb, p)
			open--
		case mqttPacketPub:
			rb.pos = start
			topicGot, _ := rb.readBytes("topic", false)
			p, _ = rb.readUint16("pi")
			if _, err := rb.readProperties(mqttPropsContextPubOut); err != nil {
				t.Fatal(err)
			}
			payload := string(rb.buf[rb.pos : start+pl])
			rb.pos = start + pl
			if string(topicGot) != topic || (payload != "X5" && payload != "X6") || pt&mqttPubFlagDup != 0 || fresh[payload] {
				t.Fatalf("unexpected PUBLISH %q on %q dup=%v", payload, topicGot, pt&mqttPubFlagDup != 0)
			}
			fresh[payload] = true
			testMQTTSendPIPacket(mqttPacketPubRec, t, cb, p)
			open++
		default:
			t.Fatalf("unexpected packet %x", pt)
		}
	}
	if el := time.Since(resumed); el > 2*testHintPrompt {
		t.Fatalf("the session drained %v after the resume: something waited for its AckWait", el)
	}
}

// Two restored deliveries and a Receive Maximum of 1 on the taking-over binding: the first is
// redelivered at once, the second is not sent while the first holds the only unit, and the first's
// completion brings the second's re-offer at once, not at AckWait.
func TestRestoredDeliveriesReplayWithinTheReceiveMaximum(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	for i, path := range testRestoredPaths {
		t.Run(path.name, func(t *testing.T) {
			id, topic := fmt.Sprintf("rr-rm1-%d", i), fmt.Sprintf("rr/rm1/%d", i)
			ca, pis := testRegisterRestoredDeliverUnanswered(t, a, path, id, topic, 10, 2, "X1", "X2")
			defer ca.Close()
			hints := testRecordRestoredHints(t)
			cb, rb, present := testHintConnect(t, b.opts, id, 1, 0)
			defer cb.Close()
			if !present {
				t.Fatal("fixture: no session on B")
			}
			testHintReadRedelivery(t, rb, topic, "X1", pis[0], time.Now())
			testMQTTExpectNothingFor(t, rb, 1500*time.Millisecond) // X2 never while X1 holds the only unit
			asked := len(hints.all())
			if path == testRestoredFromWindow {
				asked = testWindowFetched(testMQTTResidentSession(t, b.s, id))
			}
			if asked != 1 {
				t.Fatalf("%d deliveries were asked for while the only unit was held, want 1 (hints %v)", asked, hints.all())
			}
			path.complete(t, cb, rb, pis[0])
			testHintReadRedelivery(t, rb, topic, "X2", pis[1], time.Now())
			path.complete(t, cb, rb, pis[1])
		})
	}
}

// testWindowFetched is how many standing exchanges of the window this connection read the message of.
func testWindowFetched(sess *mqttSession) (n int) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, e := range sess.win.t.byPI {
		if e.frame != nil || e.sentOn != nil {
			n++
		}
	}
	return n
}

// The reverse order under one allowance: a register hint X1 ahead of an entry X2 that holds a reply
// of this process. At Receive Maximum 1 the initial replay takes X1 and cuts X2; X2's replay is owed
// and goes when X1 completes, not at AckWait.
func TestAReplayTheAllowanceCutsGoesWhenCapacityReturns(t *testing.T) {
	path := testRestoredFromRegister
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rr-cut", "rr/cut"
	ca, pis := testRegisterRestoredDeliverUnanswered(t, a, path, id, topic, 10, 2, "X1", "X2")
	defer ca.Close()
	// First binding on B: every hint held, so X1 is claimed and never re-offered; X2's register reply
	// is NAKed by hand, standing in for its natural re-offer, so X2 holds a reply of B's process.
	testRecordRestoredHintsHeld(t)
	cb, rb, _ := testHintConnect(t, b.opts, id, 1, 0)
	sb := testMQTTResidentSession(t, b.s, id)
	sb.mu.Lock()
	reply := ""
	if e := sb.pendingPublish[pis[1]]; e != nil {
		reply = e.sourceAckReply
	}
	sb.mu.Unlock()
	if reply == _EMPTY_ {
		t.Fatal("fixture: X2 has no recorded reply on B")
	}
	if err := b.nc.Publish(reply, []byte(AckNak)); err != nil {
		t.Fatal(err)
	}
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		sb.mu.Lock()
		defer sb.mu.Unlock()
		if e := sb.pendingPublish[pis[1]]; e == nil || e.jsAckSubject == _EMPTY_ {
			return fmt.Errorf("X2's re-offer has not reached B")
		}
		return nil
	})
	cb.Close()
	_ = rb
	mqttTestRestoredHintHook.Set(nil)
	cb2, rb2, present := testHintConnect(t, b.opts, id, 1, 0)
	defer cb2.Close()
	if !present {
		t.Fatal("fixture: no session on B's second binding")
	}
	testHintReadRedelivery(t, rb2, topic, "X1", pis[0], time.Now())
	testMQTTExpectNothingFor(t, rb2, 1500*time.Millisecond) // X2 never while X1 holds the only unit
	path.complete(t, cb2, rb2, pis[0])
	testHintReadRedelivery(t, rb2, topic, "X2", pis[1], time.Now())
	path.complete(t, cb2, rb2, pis[1])
}

// A QoS 2 delivery left unanswered across a broker restart (the subscriber sends no DISCONNECT; the
// shutdown cuts its connection) is rebuilt from its window by the cold resume after it, and
// redelivered at once under its identifier with DUP. An in-process test cannot kill the process; the
// cold resume it reaches is the one a crash leaves.
func TestARestoredQoS2DeliveryIsRedeliveredAtOnceAfterARestart(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = testHintAckWait
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "rr-q2-restart", "rr/q2/restart"
	c, r, _ := testHintConnect(t, o, id, 10, 0)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	pc, pr := testHintPublisher(t, o, id)
	testMQTTPubV5Props(t, pc, pr, 2, false, 1, topic, []byte("X"), nil)
	pc.Close()
	p := testHintReadFirst(t, r, topic, "X")
	s = testRestartPreservingStore(t, s, o)
	c2, r2, present := testHintConnect(t, o, id, 10, 0)
	defer c2.Close()
	if !present {
		t.Fatal("fixture: no session after the restart")
	}
	testHintReadRedelivery(t, r2, topic, "X", p, time.Now())
	testRegisterRestoredComplete(t, c2, r2, p)
}

// B restores X1 and X2 at Receive Maximum 1; X1's hint is claimed but its NAK suppressed, so neither
// re-offer comes on that binding. The client reconnects to B at Receive Maximum 2: the new binding
// hints both, and both are redelivered at once.
func TestAnUnclaimedRestoredDeliveryIsHintedByTheNextBinding(t *testing.T) {
	path := testRestoredFromRegister
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rr-rebind", "rr/rebind"
	ca, pis := testRegisterRestoredDeliverUnanswered(t, a, path, id, topic, 10, 2, "X1", "X2")
	defer ca.Close()
	held := testRecordRestoredHintsHeld(t)
	cb, rb, present := testHintConnect(t, b.opts, id, 1, 0)
	if !present {
		t.Fatal("fixture: no session on B")
	}
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if n := held.count(); n != 1 {
			return fmt.Errorf("%d hints claimed on the first binding, want 1", n)
		}
		return nil
	})
	testMQTTExpectNothingFor(t, rb, 1000*time.Millisecond)
	cb.Close()
	mqttTestRestoredHintHook.Set(nil)
	cb2, rb2, present := testHintConnect(t, b.opts, id, 2, 0)
	defer cb2.Close()
	if !present {
		t.Fatal("fixture: no session on B's second binding")
	}
	resumed := time.Now()
	testHintReadRedelivery(t, rb2, topic, "X1", pis[0], resumed)
	testHintReadRedelivery(t, rb2, topic, "X2", pis[1], resumed)
	path.complete(t, cb2, rb2, pis[0])
	path.complete(t, cb2, rb2, pis[1])
}

// The initial replay budgets what it asks for a restored entry together with the replay of an entry
// that has a reply of this process: at Receive Maximum 1, with both charged, exactly the earlier one
// is replayed, and the other follows its completion at once.
func TestTheInitialReplayBudgetsRestoredDeliveriesWithItsOwnReplays(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	for i, path := range testRestoredPaths {
		t.Run(path.name, func(t *testing.T) {
			id, topic := fmt.Sprintf("rr-mixed-%d", i), fmt.Sprintf("rr/mixed/%d", i)
			ca, pis := testRegisterRestoredDeliverUnanswered(t, a, path, id, topic, 10, 2, "X1", "X2")
			defer ca.Close()
			// First binding on B: X1's hint brings its re-offer, so X1 now holds a reply of B's process;
			// X2, cut by the allowance, stays a register hint.
			cb, rb, _ := testHintConnect(t, b.opts, id, 1, 0)
			testHintReadRedelivery(t, rb, topic, "X1", pis[0], time.Now())
			cb.Close()
			cb2, rb2, present := testHintConnect(t, b.opts, id, 1, 0)
			defer cb2.Close()
			if !present {
				t.Fatal("fixture: no session on B's second binding")
			}
			testHintReadRedelivery(t, rb2, topic, "X1", pis[0], time.Now())
			testMQTTExpectNothingFor(t, rb2, 1500*time.Millisecond) // X2 never while X1 holds the only unit
			path.complete(t, cb2, rb2, pis[0])
			testHintReadRedelivery(t, rb2, topic, "X2", pis[1], time.Now())
			path.complete(t, cb2, rb2, pis[1])
		})
	}
}

// A shared QoS 1 delivery (register-backed) left unanswered on A is rebuilt on B by the taking-over
// member; its hint asks the group for the re-offer at once, which reaches B, the only member.
func TestARestoredSharedQoS1DeliveryIsRedeliveredToItsGroupAtOnce(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, filter, topic = "rr-shared", "$share/g/rr/shared", "rr/shared"
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: filter, opts: 1}})
	pc, pr := testHintPublisher(t, a.opts, id)
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, topic, []byte("S"), nil)
	pc.Close()
	p := testHintReadFirst(t, ra, topic, "S")
	if dur, _ := trackedSource(t, testMQTTResidentSession(t, a.s, id), p); !mqttIsSharedDurable(dur) {
		t.Fatalf("fixture: the delivery came from %q, not a shared group durable", dur)
	}
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	testHintReadRedelivery(t, rb, topic, "S", p, time.Now())
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, p)
}

// The same with a second, competing member connected on B: the group's prompt re-offer reaches one
// of the two members at once (Spec5 4.8.2 lets the server pick either), and nothing is lost.
func TestARestoredSharedQoS1DeliveryReachesACompetingGroupAtOnce(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, filter, topic = "rr-shared-x", "$share/g/rr/sharedx", "rr/sharedx"
	cy, ry, _ := testHintConnect(t, b.opts, id+"-y", 10, 0)
	defer cy.Close()
	testMQTTSubV5(t, cy, ry, 1, []mqttV5SubFilter{{topic: filter, opts: 1}})
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: filter, opts: 1}})
	pc, pr := testHintPublisher(t, a.opts, id)
	defer pc.Close()
	// Publish until one lands on the member under test, answering what the other member gets.
	var p uint16
	var payload string
	for i := 1; p == 0 && i <= 20; i++ {
		pl := fmt.Sprintf("S%d", i)
		testMQTTPubV5Props(t, pc, pr, 1, false, uint16(i), topic, []byte(pl), nil)
		if _, got, _, gp, ok := testMQTTTryReadPublishV5(ra, 500*time.Millisecond); ok {
			p, payload = gp, string(got)
			continue
		}
		_, _, _, yp, ok := testMQTTTryReadPublishV5(ry, 2*time.Second)
		if !ok {
			t.Fatalf("fixture: %s reached neither member", pl)
		}
		testMQTTSendPIPacket(mqttPacketPubAck, t, cy, yp)
	}
	if p == 0 {
		t.Fatal("fixture: no delivery reached the member under test")
	}
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	resumed := time.Now()
	type got struct {
		who string
		pi  uint16
	}
	ch := make(chan got, 2)
	go func() {
		if _, pl, _, gp, ok := testMQTTTryReadPublishV5(rb, testHintPrompt); ok && string(pl) == payload {
			ch <- got{"taker", gp}
		}
	}()
	go func() {
		if _, pl, _, gp, ok := testMQTTTryReadPublishV5(ry, testHintPrompt); ok && string(pl) == payload {
			ch <- got{"other", gp}
		}
	}()
	select {
	case g := <-ch:
		if el := time.Since(resumed); el > testHintPrompt {
			t.Fatalf("%s reached the group %v after the resume", payload, el)
		}
		if g.who == "taker" {
			testMQTTSendPIPacket(mqttPacketPubAck, t, cb, g.pi)
			return
		}
		testMQTTSendPIPacket(mqttPacketPubAck, t, cy, g.pi)
		// The other member took it: the taker's restored exchange stays charged, as CONFORMANCE
		// states for a shared delivery another member consumed.
		sb := testMQTTResidentSession(t, b.s, id)
		sb.mu.Lock()
		kept := sb.pendingPublish[p] != nil
		sb.mu.Unlock()
		if !kept {
			t.Fatal("the taker's restored exchange was released when another member took the source")
		}
	case <-time.After(testHintPrompt + time.Second):
		t.Fatalf("%s reached no member within %v: it waited for its AckWait", payload, testHintPrompt)
	}
}

// Eligibility is the install's fact and nobody else's: on B, after the takeover, the restored
// PUBLISH-phase entry of a shared group at QoS 1 is eligible and indexed, a past-PUBREC entry (a
// placeholder the same constructor builds; of a shared group at QoS 2) and a restored retained delivery
// are not; the claim records the binding, so a
// second pass on the same binding selects nothing, and the re-offer the claim brings ends eligibility.
func TestOnlyAnInstalledActingRegisterEntryIsEligibleForAHint(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic, topic2, rtopic = "rr-elig", "rr/elig", "rr/elig/two", "rr/elig/retained"
	pc, pr := testHintPublisher(t, a.opts, id)
	defer pc.Close()
	testMQTTPubV5Props(t, pc, pr, 1, true, 1, rtopic, []byte("R"), nil)
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: rtopic, opts: 1}})
	rp := testHintReadFirst(t, ra, rtopic, "R")
	testMQTTSubV5(t, ca, ra, 2, []mqttV5SubFilter{{topic: "$share/rr/" + topic, opts: 1}, {topic: "$share/rr/" + topic2, opts: 2}})
	testMQTTPubV5Props(t, pc, pr, 1, false, 2, topic, []byte("X1"), nil)
	p1 := testHintReadFirst(t, ra, topic, "X1")
	testMQTTPubV5Props(t, pc, pr, 2, false, 3, topic2, []byte("X2"), nil)
	p2 := testHintReadFirst(t, ra, topic2, "X2")
	testMQTTSendPIPacket(mqttPacketPubRec, t, ca, p2)
	ackLayoutReadPubRel(t, ra, testHintPrompt, p2)
	held := testRecordRestoredHintsHeld(t)
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	sb := testMQTTResidentSession(t, b.s, id)
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if held.count() != 1 {
			return fmt.Errorf("%d hints claimed, want 1", held.count())
		}
		return nil
	})
	sb.mu.Lock()
	e1, rel, ret := sb.pendingPublish[p1], sb.pendingPubRel[p2], sb.pendingPublish[rp]
	_, idx := sb.replayHintPIs[p1]
	claimed := e1 != nil && e1.replayHint.claimedOn == weak.Make(sb.c)
	var again []string
	if sb.c != nil {
		again = sb.takeRestoredHintsLocked()
	}
	sb.mu.Unlock()
	switch {
	case e1 == nil || !e1.replayHint.eligible || !idx:
		t.Fatalf("the restored PUBLISH-phase entry is not eligible and indexed (entry=%v)", e1 != nil)
	case !claimed:
		t.Fatal("the claim did not record the binding")
	case rel == nil || rel.replayHint.eligible:
		t.Fatalf("the past-PUBREC entry is eligible (present=%v)", rel != nil)
	case ret == nil || ret.replayHint.eligible:
		t.Fatalf("the restored retained delivery is eligible (present=%v)", ret != nil)
	case len(again) != 0:
		t.Fatalf("a second pass on the same binding selected %v", again)
	}
	// The retained delivery needs no hint: its replay came on the takeover binding at once.
	testHintReadRedeliveryAnyOrder(t, rb, p2, map[string]uint16{rtopic: rp})
	// Let a NAK through on a new binding: the re-offer it brings ends eligibility for good.
	mqttTestRestoredHintHook.Set(nil)
	cb.Close()
	cb2, rb2, _ := testHintConnect(t, b.opts, id, 10, 0)
	defer cb2.Close()
	testHintReadRedeliveryAnyOrder(t, rb2, p2, map[string]uint16{topic: p1, rtopic: rp})
	sb.mu.Lock()
	ended := sb.pendingPublish[p1] != nil && !sb.pendingPublish[p1].replayHint.eligible
	sb.mu.Unlock()
	if !ended {
		t.Fatal("the re-offer did not end the entry's eligibility")
	}
}

// testRestoredHintsHeld records every claimed hint and suppresses its NAK.
type testRestoredHintsHeld struct {
	mu sync.Mutex
	n  int
}

func (h *testRestoredHintsHeld) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.n
}

func testRecordRestoredHintsHeld(t *testing.T) *testRestoredHintsHeld {
	t.Helper()
	h := &testRestoredHintsHeld{}
	mqttTestRestoredHintHook.Set(func(*mqttSession, string) bool {
		h.mu.Lock()
		h.n++
		h.mu.Unlock()
		return false
	})
	t.Cleanup(func() { mqttTestRestoredHintHook.Set(nil) })
	return h
}

// testHintReadRedeliveryAnyOrder reads one DUP redelivery per topic, each at its identifier, within
// testHintPrompt, in whatever order they come. The PUBREL of rel, an exchange past its PUBREC, may come
// among them.
func testHintReadRedeliveryAnyOrder(t *testing.T, r *mqttReader, rel uint16, want map[string]uint16) {
	t.Helper()
	since := time.Now()
	for len(want) > 0 {
		b, pl, ok := testMQTTReadPacketReady(r, testHintPrompt)
		if !ok || time.Since(since) > testHintPrompt {
			t.Fatalf("redeliveries of %v missing after %v", want, time.Since(since))
		}
		end := r.pos + pl
		if b&mqttPacketMask == mqttPacketPubRel {
			if pi, err := r.readUint16("pi"); err != nil || pi != rel {
				t.Fatalf("a PUBREL of %d (%v), want one of %d or none", pi, err, rel)
			}
			r.pos = end
			continue
		}
		topic, err := r.readBytes("topic", false)
		if err != nil || b&mqttPacketMask != mqttPacketPub || b&mqttPubFlagDup == 0 {
			t.Fatalf("packet %#x on %q (%v), want a PUBLISH with DUP", b, topic, err)
		}
		pi, err := r.readUint16("pi")
		if p, has := want[string(topic)]; err != nil || !has || p != pi {
			t.Fatalf("unexpected PUBLISH on %q at %d (%v)", topic, pi, err)
		}
		r.pos = end
		delete(want, string(topic))
	}
}
