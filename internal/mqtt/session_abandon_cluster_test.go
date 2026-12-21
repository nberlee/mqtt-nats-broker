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
	"sync"
	"testing"
	"time"
)

// testAwaitAbandoned returns a channel closed when sess's abandonment transition has run.
func testAwaitAbandoned(t *testing.T, sess *mqttSession) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	var once sync.Once
	h := func(s *mqttSession, _ int) {
		if s == sess {
			once.Do(func() { close(done) })
		}
	}
	mqttTestSessionAbandonedV.Store(&h)
	t.Cleanup(func() { mqttTestSessionAbandonedV.Store(nil) })
	return done
}

func testAwaitAbandonFixture(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("fixture: %s did not happen within %v", what, d)
	}
}

// testParkFirstDelivery holds the first delivery callback that reaches its pre-lock seam after the
// call, until the returned release runs; parked is closed once it is held.
func testParkFirstDelivery(t *testing.T) (parked <-chan struct{}, release func()) {
	t.Helper()
	p, r := make(chan struct{}), make(chan struct{})
	var once, freeOnce sync.Once
	pre := func(*subscription) {
		first := false
		once.Do(func() { first = true; close(p) })
		if first {
			<-r
		}
	}
	mqttTestDeliveryPreLockHookV.Store(&pre)
	free := func() { freeOnce.Do(func() { close(r) }) }
	t.Cleanup(func() { mqttTestDeliveryPreLockHookV.Store(nil); free() })
	return p, free
}

// An offer A's delivery callback holds across a takeover by B, decided only after A's session object
// was abandoned, is NAKed by its writer: it reaches B at once, not at AckWait.
func TestAnOfferTheDisplacedBrokerDecidesLateReachesTheSuccessorAtOnce(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "ab-late-offer", "ab/late/offer"
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	abandoned := testAwaitAbandoned(t, testMQTTResidentSession(t, a.s, id))
	parked, release := testParkFirstDelivery(t)
	pc, pr := testHintPublisher(t, a.opts, id)
	testMQTTPubV5Props(t, pc, pr, 2, false, 1, topic, []byte("M"), nil)
	pc.Close()
	testAwaitAbandonFixture(t, parked, 10*time.Second, "the offer reaching A's callback")
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	testAwaitAbandonFixture(t, abandoned, 10*time.Second, "A's abandonment")
	released := time.Now()
	release()
	p := testHintReadFirst(t, rb, topic, "M")
	if el := time.Since(released); el > testHintPrompt {
		t.Fatalf("the late offer reached B %v after its decision: it waited for its AckWait", el)
	}
	testRegisterRestoredComplete(t, cb, rb, p)
}

// Offers withheld on A at its Receive Maximum (markers standing when B takes the session over) are
// released by A's abandonment; with B's interest established first, every message reaches B at once.
func TestOffersWithheldOnTheDisplacedBrokerReachTheSuccessorAtOnce(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "ab-standing", "ab/standing"
	c0, r0, _ := testHintConnect(t, a.opts, id, 10, 0) // the consumer's cap is 10
	testMQTTSubV5(t, c0, r0, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	c0.Close()
	ca, ra, _ := testHintConnect(t, a.opts, id, 2, 0) // the binding's Receive Maximum is 2
	defer ca.Close()
	pc, pr := testHintPublisher(t, a.opts, id)
	payloads := []string{"X1", "X2", "X3", "X4", "X5", "X6"}
	for i, pl := range payloads {
		testMQTTPubV5Props(t, pc, pr, 2, false, uint16(i+1), topic, []byte(pl), nil)
	}
	pc.Close()
	testHintReadFirst(t, ra, topic, "X1")
	testHintReadFirst(t, ra, topic, "X2")
	sa := testMQTTResidentSession(t, a.s, id)
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		sa.mu.Lock()
		defer sa.mu.Unlock()
		if n := len(sa.deferred); n != 4 {
			return fmt.Errorf("%d markers standing on A, want 4", n)
		}
		return nil
	})
	// A's abandonment NAKs wait until B's binding has its interest, so the prompt re-offer is B's.
	gate := make(chan struct{})
	sa.testDrainAtDetach.Store(&mqttDrainAtDetachTestHooks{lateNAK: func(string) { <-gate }})
	defer func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	}()
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	resumed := time.Now()
	testMQTTFlush(t, cb, nil, rb)
	close(gate)
	got := map[string]bool{}
	var order []string
	for len(got) < len(payloads) {
		pt, pl, ready := testMQTTReadPacketReady(rb, testHintPrompt)
		if !ready {
			t.Fatalf("after %v B has %v of %v: the rest waited for AckWait", time.Since(resumed), got, payloads)
		}
		start := rb.pos
		switch pt & mqttPacketMask {
		case mqttPacketPub:
			if _, err := rb.readBytes("topic", false); err != nil {
				t.Fatal(err)
			}
			p, _ := rb.readUint16("pi")
			if _, err := rb.readProperties(mqttPropsContextPubOut); err != nil {
				t.Fatal(err)
			}
			pay := string(rb.buf[rb.pos : start+pl])
			if !got[pay] {
				order = append(order, pay)
			}
			got[pay] = true
			rb.pos = start + pl
			testMQTTSendPIPacket(mqttPacketPubRec, t, cb, p)
		case mqttPacketPubRel:
			p, _ := rb.readUint16("pi")
			rb.pos = start + pl
			testMQTTSendPIPacket(mqttPacketPubComp, t, cb, p)
		default:
			rb.pos = start + pl
		}
	}
	if el := time.Since(resumed); el > 2*testHintPrompt {
		t.Fatalf("B drained the session %v after the resume", el)
	}
	// The abandonment's batch is released in source order, and the restored resends keep theirs
	// (Spec5 4.6); the two come from different brokers, so they may interleave.
	at := map[string]int{}
	for i, pl := range order {
		at[pl] = i
	}
	for _, seq := range [][]string{{"X1", "X2"}, {"X3", "X4", "X5", "X6"}} {
		for i := 1; i < len(seq); i++ {
			if at[seq[i-1]] > at[seq[i]] {
				t.Fatalf("B received %v: %s came before %s", order, seq[i], seq[i-1])
			}
		}
	}
}

// One claim per source bounds every release on an abandoned object: the late writer NAKs an
// unclaimed ordinary source once and records a second decision, which no other reader releases.
func TestAnAbandonedObjectNAKsASourceOnce(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "ab-once", "ab/once"
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	defer ca.Close()
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	sa := testMQTTResidentSession(t, a.s, id)
	dur := testOnlyConsumerDurable(t, sa)
	abandoned := testAwaitAbandoned(t, sa)
	cb, _, _ := testHintConnect(t, b.opts, id, 10, 0)
	defer cb.Close()
	testAwaitAbandonFixture(t, abandoned, 10*time.Second, "A's abandonment")
	sub := &subscription{}
	origin := mqttOriginOf(sub, &client{})
	const sseq = 1 << 40
	reply := "$JS.ACK." + mqttStreamName + "." + dur + ".1.1099511627776.1.1.0"
	sa.mu.Lock()
	first := sa.recordWithheldAttemptLocked(dur, sseq, reply, origin)
	second := sa.recordWithheldAttemptLocked(dur, sseq, reply, origin)
	if sa.deferredFast == nil {
		sa.deferredFast = make(map[mqttDeferredKey]struct{})
	}
	sa.deferredFast[mqttDeferredKey{dur, sseq}] = struct{}{}
	freed := sa.deferredNaksLocked()
	fast := sa.takeFastWithheldLocked(dur)
	_, standing := sa.deferred[mqttDeferredKey{dur, sseq}]
	sa.mu.Unlock()
	if first != mqttWithheldNAKOwed || second != mqttWithheldRecorded {
		t.Fatalf("the writer decided %v then %v, want a NAK owed then a recorded marker", first, second)
	}
	for _, r := range append(freed, fast...) {
		if r == reply {
			t.Fatal("another reader released a source the abandonment already NAKed")
		}
	}
	if !standing {
		t.Fatal("the second decision left no marker")
	}
}

// An ordinary persistent disconnect is not abandonment: the object stays resident, and the resume on
// the same broker reads its markers as before.
func TestAnOrdinaryDisconnectIsNotAbandonment(t *testing.T) {
	br := testHintCluster(t, 1)
	a := br[0]
	const id, topic = "ab-ordinary", "ab/ordinary"
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	sa := testMQTTResidentSession(t, a.s, id)
	testMQTTDisconnect(t, ca, nil)
	ca.Close()
	time.Sleep(300 * time.Millisecond)
	sa.mu.Lock()
	abandoned := sa.abandoned
	sa.mu.Unlock()
	if abandoned {
		t.Fatal("an ordinary disconnect abandoned the session object")
	}
	c2, _, present := testHintConnect(t, a.opts, id, 10, 0)
	defer c2.Close()
	if !present || testMQTTResidentSession(t, a.s, id) != sa {
		t.Fatal("the resume did not find the same resident object")
	}
}
