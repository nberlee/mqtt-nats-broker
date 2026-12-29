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
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

// A shared QoS 2 delivery, end to end: the batch that admits it also elects its member and stores its
// message, and everything after that works from what was stored.

func (m *testElectionMember) answer(kind byte, pi uint16) {
	m.rig.t.Helper()
	testMQTTSendPIPacket(kind, m.rig.t, m.c, pi)
}

// complete answers a received PUBLISH to the end of its exchange.
func (m *testElectionMember) complete(pi uint16) {
	m.rig.t.Helper()
	m.answer(mqttPacketPubRec, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, m.rig.t, m.r, pi)
	m.answer(mqttPacketPubComp, pi)
}

// resume closes the member's connection and resumes its session on another broker.
func (rig *testElectionRig) resume(m *testElectionMember) *testElectionMember {
	rig.t.Helper()
	m.c.Close()
	n := &testElectionMember{rig: rig, id: m.id, s: rig.broker()}
	n.connect()
	return n
}

// stored returns what a member's session holds for its exchanges: registers, stored messages.
func (rig *testElectionRig) stored(idHash string) (registers, bodies int) {
	rig.t.Helper()
	jsa := testMQTTGetClient(rig.t, rig.s, rig.group+"-pub").mqtt.asm.jsa
	count := func(filter string) int {
		subs, _, err := jsa.streamSubjects(mqttSessStreamName, filter)
		if err != nil {
			rig.t.Fatalf("listing %q: %v", filter, err)
		}
		return len(subs)
	}
	return count("$MQTT.inflight." + idHash + ".*.*"), count(mqttBodySubject(idHash, "*", "*"))
}

func (rig *testElectionRig) nothingStored(m *testElectionMember) {
	rig.t.Helper()
	rig.until("the ended exchanges leave no register and no stored message", func() bool {
		registers, bodies := rig.stored(getHash(m.id))
		return registers == 0 && bodies == 0
	})
}

// One member receives a shared QoS 2 message, at QoS 2; its exchange completes, the group's copy is
// acknowledged by the election and not by the exchange, and nothing of the exchange is left.
func TestSharedQoS2ExchangeCompletes(t *testing.T) {
	rig := newTestElectionRig(t, "stored-complete", testElectionAckWait)
	a := rig.join("a", 2)
	for i := range 5 {
		rig.publish(fmt.Sprintf("m%d", i))
	}
	var pis []uint16
	for i := range 5 {
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	rig.sourcesGone()
	for seq := uint64(1); seq <= 5; seq++ {
		if o := rig.ownership(seq); o == nil || o.Owner == nil || o.Owner.IDHash != getHash(a.id) {
			t.Fatalf("message %d is owned by %+v", seq, o)
		}
	}
	if registers, bodies := rig.stored(getHash(a.id)); registers != 5 || bodies != 5 {
		t.Fatalf("%d registers and %d messages stand for 5 unfinished exchanges", registers, bodies)
	}
	for _, pi := range pis {
		a.complete(pi)
	}
	rig.nothingStored(a)
	testMQTTExpectNothingFor(t, a.r, 200*time.Millisecond)
}

// A message is one member's for good: not delivered to another when its acknowledgement is lost, and not
// when its member goes away. The member receives it again, marked DUP, when it returns on another
// broker, although the group's copy is gone.
func TestSharedQoS2MessageStaysWithItsMember(t *testing.T) {
	rig := newTestElectionRig(t, "stored-stays", testElectionAckWait)
	var dropped atomic.Int32
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		_, _, shared, _ := mqttSourceAckScope(reply)
		return shared && dropped.Add(1) == 1
	})
	a := rig.join("a", 2)
	rig.publish("m")
	pi := a.receive(2, "m")
	b := rig.join("b", 2)
	a.c.Close()
	rig.sourcesGone()
	if dropped.Load() < 2 {
		t.Fatal("the message was never offered again, so nothing was tested")
	}
	testMQTTExpectNothingFor(t, b.r, time.Second)
	a = rig.resume(a)
	if got := a.receiveAgain("m"); got != pi {
		t.Fatalf("the message came back under identifier %d, want %d", got, pi)
	}
	a.complete(pi)
	rig.nothingStored(a)
	testMQTTExpectNothingFor(t, b.r, 200*time.Millisecond)
}

// receiveAgain reads the member's next PUBLISH, a QoS 2 one marked DUP.
func (m *testElectionMember) receiveAgain(payload string) uint16 {
	m.rig.t.Helper()
	b, pi, _ := testMQTTReadPubV5Raw(m.rig.t, m.r, testElectionTopic, []byte(payload))
	if flags := b & mqttPacketFlagMask; flags != mqttPubQoS2|mqttPubFlagDup {
		m.rig.t.Fatalf("member %s received %q with flags %x, want a QoS 2 PUBLISH marked DUP", m.id, payload, flags)
	}
	return pi
}

// A resume continues every exchange where it stands: the PUBRELs first, in the order their PUBRECs were
// recorded, then the PUBLISHes in the order they were first sent, also where the packet identifiers
// wrapped.
func TestSharedQoS2ResumeKeepsTheOrder(t *testing.T) {
	rig := newTestElectionRig(t, "stored-order", time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	s.mu.Lock()
	s.last_pi = 0xffff - 6
	s.mu.Unlock()
	const n = 8
	var pis []uint16
	for i := range n {
		rig.publish(fmt.Sprintf("m%d", i))
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	if pis[n/2] < pis[n-1] {
		t.Fatalf("fixture: the identifiers of the unanswered messages %v do not wrap", pis[n/2:])
	}
	// PUBRECs in an order of their own: 1, 0, 3, 2.
	recs := []uint16{pis[1], pis[0], pis[3], pis[2]}
	for _, pi := range recs {
		a.answer(mqttPacketPubRec, pi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, a.r, pi)
	}
	a = rig.resume(a)
	for _, pi := range recs {
		testMQTTReadPIPacket(mqttPacketPubRel, t, a.r, pi)
	}
	for i := n / 2; i < n; i++ {
		if got := a.receiveAgain(fmt.Sprintf("m%d", i)); got != pis[i] {
			t.Fatalf("m%d came back under identifier %d, want %d", i, got, pis[i])
		}
	}
	for _, pi := range recs {
		a.answer(mqttPacketPubComp, pi)
	}
	for _, pi := range pis[n/2:] {
		a.complete(pi)
	}
	rig.nothingStored(a)
}

// An UNSUBSCRIBE between the election and the first byte does not end the delivery: no other member
// will ever receive the message.
func TestSharedQoS2SurvivesAnUnsubscribeBeforeItsFirstSend(t *testing.T) {
	rig := newTestElectionRig(t, "stored-unsub", time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	var fail atomic.Bool
	fail.Store(true)
	refused := make(chan struct{})
	var once sync.Once
	hook := func(v mqttRetainedReplayVerdict, reason string) (mqttRetainedReplayVerdict, string) {
		if fail.Load() {
			once.Do(func() { close(refused) })
			return mqttRetainedReplayIndeterminate, "test"
		}
		return v, reason
	}
	s.testRetainedVerdict.Store(&hook)
	rig.publish("m")
	rig.wait(refused, "the first send is refused")
	if codes := testMQTTUnsubV5(t, a.c, a.r, 7, []string{"$share/" + rig.group + "/" + testElectionTopic}); len(codes) != 1 || codes[0] != 0 {
		t.Fatalf("UNSUBACK %v", codes)
	}
	fail.Store(false)
	a.complete(a.receive(2, "m"))
	rig.nothingStored(a)
}

// A PUBLISH whose first send fails is not passed by the ones admitted after it.
func TestSharedQoS2FirstSendsAreNotReordered(t *testing.T) {
	rig := newTestElectionRig(t, "stored-first-sends", time.Minute)
	published := make(chan struct{})
	mqttTestDeliveryOfferHook.Set(func(*subscription, string, *mqttDeliveryCollector) { <-published })
	t.Cleanup(func() { mqttTestDeliveryOfferHook.Set(nil) })
	a := rig.join("a", 2)
	s := a.sess()
	order := &testMQTTGetClient(t, a.s, a.id).mqtt.order
	var calls atomic.Int32
	var failed atomic.Bool
	hook := func(v mqttRetainedReplayVerdict, reason string) (mqttRetainedReplayVerdict, string) {
		calls.Add(1)
		s.mu.Lock()
		behind := len(order.pubs) > 1
		s.mu.Unlock()
		if behind && failed.CompareAndSwap(false, true) {
			return mqttRetainedReplayIndeterminate, "test"
		}
		return v, reason
	}
	s.testRetainedVerdict.Store(&hook)
	const n = 6
	for i := range n {
		rig.publish(fmt.Sprintf("m%d", i))
	}
	close(published)
	var pis []uint16
	for i := range n {
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	if calls.Load() < n+1 {
		t.Fatalf("%d sends were judged for %d messages and one failure", calls.Load(), n)
	}
	for _, pi := range pis {
		a.complete(pi)
	}
	rig.nothingStored(a)
}

// A PUBREL that is queued and cannot be sent holds back the ones queued after it, on a live connection
// and on a resume.
func TestSharedQoS2PubRelsAreNotReordered(t *testing.T) {
	rig := newTestElectionRig(t, "stored-pubrels", time.Minute)
	a := rig.join("a", 2)
	var pis []uint16
	for i := range 3 {
		rig.publish(fmt.Sprintf("m%d", i))
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	order := []uint16{pis[2], pis[0], pis[1]}
	var refusals atomic.Int32
	id := a.id
	arm := func() {
		refusals.Store(0)
		mqttTestRetainedPubRelRefusedHook.Set(func(sess *mqttSession, pi uint16) bool {
			return sess.id == id && pi == order[0] && refusals.Add(1) <= 2
		})
	}
	t.Cleanup(func() { mqttTestRetainedPubRelRefusedHook.Set(nil) })
	inOrder := func(when string) {
		t.Helper()
		for _, pi := range order {
			testMQTTReadPIPacket(mqttPacketPubRel, t, a.r, pi)
		}
		if refusals.Load() < 3 {
			t.Fatalf("%s: the first PUBREL was never refused", when)
		}
	}
	arm()
	for _, pi := range order {
		a.answer(mqttPacketPubRec, pi)
	}
	inOrder("live")
	arm()
	a = rig.resume(a)
	inOrder("on the resume")
	for _, pi := range order {
		a.answer(mqttPacketPubComp, pi)
	}
	rig.nothingStored(a)
}

// testAbandonedPubRec is a self-contained exchange the broker gave up, on a connection that reads its
// abandonment, with a client that still answers it.
type testAbandonedPubRec struct {
	sess      *mqttSession
	pi        uint16
	c         net.Conn
	r         *mqttReader
	reconnect func() (net.Conn, *mqttReader) // to the same broker, so to the same session object
}

// resolver returns the connection that the exchange's background resolver acts for, nil without one.
func (x *testAbandonedPubRec) resolver() *client {
	srv := x.sess.jsa.c.srv
	srv.owedIntentsMu.Lock()
	defer srv.owedIntentsMu.Unlock()
	for key, r := range srv.owedIntents {
		if key.sess == x.sess && key.name.pi == x.pi {
			return r.c
		}
	}
	return nil
}

func (x *testAbandonedPubRec) serving() *client {
	x.sess.mu.Lock()
	defer x.sess.mu.Unlock()
	return x.sess.c
}

// undecided makes every register read of the exchange that resolves a PUBREC fail until the returned
// function is called. The reads of a resume succeed.
func (x *testAbandonedPubRec) undecided() (decide func()) {
	var failing atomic.Bool
	failing.Store(true)
	as := x.sess.asm
	subject := mqttInflightSubject(x.sess.idHash, x.sess.gen, x.pi)
	as.mu.Lock()
	defer as.mu.Unlock()
	as.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		if subj == subject && failing.Load() {
			stack := string(debug.Stack())
			if strings.Contains(stack, ").mqttProcessPublishReceived(") || strings.Contains(stack, "(*mqttIntentResolution).attempt(") {
				return nil, nil, errors.New("test: the register read failed")
			}
		}
		return as.jsa.loadInflightRecord(subj)
	}
	return func() { failing.Store(false) }
}

func testStoredAbandonedPubRec(t *testing.T, group string) (*testElectionRig, *testElectionMember, *testAbandonedPubRec) {
	rig := newTestElectionRig(t, group, time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	rig.publish("m")
	pi := a.receive(2, "m")
	reg, _, err := s.asm.loadInflightRecord(mqttInflightSubject(s.idHash, s.gen, pi))
	if err != nil || reg == nil {
		t.Fatalf("no register at %d: %v", pi, err)
	}
	a.c.Close()
	if err := s.jsa.deleteDeliveryBody(s.idHash, s.gen, reg.Lin); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second resume reads the abandonment the first one stored
		a = rig.resume(a)
		testMQTTExpectNothingFor(t, a.r, 300*time.Millisecond)
	}
	x := &testAbandonedPubRec{sess: a.sess(), pi: pi, c: a.c, r: a.r}
	x.reconnect = func() (net.Conn, *mqttReader) {
		a.connect()
		return a.c, a.r
	}
	return rig, a, x
}

// The resolver of an abandoned exchange's PUBREC installs the PUBREL for its own connection only. When
// the client reconnects to the same session object and answers again, the exchange gets a resolver for
// the new connection: the old one would end without a PUBREL, and nothing else sends it.
func TestAbandonedPubRecResolverFollowsNewConnection(t *testing.T) {
	follows := func(t *testing.T, x *testAbandonedPubRec) {
		decide := x.undecided()
		defer decide()
		until := func(what string, cond func() bool) {
			t.Helper()
			checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
				if !cond() {
					return errors.New(what)
				}
				return nil
			})
		}
		old := x.serving()
		testMQTTSendPIPacket(mqttPacketPubRec, t, x.c, x.pi)
		until("no resolver for the first connection", func() bool { return x.resolver() == old })
		x.c.Close()
		until("the first connection still serves", func() bool { return x.serving() == nil })
		x.c, x.r = x.reconnect()
		now := x.serving()
		if now == nil || now == old {
			t.Fatal("the new connection does not serve the same session object")
		}
		if x.resolver() != old {
			t.Fatal("the first connection's resolver did not outlast it: this test would show nothing")
		}
		testMQTTSendPIPacket(mqttPacketPubRec, t, x.c, x.pi)
		until("no resolver for the new connection", func() bool { return x.resolver() == now })
		decide()
		testMQTTReadPIPacket(mqttPacketPubRel, t, x.r, x.pi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, x.c, x.pi)
		testMQTTFlush(t, x.c, nil, x.r)
	}
	t.Run("stored", func(t *testing.T) {
		rig, a, x := testStoredAbandonedPubRec(t, "stored-late-moved")
		follows(t, x)
		rig.nothingStored(a)
	})
	t.Run("retained", func(t *testing.T) {
		rig := testRetainedAbandonUpExpiring(t, "ret-ab-moved", 2, 60)
		defer rig.done()
		reg, _ := rig.abandoned(t)
		rig.awaitAbandonmentApplied(t, reg)
		follows(t, &testAbandonedPubRec{sess: rig.sess, pi: rig.pi, c: rig.c, r: rig.r,
			reconnect: func() (net.Conn, *mqttReader) {
				rig.c, rig.r = testMQTTConnectV5(t, rig.ci, rig.o.MQTT.Host, rig.o.MQTT.Port)
				if present, rc, _ := testMQTTReadConnAckV5(t, rig.r); rc != mqttConnAckRCConnectionAccepted || !present {
					t.Fatalf("the resume was not accepted: rc=%x present=%v", rc, present)
				}
				return rig.c, rig.r
			}})
	})
}

// An undecided PUBREC holds nothing back: the exchanges answered after it go on, the connection stays,
// and its own PUBREL follows when the read is answered.
func TestAnUndecidedPubRecHoldsNothingBack(t *testing.T) {
	rig, a, x := testStoredAbandonedPubRec(t, "stored-late-open")
	decide := x.undecided()
	defer decide()
	rig.publish("next")
	next := a.receive(2, "next")
	a.answer(mqttPacketPubRec, x.pi)
	rig.until("the PUBREC is undecided", func() bool { return x.resolver() != nil })
	a.complete(next)
	decide()
	testMQTTReadPIPacket(mqttPacketPubRel, t, a.r, x.pi)
	a.answer(mqttPacketPubComp, x.pi)
	rig.nothingStored(a)
}

// Retained copies and stored messages share one order: whichever was admitted first is sent first, though
// its first send fails, and is resent first.
func TestRetainedAndSharedQoS2FirstSendsShareAnOrder(t *testing.T) {
	const retained = "kept"
	for _, sharedFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("shared first %v", sharedFirst), func(t *testing.T) {
			rig := newTestElectionRig(t, fmt.Sprintf("stored-mixed-%v", sharedFirst), time.Minute)
			testMQTTPublish(t, rig.pub, rig.pubR, 2, false, true, retained, 100, []byte("r"))
			a := rig.join("a", 2)
			s := a.sess()
			var refuse atomic.Bool
			refuse.Store(true)
			hook := func(v mqttRetainedReplayVerdict, reason string) (mqttRetainedReplayVerdict, string) {
				if refuse.Load() {
					return mqttRetainedReplayIndeterminate, "test"
				}
				return v, reason
			}
			s.testRetainedVerdict.Store(&hook)
			c := testMQTTGetClient(t, a.s, a.id)
			queued := func(n int) {
				t.Helper()
				rig.until(fmt.Sprintf("%d first sends are queued", n), func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					return len(c.mqtt.order.pubs) == n
				})
			}
			subscribe := func() {
				t.Helper()
				testMQTTSubV5(t, a.c, a.r, 2, []mqttV5SubFilter{{topic: retained, opts: 2}})
			}
			if sharedFirst {
				rig.publish("s")
				queued(1)
				subscribe()
			} else {
				subscribe()
				queued(1)
				rig.publish("s")
			}
			queued(2)
			refuse.Store(false)
			want := []string{"r", "s"}
			if sharedFirst {
				want = []string{"s", "r"}
			}
			read := func(dup byte) (pis []uint16) {
				t.Helper()
				for _, payload := range want {
					b, _, got, pi, _ := testMQTTReadPubV5Packet(t, a.r)
					if string(got) != payload || b&mqttPubFlagDup != dup {
						t.Fatalf("received %q with flags %x, want %q with DUP %x", got, b, payload, dup)
					}
					pis = append(pis, pi)
				}
				return pis
			}
			read(0)
			a = rig.resume(a)
			for _, pi := range read(mqttPubFlagDup) {
				a.complete(pi)
			}
			rig.nothingStored(a)
		})
	}
}

// A stored message that is gone costs its own delivery and nothing else: the exchanges beside it continue
// and new messages arrive.
func TestSharedQoS2ResumeWithoutItsStoredMessage(t *testing.T) {
	rig := newTestElectionRig(t, "stored-missing", time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	for i := range 3 {
		rig.publish(fmt.Sprintf("m%d", i))
	}
	var pis []uint16
	for i := range 3 {
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	reg, _, err := s.asm.loadInflightRecord(mqttInflightSubject(s.idHash, s.gen, pis[1]))
	if err != nil || reg == nil {
		t.Fatalf("no register at %d: %v", pis[1], err)
	}
	a.c.Close()
	if err := s.jsa.deleteDeliveryBody(s.idHash, s.gen, reg.Lin); err != nil {
		t.Fatal(err)
	}
	a = rig.resume(a)
	m0, m2 := a.receiveAgain("m0"), a.receiveAgain("m2")
	a.complete(m0)
	a.complete(m2)
	rig.publish("m3")
	a.complete(a.receive(2, "m3"))
	testMQTTExpectNothingFor(t, a.r, 200*time.Millisecond)
}

// The end of a session ends its deliveries and removes their messages, and the generation is not reported
// finished while one stands.
func TestSharedQoS2SessionEndRemovesTheStoredMessages(t *testing.T) {
	rig := newTestElectionRig(t, "stored-discard", testElectionAckWait)
	a := rig.join("a", 2)
	s := a.sess()
	gen := s.gen
	s.asm.testHoldGenerationRetirement.Store(true)
	rig.publish("m")
	a.receive(2, "m")
	rig.sourcesGone()
	b := rig.join("b", 2)
	b.sess().asm.testHoldGenerationRetirement.Store(true)
	var held atomic.Bool
	held.Store(true)
	var tries atomic.Int32
	mine := "." + getHash(a.id) + "."
	mqttTestBodyDeleteHook.Set(func(subject string) error {
		if held.Load() && strings.Contains(subject, mine) {
			tries.Add(1)
			return errors.New("test: the delete is refused")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestBodyDeleteHook.Set(nil) })
	a.c.Close()
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: a.id, cleanStart: true}, "127.0.0.1", a.s.Addr().(*net.TCPAddr).Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	certified := func() bool {
		cert, err := s.jsa.loadGenCompletionCert(a.id, s.asm.sessStreamEpoch, gen)
		return err == nil && cert != nil
	}
	rig.until("the discard tries to remove the message", func() bool {
		s.asm.sweepOutboundRecovery(a.s, nil)
		return tries.Load() >= 3
	})
	if _, bodies := rig.stored(getHash(a.id)); bodies == 0 || certified() {
		t.Fatalf("with its message still stored (%d) the generation is certified finished: %v", bodies, certified())
	}
	held.Store(false)
	rig.until("the generation finishes", func() bool {
		s.asm.sweepOutboundRecovery(a.s, nil)
		return certified()
	})
	if _, bodies := rig.stored(getHash(a.id)); bodies != 0 {
		t.Fatalf("a finished generation left %d messages", bodies)
	}
	testMQTTExpectNothingFor(t, b.r, time.Second)
}

// A deny of the group's queue alone, taking effect for the session's next connection, ends the delivery:
// the message is not resent, and it goes to nobody else.
func TestSharedQoS2ResumeHonoursAQueueScopedDeny(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	_, srv := authzBrokerWithOpts(t, authzConfSubscribeDeny, o)
	addr := srv.Addr().(*net.TCPAddr)
	connect := func(id, user string) (net.Conn, *mqttReader) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, user: user, pass: "pw",
			props: []byte{mqttPropSessionExpiry, 0, 0, 0x0e, 0x10}}, addr.IP.String(), addr.Port)
		testMQTTReadConnAckV5(t, r)
		t.Cleanup(func() { c.Close() })
		return c, r
	}
	pub, pubR := connect("queue-deny-pub", "alice")
	for _, next := range []string{"alice", "carol"} {
		id := "queue-deny-" + next
		c, r := connect(id, "alice")
		if codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/" + next + "/deny/#", opts: 2}}); codes[0] != 2 {
			t.Fatalf("SUBACK %v, want a grant of QoS 2", codes)
		}
		testMQTTSendPubV5Raw(t, pub, 1, 1, false, "deny/topic", nil, []byte(next))
		testMQTTReadPubAckV5(t, pubR, 1)
		// The published QoS is 1, so this one is a QoS 1 delivery: it proves the subscription serves.
		if b, _, got, pi, _ := testMQTTReadPubV5Packet(t, r); string(got) != next || b&mqttPubFlagQoS != 1<<1 {
			t.Fatalf("received %q with flags %x", got, b)
		} else {
			testMQTTSendPubAck(t, c, pi)
		}
		testMQTTSendPubV5Raw(t, pub, 2, 2, false, "deny/topic", nil, []byte(next+"-2"))
		testMQTTReadPubRecV5(t, pubR, 2)
		testMQTTSendPIPacket(mqttPacketPubRel|0x2, t, pub, 2)
		testMQTTReadPubCompV5(t, pubR, 2)
		if b, _, got, _, _ := testMQTTReadPubV5Packet(t, r); string(got) != next+"-2" || b&mqttPubFlagQoS != 2<<1 {
			t.Fatalf("received %q with flags %x", got, b)
		}
		c.Close()
		_, r = connect(id, next)
		if next == "carol" {
			testMQTTExpectNothingFor(t, r, time.Second)
			continue
		}
		if b, _, got, _, _ := testMQTTReadPubV5Packet(t, r); string(got) != next+"-2" || b&mqttPubFlagDup == 0 {
			t.Fatalf("control: the allowed user was resent %q with flags %x", got, b)
		}
	}
}

// An answer whose transition was not stored leaves the PUBLISH owed, and the message it is resent from
// still stands.
func TestSharedQoS2MessageOutlivesAnUnstoredPubRec(t *testing.T) {
	rig := newTestElectionRig(t, "stored-pubrec", time.Minute)
	a := rig.join("a", 2)
	rig.publish("m")
	pi := a.receive(2, "m")
	as := a.sess().asm
	refused := make(chan struct{})
	var once sync.Once
	as.mu.Lock()
	as.testAckAdvance = func(*mqttAdvanceExchangeAckRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		once.Do(func() { close(refused) })
		return mqttOpOutcome{}, errors.New("test: refused before it was sent")
	}
	as.mu.Unlock()
	a.answer(mqttPacketPubRec, pi)
	rig.wait(refused, "the PUBREC's transition is refused")
	time.Sleep(200 * time.Millisecond)
	a = rig.resume(a)
	if got := a.receiveAgain("m"); got != pi {
		t.Fatalf("the message came back under identifier %d, want %d", got, pi)
	}
	a.complete(pi)
	rig.nothingStored(a)
}

// A stored message whose expiry passed is not sent for the first time, and is sent again when the client
// may already hold it.
func TestSharedQoS2ExpiryEndsOnlyAnUnsentMessage(t *testing.T) {
	for _, sent := range []bool{false, true} {
		t.Run(fmt.Sprintf("sent %v", sent), func(t *testing.T) {
			rig := newTestElectionRig(t, fmt.Sprintf("stored-expiry-%v", sent), time.Minute)
			a := rig.join("a", 2)
			s := a.sess()
			refused := make(chan struct{})
			var once sync.Once
			hook := func(v mqttRetainedReplayVerdict, reason string) (mqttRetainedReplayVerdict, string) {
				if sent {
					return v, reason
				}
				once.Do(func() { close(refused) })
				return mqttRetainedReplayIndeterminate, "test"
			}
			s.testRetainedVerdict.Store(&hook)
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.group + "-pub5", cleanStart: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)
			testMQTTSendPubV5Raw(t, c, 2, 1, false, testElectionTopic, []byte{5, mqttPropMessageExpiry, 0, 0, 0, 2}, []byte("m"))
			testMQTTReadPubRecV5(t, r, 1)
			testMQTTSendPIPacket(mqttPacketPubRel|0x2, t, c, 1)
			testMQTTReadPubCompV5(t, r, 1)
			if sent {
				a.receive(2, "m")
			} else {
				rig.wait(refused, "the first send is refused")
			}
			a.c.Close()
			time.Sleep(2500 * time.Millisecond)
			a = rig.resume(a)
			if sent {
				a.complete(a.receiveAgain("m"))
			}
			rig.nothingStored(a)
			testMQTTExpectNothingFor(t, a.r, 200*time.Millisecond)
		})
	}
}

// A message no framing of which fits the member's Maximum Packet Size is acknowledged for the group and
// never stored, and the ones around it arrive in order.
func TestSharedQoS2OversizeIsNeverStored(t *testing.T) {
	rig := newTestElectionRig(t, "stored-oversize", time.Minute)
	m := &testElectionMember{rig: rig, id: rig.group + "-a", s: rig.broker()}
	m.c, m.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: m.id, props: []byte{mqttPropSessionExpiry, 0, 0, 0x0e, 0x10,
		mqttPropMaxPacketSize, 0, 0, 0, 64}}, "127.0.0.1", m.s.Addr().(*net.TCPAddr).Port)
	defer m.c.Close()
	testMQTTReadConnAckV5(t, m.r)
	testMQTTSubV5(t, m.c, m.r, 1, []mqttV5SubFilter{{topic: "$share/" + rig.group + "/" + testElectionTopic, opts: 2}})
	rig.publish("m1")
	rig.publish(strings.Repeat("x", 100))
	rig.publish("m2")
	first, second := m.receive(2, "m1"), m.receive(2, "m2")
	m.complete(first)
	m.complete(second)
	rig.sourcesGone()
	if o := rig.ownership(2); o != nil {
		t.Fatalf("the message that was never delivered is owned by %+v", o)
	}
	rig.nothingStored(m)
}

// An output token beside a standing unsent marker is a possible send: its holder may still write.
func TestStoredDeliveryUnderAnOutputTokenIsPossiblySent(t *testing.T) {
	rig := newTestElectionRig(t, "stored-token", time.Minute)
	a := rig.join("a", 2)
	s, c := a.sess(), testMQTTGetClient(t, a.s, a.id)
	refused := make(chan struct{})
	var once sync.Once
	hook := func(mqttRetainedReplayVerdict, string) (mqttRetainedReplayVerdict, string) {
		once.Do(func() { close(refused) })
		return mqttRetainedReplayIndeterminate, "test"
	}
	s.testRetainedVerdict.Store(&hook)
	rig.publish("m")
	rig.wait(refused, "the first send is refused")
	s.mu.Lock()
	gen, pi := s.gen, s.last_pi
	s.mu.Unlock()
	subject := mqttInflightSubject(s.idHash, gen, pi)
	classify := func() *mqttRecoveredRetained {
		t.Helper()
		rec, smsg, err := s.asm.loadInflightRecord(subject)
		if err != nil || rec == nil {
			t.Fatalf("no register at %d: %v", pi, err)
		}
		rr, err := s.classifyRecoveredRetained(s.asm, gen, subject, smsg.Sequence, rec)
		if err != nil {
			t.Fatal(err)
		}
		return rr
	}
	if rr := classify(); rr.transmitted || rr.markerSeq == 0 {
		t.Fatalf("control: an unsent delivery reads as possibly sent: %+v", rr)
	}
	s.mu.Lock()
	s.handRetainedHoldToSectionLocked(pi)
	tok, ok := s.beginSendLocked(c, pi, _EMPTY_, 0)
	s.mu.Unlock()
	if !ok || !s.acquirePublishAction(c, pi, &tok) {
		t.Fatal("fixture: the section did not acquire its output")
	}
	defer s.endPublishSend(c, pi, tok, mqttIntentNone, false)
	if rr := classify(); !rr.transmitted || rr.markerSeq == 0 {
		t.Fatalf("a delivery whose output is held reads as never sent: %+v", rr)
	}
}

// The broker's bound is the NATS server's when that is smaller. The largest QoS 2 PUBLISH it accepts can be
// stored for a shared group and arrives; the next byte is refused to the publisher.
func TestTheServerLimitBoundsWhatASharedGroupIsOwed(t *testing.T) {
	const limit = 300 * 1024
	ns := runStartupNATS(t, &natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), MaxPayload: limit})
	s := startupTestServer(t, ns.ClientURL(), "limited", "", "", nil)
	if err := testMQTTStartServer(s); err != nil {
		t.Fatal(err)
	}
	connect := func(id string) (net.Conn, *mqttReader) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, "127.0.0.1", s.Addr().(*net.TCPAddr).Port)
		t.Cleanup(func() { c.Close() })
		testMQTTReadConnAckV5(t, r)
		return c, r
	}
	c, r := connect("limited-member")
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/limited/t", opts: 2}})
	p, pr := connect("limited-publisher")
	largest := []byte(strings.Repeat("x", limit-mqttBodyFormMax(len("t"), 0, 0)))
	testMQTTSendPubV5Raw(t, p, 2, 1, false, "t", nil, append(largest, 'x'))
	if reason, _ := testMQTTReadPubRecV5(t, pr, 1); reason != mqttReasonQuotaExceeded {
		t.Fatalf("a PUBLISH that cannot be stored for a shared group got PUBREC 0x%x, want 0x%x", reason, mqttReasonQuotaExceeded)
	}
	testMQTTPubV5Props(t, p, pr, 2, false, 2, "t", largest, nil)
	if qos, _ := testMQTTReadPublishV5(t, r, "t", largest); qos != 2 {
		t.Fatalf("the group received the message at QoS %d, want 2", qos)
	}
}

// A Will is not checked against max_payload when its CONNECT is accepted. One that cannot be stored with
// its delivery is acknowledged for the group, owned by nobody, and holds up nothing behind it.
func TestSharedQoS2WillThatCannotBeStoredIsDropped(t *testing.T) {
	rig := newTestElectionRig(t, "stored-will", time.Minute)
	rig.o.MaxPayload = 1200
	a := rig.join("a", 2)
	will := strings.Repeat("w", 1000)
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.group + "-will", cleanStart: true,
		will: &mqttWill{topic: []byte(testElectionTopic), message: []byte(will), qos: 2}}, "127.0.0.1", rig.s.Addr().(*net.TCPAddr).Port)
	testMQTTReadConnAckV5(t, r)
	c.Close()
	as := rig.asm()
	rig.until("the Will was offered to the group and acknowledged", func() bool {
		si, err := as.jsa.lookupStream(mqttStreamName)
		return err == nil && si.State.LastSeq >= 1 && si.State.Msgs == 0
	})
	if o := rig.ownership(1); o != nil {
		t.Fatalf("the dropped Will is owned by %+v", o)
	}
	rig.publish("m")
	a.complete(a.receive(2, "m"))
	rig.nothingStored(a)
}

// A callback whose messages exceed what one batch may store admits them in several, in order.
func TestSharedQoS2BatchesAreBoundedInBytes(t *testing.T) {
	rig := newTestElectionRig(t, "stored-bytes", time.Minute)
	published := make(chan struct{})
	mqttTestDeliveryOfferHook.Set(func(*subscription, string, *mqttDeliveryCollector) { <-published })
	t.Cleanup(func() { mqttTestDeliveryOfferHook.Set(nil) })
	a := rig.join("a", 2)
	var mu sync.Mutex
	var most, largest int
	hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		size, bodies := 0, 0
		for _, m := range tr.Extra {
			if strings.Contains(m.subj, "."+mqttBodyClassTk+".") && len(m.body) > 1000 {
				size, bodies = size+len(m.body), bodies+1
			}
		}
		mu.Lock()
		most, largest = max(most, bodies), max(largest, size)
		mu.Unlock()
		return send()
	}
	a.sess().jsa.testTransitionCommit.Store(&hook)
	const n = 7
	payload := func(i int) string { return fmt.Sprint(i) + strings.Repeat("x", 900_000) }
	for i := range n {
		rig.publish(payload(i))
	}
	close(published)
	pis := make([]uint16, n)
	for i := range n {
		pis[i] = a.receive(2, payload(i))
	}
	mu.Lock()
	defer mu.Unlock()
	if most < 2 || largest > mqttStoredBatchMaxBytes {
		t.Fatalf("the largest batch stored %d bytes and the longest %d messages, want several within %d bytes", largest, most, mqttStoredBatchMaxBytes)
	}
}

// A member that is about to send at QoS 0, or to be admitted at QoS 1, and stalls sends nothing once the
// message was elected for another member at QoS 2.
func TestAStalledMemberLosesToAStoredDelivery(t *testing.T) {
	for _, qos := range []byte{0, 1} {
		t.Run(fmt.Sprintf("stalled at QoS %d", qos), func(t *testing.T) {
			rig := newTestElectionRig(t, fmt.Sprintf("stored-stalled-%d", qos), testElectionAckWait)
			reached, release := rig.pauseFirst("qos0")
			a := rig.join("a", qos)
			if qos == 1 {
				reached, release = pauseFirstElection(a.sess().jsa, nil)
			}
			rig.publish("m")
			rig.wait(reached, "the first member is about to be elected")
			b := rig.join("b", 2)
			pi := b.receive(2, "m")
			close(release)
			rig.sourcesGone()
			testMQTTExpectNothingFor(t, a.r, time.Second)
			b.complete(pi)
			rig.nothingStored(b)
		})
	}
}

// pauseFirstElection parks the first admission on jsa, which carries an election: before it is sent, or, when
// landed is set, after it landed and before its sender learns so.
func pauseFirstElection(jsa *mqttJSA, landed chan struct{}) (reached, release chan struct{}) {
	reached, release = make(chan struct{}), make(chan struct{})
	var once sync.Once
	park := func() {
		once.Do(func() {
			close(reached)
			<-release
		})
	}
	if landed == nil {
		before := func(tr *mqttAuthorityTransition) {
			if tr.Attempt.Kind == mqttTransitionAdmitExchange {
				park()
			}
		}
		jsa.testTransitionPresend.Store(&before)
		return reached, release
	}
	after := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		seq, err := send()
		if err == nil && tr.Attempt.Kind == mqttTransitionAdmitExchange {
			park()
		}
		return seq, err
	}
	jsa.testTransitionCommit.Store(&after)
	return reached, release
}

// The election is stored with the delivery: a broker that stalls directly after its batch landed keeps
// the message, although it neither sent nor acknowledged it.
func TestAnElectionAndItsDeliveryAreOneStoredFact(t *testing.T) {
	rig := newTestElectionRig(t, "stored-one-fact", testElectionAckWait)
	a := rig.join("a", 2)
	reached, release := pauseFirstElection(a.sess().jsa, make(chan struct{}))
	rig.publish("m")
	rig.wait(reached, "the batch landed")
	b := rig.join("b", 2)
	rig.sourcesGone()
	testMQTTExpectNothingFor(t, b.r, time.Second)
	close(release)
	a.complete(a.receive(2, "m"))
	rig.nothingStored(a)
	testMQTTExpectNothingFor(t, b.r, 200*time.Millisecond)
}

// Until the batch is stored the message is the group's: a broker that never gets it stored loses the
// message to another member.
func TestSharedQoS2MessageIsTheGroupsUntilItIsStored(t *testing.T) {
	rig := newTestElectionRig(t, "stored-not-yet", testElectionAckWait)
	a := rig.join("a", 2)
	refused := make(chan struct{})
	var once sync.Once
	hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if len(tr.Elections) == 0 {
			return send()
		}
		once.Do(func() { close(refused) })
		return 0, errors.New("test: refused before it was sent")
	}
	a.sess().jsa.testTransitionCommit.Store(&hook)
	rig.publish("m")
	rig.wait(refused, "the admission is refused")
	b := rig.join("b", 2)
	a.c.Close()
	b.complete(b.receive(2, "m"))
	rig.nothingStored(b)
	rig.nothingStored(a)
}

// The order of one publisher's messages is the order they arrive in, while earlier ones are still being
// acknowledged [MQTT-4.6.0-6].
func TestSharedQoS2KeepsThePublishersOrder(t *testing.T) {
	rig := newTestElectionRig(t, "stored-publisher-order", time.Minute)
	a := rig.join("a", 2)
	const n = 24
	go func() {
		for i := range n {
			rig.publish(fmt.Sprintf("m%02d", i))
		}
	}()
	for got := 0; got < n; {
		b, pl, ready := testMQTTReadPacketReady(a.r, 20*time.Second)
		if !ready {
			t.Fatalf("received %d of %d messages", got, n)
		}
		start := a.r.pos
		switch b & mqttPacketMask {
		case mqttPacketPubRel:
			pi, err := a.r.readUint16("packet identifier")
			if err != nil {
				t.Fatal(err)
			}
			a.answer(mqttPacketPubComp, pi)
		case mqttPacketPub:
			if qos := mqttGetQoS(b); qos != 2 || b&mqttPubFlagDup != 0 {
				t.Fatalf("message %d arrived with flags %x", got, b)
			}
			if _, err := a.r.readString("topic"); err != nil {
				t.Fatal(err)
			}
			pi, err := a.r.readUint16("packet identifier")
			if err != nil {
				t.Fatal(err)
			}
			if payload, want := string(a.r.buf[start+pl-3:start+pl]), fmt.Sprintf("m%02d", got); payload != want {
				t.Fatalf("message %d is %q, want %q", got, payload, want)
			}
			a.answer(mqttPacketPubRec, pi)
			got++
		default:
			t.Fatalf("unexpected packet %x", b)
		}
		a.r.pos = start + pl
	}
}

// One message for two groups is elected and stored for each.
func TestSharedQoS2GroupsAreIndependent(t *testing.T) {
	rig := newTestElectionRig(t, "stored-groups", time.Minute)
	a := rig.join("a", 2)
	b := &testElectionMember{rig: rig, id: rig.group + "-b", s: rig.broker()}
	b.connect()
	testMQTTSubV5(t, b.c, b.r, 1, []mqttV5SubFilter{{topic: "$share/other/" + testElectionTopic, opts: 2}})
	rig.publish("m")
	for _, m := range []*testElectionMember{a, b} {
		m.complete(m.receive(2, "m"))
		rig.nothingStored(m)
	}
}

// A message abandoned because its stored copy was lost is settled for the client too: its late PUBREC is
// answered by whichever broker holds the session by then.
func TestALatePubRecOfALostMessageIsAnswered(t *testing.T) {
	rig := newTestElectionRig(t, "stored-late-pubrec", time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	rig.publish("m")
	pi := a.receive(2, "m")
	reg, _, err := s.asm.loadInflightRecord(mqttInflightSubject(s.idHash, s.gen, pi))
	if err != nil || reg == nil {
		t.Fatalf("no register at %d: %v", pi, err)
	}
	a.c.Close()
	if err := s.jsa.deleteDeliveryBody(s.idHash, s.gen, reg.Lin); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second resume reads the abandonment the first one stored
		a = rig.resume(a)
		testMQTTExpectNothingFor(t, a.r, 300*time.Millisecond)
	}
	a.complete(pi)
	rig.publish("next")
	a.complete(a.receive(2, "next"))
	rig.nothingStored(a)
}

// An admission whose outcome nothing can tell may have landed, so it ends the connection, and the resume
// delivers what the store holds.
func TestAnUnresolvedElectionEndsTheConnection(t *testing.T) {
	rig := newTestElectionRig(t, "stored-unresolved", testElectionAckWait)
	a := rig.join("a", 2)
	s := a.sess()
	hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		seq, err := send()
		if err == nil && len(tr.Elections) > 0 {
			err = errors.New("test: the acknowledgement was lost")
		}
		return seq, err
	}
	s.jsa.testTransitionCommit.Store(&hook)
	s.asm.mu.Lock()
	s.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		return mqttTransitionUnresolved, true
	}
	s.asm.mu.Unlock()
	c := testMQTTGetClient(t, a.s, a.id)
	rig.publish("m")
	rig.until("the connection ends", c.isClosed)
	a = rig.resume(a)
	b, _, payload, pi, _ := testMQTTReadPubV5Packet(t, a.r)
	if string(payload) != "m" || mqttGetQoS(b) != 2 {
		t.Fatalf("the resume delivered %q with flags %x", payload, b)
	}
	a.complete(pi)
	rig.sourcesGone()
	rig.nothingStored(a)
	testMQTTExpectNothingFor(t, a.r, 200*time.Millisecond)
}

// A delivery whose identifier is taken by a register the session does not know is offered again and
// takes another.
func TestSharedQoS2PassesAnOccupiedIdentifier(t *testing.T) {
	rig := newTestElectionRig(t, "stored-occupied", testElectionAckWait)
	a := rig.join("a", 2)
	s := a.sess()
	rig.publish("first")
	pi := a.receive(2, "first")
	reg, _, err := s.asm.loadInflightRecord(mqttInflightSubject(s.idHash, s.gen, pi))
	if err != nil || reg == nil {
		t.Fatalf("no register at %d: %v", pi, err)
	}
	other := *reg
	other.PI, other.Nonce = pi+1, mqttNewInflightNonce()
	other.Lin = other.Nonce
	body, err := json.Marshal(&other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.jsa.storeMsg(mqttInflightSubject(s.idHash, s.gen, pi+1), 0, body); err != nil {
		t.Fatal(err)
	}
	rig.publish("second")
	next := a.receive(2, "second")
	if next == pi+1 {
		t.Fatalf("the message took the occupied identifier %d", next)
	}
	a.complete(pi)
	a.complete(next)
	rig.sourcesGone()
}

// A session ended by a CONNECT on another broker leaves no stored message.
func TestAnotherBrokerRemovesTheStoredMessages(t *testing.T) {
	rig := newTestElectionRig(t, "stored-elsewhere", time.Minute)
	a := rig.join("a", 2)
	rig.publish("m")
	a.receive(2, "m")
	a.leave()
	rig.until("the message is removed", func() bool {
		rig.asm().sweepOutboundRecovery(rig.s, nil)
		_, bodies := rig.stored(getHash(a.id))
		return bodies == 0
	})
}
