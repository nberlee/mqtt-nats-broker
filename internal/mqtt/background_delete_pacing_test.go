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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// issue #212: background consumer deletes are paced on a real broker. One paced delete per server
// is in flight at a time, the next is issued only the spacing after the previous returned, and each
// background caller does what its goroutine allows when there is no slot: the prompt drive waits,
// the periodic pass hands the root on, the retirement owner defers the copy, the sweeps skip.

// testHoldDeleteAnswers holds every consumer delete's publication in the account's sender until
// the returned release, so its answer cannot arrive.
func testHoldDeleteAnswers(t *testing.T) (release func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	h := func(_ *Server, subject string) {
		if strings.Contains(subject, ".CONSUMER.DELETE.") {
			<-gate
		}
	}
	prev := mqttTestJSSendPublishHookV.Swap(&h)
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(func() {
		release()
		mqttTestJSSendPublishHookV.Store(prev)
	})
	return release
}

// testObserveDeleteRequests records every consumer delete that reaches its request.
func testObserveDeleteRequests(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var names []string
	h := func(_, name string) {
		mu.Lock()
		names = append(names, name)
		mu.Unlock()
	}
	prev := mqttTestConsumerDeleteRequestHookV.Swap(&h)
	t.Cleanup(func() { mqttTestConsumerDeleteRequestHookV.Store(prev) })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), names...)
	}
}

func testCreatePlainConsumer(t *testing.T, jsa *mqttJSA, name string) {
	t.Helper()
	if _, err := jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttStreamName,
		Config: ConsumerConfig{Durable: name, DeliverSubject: mqttSubPrefix + nuid.Next(),
			AckPolicy: AckExplicit, DeliverPolicy: DeliverNew, FilterSubject: mqttStreamSubjectPrefix + "pace." + name}}); err != nil {
		t.Fatalf("creating %q: %v", name, err)
	}
}

// Both halves of the slot's rule across two accounts' assistants on one server: none while one
// awaits its answer, then none until the spacing after its return, whatever it answered; a delete
// that sent nothing starts no interval, and an inherited refusal is returned as itself.
func TestAPacedDeleteWaitsForTheServersSlotAndItsReturn(t *testing.T) {
	const spacing = 300 * time.Millisecond
	t.Cleanup(setMQTTBackgroundDeleteSpacing(spacing))
	e, done := testNewEnv(t, "pace-slot")
	defer done()
	s := e.asm.server()
	a := &e.asm.jsa
	// A SECOND ACCOUNT'S ASSISTANT on the same server: its own core, the server's slot.
	// A wrongly admitted delete through it is really sent (on the first account's queue, under a
	// reply prefix nothing answers), so it fails as a timeout rather than as a refusal.
	b := &mqttJSA{mqttJSACore: &mqttJSACore{c: &client{srv: s}, quitCh: a.quitCh, sendq: a.sendq,
		nuid: nuid.New(), rplyr: mqttJSARepliesPrefix + "second-account.", timeout: time.Second}}
	testCreatePlainConsumer(t, a, "pace-x")

	// In flight: held unanswered past one spacing, short of its timeout.
	release := testHoldDeleteAnswers(t)
	first := make(chan error, 1)
	go func() {
		_, err := a.deleteConsumer(mqttStreamName, "pace-x", false, mqttDeletePaced)
		first <- err
	}()
	checkFor(t, 5*time.Second, time.Millisecond, func() error {
		s.deletePace.mu.Lock()
		defer s.deletePace.mu.Unlock()
		if !s.deletePace.inFlight {
			return errors.New("the first delete has not taken the slot")
		}
		return nil
	})
	time.Sleep(spacing + 100*time.Millisecond)
	if _, err := b.deleteConsumer(mqttStreamName, "pace-y", false, mqttDeletePaced); !isDeletePaced(err) {
		t.Fatalf("another account's paced delete while one awaited its answer returned %v, want refused", err)
	}
	release()
	if err := <-first; err != nil {
		t.Fatalf("the first delete: %v", err)
	}
	// The interval starts at the return.
	if _, err := b.deleteConsumer(mqttStreamName, "pace-y", false, mqttDeletePaced); !isDeletePaced(err) {
		t.Fatalf("a paced delete inside the interval after the return returned %v, want refused", err)
	}
	time.Sleep(spacing + 50*time.Millisecond)

	// An issued delete answered with an error (not found) starts the interval too.
	if _, err := a.deleteConsumer(mqttStreamName, "pace-absent", false, mqttDeletePaced); isDeletePaced(err) ||
		isErrorOtherThan(err, JSConsumerNotFoundErr) || err == nil {
		t.Fatalf("a due paced delete of an absent consumer returned %v, want the store's not-found answer", err)
	}
	if _, err := b.deleteConsumer(mqttStreamName, "pace-y", false, mqttDeletePaced); !isDeletePaced(err) {
		t.Fatalf("a paced delete inside the interval after an error answer returned %v, want refused", err)
	}
	time.Sleep(spacing + 50*time.Millisecond)

	// One that waited out its deadline unanswered starts the interval too.
	release2 := testHoldDeleteAnswers(t)
	if _, err := a.withDeadline(time.Now().Add(200*time.Millisecond)).deleteConsumer(mqttStreamName, "pace-absent",
		false, mqttDeletePaced); err == nil || isDeletePaced(err) || errors.Is(err, errMQTTRequestNotSent) {
		t.Fatalf("a paced delete held past its deadline returned %v, want its timeout", err)
	}
	release2()
	if _, err := b.deleteConsumer(mqttStreamName, "pace-y", false, mqttDeletePaced); !isDeletePaced(err) {
		t.Fatalf("a paced delete inside the interval after a timeout returned %v, want refused", err)
	}
	time.Sleep(spacing + 50*time.Millisecond)

	// A delete an inherited gate refused sent nothing: its own error, and no interval.
	closed := a.withRequestGate(func() bool { return false })
	if _, err := closed.deleteConsumer(mqttStreamName, "pace-absent", false, mqttDeletePaced); isDeletePaced(err) ||
		!errors.Is(err, errMQTTRequestNotSent) {
		t.Fatalf("a paced delete through a closed gate returned %v, want the gate's own refusal", err)
	}
	if _, err := a.deleteConsumer(mqttStreamName, "pace-absent", false, mqttDeletePaced); isDeletePaced(err) {
		t.Fatal("a delete that sent nothing started an interval")
	}
}

// testPacedDiscard tears down a QoS 2 session past PUBREC, so its discarded generation owes two
// paced consumer deletes (the source and the PUBREL consumer), with every recovery caller parked.
func testPacedDiscard(t *testing.T, id string) (*testDiscardFix, func()) {
	t.Helper()
	release := testDiscardParkAll(t)
	f := testDiscardTearDown(t, id, 2, true)
	if f.pubRel == _EMPTY_ || !f.consumerExists(t, mqttStreamName, f.src) ||
		!f.consumerExists(t, mqttOutStreamName, f.pubRel) {
		t.Fatal("fixture: the discarded generation does not hold both consumers")
	}
	return f, release
}

func (f *testDiscardFix) bothRetired(t *testing.T) error {
	if err := f.retired(t, mqttOwnedStreamMsgs, mqttStreamName, f.src); err != nil {
		return err
	}
	return f.retired(t, mqttOwnedStreamOut, mqttOutStreamName, f.pubRel)
}

// testAwaitKickWaiting returns once a visit of the kick of gen waits for a slot, and then completes
// no visit for half a second while still holding its root. The quiet alone does not show the wait: a
// visit that has not reached its delete yet is as quiet.
func testAwaitKickWaiting(t *testing.T, f *testDiscardFix, outcomes *testKickOutcomes) {
	t.Helper()
	last, stable := -1, time.Now()
	deadline := time.Now().Add(30 * time.Second)
	for !outcomes.waited(f.gen) || time.Since(stable) < 500*time.Millisecond {
		if time.Now().After(deadline) {
			t.Fatal("the kick never settled into a wait")
		}
		ch, _, gone := outcomes.get(f.gen)
		if gone != 0 || ch >= mqttRecoveryKickMaxVisits {
			t.Fatalf("with no slot the kick ended (%d charged, %d gone)", ch, gone)
		}
		if ch != last {
			last, stable = ch, time.Now()
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !testKickHolds(f.asm, f.id, f.epoch(), f.gen) {
		t.Fatal("the kick let go of its root while waiting for a slot")
	}
}

// testAwaitKickWoke waits for the signal a test's wake hook gives once a waiting kick got its slot.
func testAwaitKickWoke(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(30 * time.Second):
		t.Fatal("the kick never woke from its wait for a slot")
	}
}

func testKickHolds(as *mqttAccountSessionManager, id, epoch, gen string) bool {
	rk := &as.recoveryKick
	rk.mu.Lock()
	defer rk.mu.Unlock()
	_, held := rk.keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}]
	return held
}

func testCaptureServerLog(t *testing.T, s *Server) *testRecoveryLog {
	t.Helper()
	l := &testRecoveryLog{}
	s.SetLogger(l, true, true)
	return l
}

// The prompt drive WAITS for its slot: a held slot costs it no visits, so pacing alone can never
// exhaust a kick or raise issue #211's warning.
func TestAKickWaitsForItsPacedSlotsWithoutSpendingVisits(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	f, unpark := testPacedDiscard(t, "pace-kick")
	log := testCaptureServerLog(t, f.s)
	outcomes := testRecordKickOutcomes(t, f.id)
	requests := testObserveDeleteRequests(t)
	unhold := holdDeleteSlot(f.s)

	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	// The visits before the first delete are charged as usual; once a visit reaches it, the drive
	// waits, so the count stops. A refuse-and-charge drive would instead run on to its 32.
	testAwaitKickWaiting(t, f, outcomes)
	if n := len(requests()); n != 0 {
		t.Fatalf("%d consumer deletes were issued with no slot", n)
	}
	unhold()
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
	testAwaitKickIdle(t, f.asm, f.id, f.epoch(), f.gen)
	if w := log.warns(testKickIdentity(f.id, f.epoch(), f.gen)); len(w) != 0 {
		t.Fatalf("a kick that waited for its slots warned: %q", w)
	}
}

// A kick's delete that waited re-admits its completion: a foreground announced during the wait
// holds the completion back, and the repeat completes once it clears.
func TestAKickedCleanupReAdmitsItsCompletionAfterWaitingForItsSlot(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	testFastKickBackoff(t)
	f, unpark := testPacedDiscard(t, "pace-readmit")
	outcomes := testRecordKickOutcomes(t, f.id)
	unhold := holdDeleteSlot(f.s)
	woke := make(chan struct{}, 8)
	h := func(id, gen string) {
		if id == f.id && gen == f.gen {
			woke <- struct{}{}
		}
	}
	prev := mqttTestRecoveryDeleteWokeHookV.Swap(&h)
	t.Cleanup(func() { mqttTestRecoveryDeleteWokeHookV.Store(prev) })

	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	testAwaitKickWaiting(t, f, outcomes)
	fg, _ := f.asm.announceForeground(f.id)
	unhold()
	testAwaitKickWoke(t, woke)
	// The first delete is issued after the wait; its completion must not be written while the
	// client is announced.
	src := f.ownership(t, mqttOwnedStreamMsgs, f.src)
	pub := f.ownership(t, mqttOwnedStreamOut, f.pubRel)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if _, refused, _ := outcomes.get(f.gen); refused == 0 {
			return errors.New("no visit was refused yet")
		}
		return nil
	})
	for _, inc := range []string{src.OwnerInc, pub.OwnerInc} {
		if r := f.resource(t, inc); r != nil && r.State == mqttResourceCleanupComplete {
			fg.release()
			t.Fatalf("a cleanup that waited for its slot completed while the client was announced: %+v", r)
		}
	}
	fg.release()
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
}

// After every wake the delete's licence is read again: an authority that cannot be established
// then deletes nothing.
func TestAKickRereadsTheAuthorityAfterWaitingForItsSlot(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	f, unpark := testPacedDiscard(t, "pace-reread")
	requests := testObserveDeleteRequests(t)
	unhold := holdDeleteSlot(f.s)
	var once sync.Once
	gone := make(chan struct{})
	h := func(id, gen string) {
		if id != f.id || gen != f.gen {
			return
		}
		once.Do(func() {
			if load := f.asm.jsa.loadOutboundAuthority(f.id, f.epoch()); load.status != mqttOutboundValid {
				t.Errorf("fixture: the authority reads %v before it is removed", load.status)
			}
			// EVERY revision goes: removing only the last would expose the one before it.
			if err := f.asm.jsa.purgeStream(mqttSessStreamName, mqttOutboundAuthoritySubject(getHash(f.id)), 0, false); err != nil {
				t.Errorf("fixture: removing the authority: %v", err)
			}
			close(gone)
		})
	}
	prev := mqttTestRecoveryDeleteWokeHookV.Swap(&h)
	t.Cleanup(func() { mqttTestRecoveryDeleteWokeHookV.Store(prev) })

	outcomes := testRecordKickOutcomes(t, f.id)
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	testAwaitKickWaiting(t, f, outcomes)
	if n := requests(); len(n) != 0 {
		t.Fatalf("fixture: deletes were issued before the wait: %v", n)
	}
	unhold()
	testAwaitKickWoke(t, gone)
	time.Sleep(time.Second)
	for _, n := range requests() {
		if n == f.src || n == f.pubRel {
			t.Fatalf("consumer %q was deleted after its authority could no longer be read", n)
		}
	}
	if !f.consumerExists(t, mqttStreamName, f.src) && !f.consumerExists(t, mqttOutStreamName, f.pubRel) {
		t.Fatal("both consumers are gone")
	}
}

// Shutdown ends a waiting kick at once, and nothing is issued after it; a delete that landed while
// its answer was lost is completed by the repeat, which classifies it gone.
func TestAShutdownEndsAKickWaitingForItsSlot(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	f, unpark := testPacedDiscard(t, "pace-quit")
	requests := testObserveDeleteRequests(t)
	holdDeleteSlot(f.s) // never released: only shutdown can end the wait
	outcomes := testRecordKickOutcomes(t, f.id)
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	testAwaitKickWaiting(t, f, outcomes)
	start := time.Now()
	testMQTTShutdownServer(f.s)
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("shutdown took %v with a kick waiting for its slot", d)
	}
	if n := requests(); len(n) != 0 {
		t.Fatalf("deletes were issued with no slot, through shutdown: %v", n)
	}
}

func TestAKickCompletesADeleteThatLandedWithoutItsAnswer(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	f, unpark := testPacedDiscard(t, "pace-landed")
	// The source consumer's delete landed, its answer lost: the consumer is gone, nothing recorded.
	if _, err := f.asm.jsa.deleteConsumer(mqttStreamName, f.src, false, mqttDeleteForeground); err != nil {
		t.Fatal(err)
	}
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
	own := f.ownership(t, mqttOwnedStreamMsgs, f.src)
	if r := f.resource(t, own.OwnerInc); r == nil || r.Outcome != mqttCleanupGone {
		t.Fatalf("the repeat did not classify the landed delete gone: %+v", r)
	}
}

// The periodic pass never waits for a slot: it leaves the duty below the cursor, requests prompt
// recovery for a discarding root, and a root visited after it in the same pass is not reported
// paced.
func TestThePeriodicPassHandsAPacedRootToThePromptDrive(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	f, unpark := testPacedDiscard(t, "pace-pass")
	// A SECOND discarded generation in the same directory shard, enrolled after the first, which
	// owes no consumer delete (it has no subscription) and is revisited on every pass: its closure
	// is made unreadable, so each visit ends before deciding anything.
	shard := mqttDirShardFor(getHash(f.id))
	other := _EMPTY_
	for i := 0; other == _EMPTY_; i++ {
		if c := fmt.Sprintf("pace-pass-%d", i); mqttDirShardFor(getHash(c)) == shard {
			other = c
		}
	}
	o := f.s.getOpts()
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: other, cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	otherSess := testMQTTResidentSession(t, f.s, other)
	otherSess.mu.Lock()
	otherGen := otherSess.gen
	otherSess.mu.Unlock()
	c.Close()
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if _, err := f.asm.jsa.loadLastMsgFor(mqttSessStreamName,
			mqttSessStreamSubjectPrefix+f.asm.domainTk+getHash(other)); err == nil {
			return fmt.Errorf("the session record of %q still stands", other)
		}
		return nil
	})
	closed, _, cst := f.asm.jsa.loadGenClosure(other, f.epoch(), otherGen)
	if cst != mqttOutboundValid || closed.RootShard != shard {
		t.Fatalf("fixture: the second generation's closure reads %v (%+v)", cst, closed)
	}
	closure := mqttGenClosureSubject(getHash(other), otherGen)
	cur, err := f.asm.jsa.loadLastMsgFor(mqttSessStreamName, closure)
	if err != nil {
		t.Fatalf("fixture: the second generation's closure: %v", err)
	}
	msg, hdr := mqttFrameBatchWrite(cur.Sequence, []byte(`{"unreadable":"closure"}`), _EMPTY_, 0, false)
	if _, err := f.asm.jsa.storeMsg(closure, hdr, msg); err != nil {
		t.Fatalf("fixture: making the second generation's closure unreadable: %v", err)
	}
	// Its root's sweep is reopened, so every visit reads the unreadable closure and decides nothing,
	// rather than taking the conclusion path.
	r2, r2seq, rerr := f.asm.jsa.loadRecoveryRoot(shard, closed.RootOrd)
	if rerr != nil || r2 == nil {
		t.Fatalf("fixture: the second root does not stand (%v)", rerr)
	}
	r2.Bound = r2.Resume + 8
	body, _ := json.Marshal(r2)
	rmsg, rhdr := mqttFrameBatchWrite(r2seq, body, _EMPTY_, 0, false)
	if _, err := f.asm.jsa.storeMsg(mqttRootSubject(shard, closed.RootOrd), rhdr, rmsg); err != nil {
		t.Fatalf("fixture: reopening the second root's sweep: %v", err)
	}
	log := testCaptureServerLog(t, f.s)
	unhold := holdDeleteSlot(f.s)
	// The teardown's own kick is parked in the set: drop it, so only the pass can put it back.
	rk := &f.asm.recoveryKick
	rk.mu.Lock()
	for k := range rk.keys {
		delete(rk.keys, k)
	}
	rk.queue = nil
	rk.mu.Unlock()

	paced := "waits for a slot (background consumer deletes are paced)"
	never := func() bool { return false }
	// A pass opens 8 of the 64 shards and visits a root once, and the root owes several visits'
	// work before its first delete.
	// Until both roots were visited several times: the first paced visit may also spend the pass's
	// one readiness attempt, which ends the walk before the second root.
	unknown := fmt.Sprintf("%q/%q reads", other, otherGen)
	deadline := time.Now().Add(60 * time.Second)
	for len(log.debugs(paced, fmt.Sprintf("generation %q", f.gen))) < 3 || len(log.debugs(unknown)) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("the passes did not visit both roots repeatedly: second %q, all %q",
				log.debugs(unknown), log.debugs(other))
		}
		start := time.Now()
		f.asm.sweepOutboundRecovery(f.s, never)
		if d := time.Since(start); d > 5*time.Second {
			t.Fatalf("a periodic pass took %v with no slot: it waited", d)
		}
	}
	if d := log.debugs(paced, fmt.Sprintf("client %q", f.id), "prompt recovery requested"); len(d) == 0 {
		t.Fatalf("the paced discarding root was not handed to the prompt drive: %q", log.debugs(paced))
	}
	if !testKickHolds(f.asm, f.id, f.epoch(), f.gen) {
		t.Fatal("the pass did not put the paced root in the kick set")
	}
	// The cleanup the pass could not perform stays outstanding in the root's persisted cursor.
	closedA, _, ast := f.asm.jsa.loadGenClosure(f.id, f.epoch(), f.gen)
	if ast != mqttOutboundValid {
		t.Fatalf("fixture: the paced generation's closure reads %v", ast)
	}
	rootA, _, rerrA := f.asm.jsa.loadRecoveryRoot(closedA.RootShard, closedA.RootOrd)
	if rerrA != nil || rootA == nil {
		t.Fatalf("the paced root: %+v (%v)", rootA, rerrA)
	}
	// The sweep moved past a refused cleanup (Resume beyond its ordinal) and kept it for a
	// revisit (Unresolved at or below it).
	crossed := false
	for _, c := range []struct {
		stream mqttOwnedStream
		js     string
		name   string
	}{{mqttOwnedStreamMsgs, mqttStreamName, f.src}, {mqttOwnedStreamOut, mqttOutStreamName, f.pubRel}} {
		own := f.ownership(t, c.stream, c.name)
		if own == nil {
			continue
		}
		ord, oerr := f.asm.jsa.resourceDutyOrdinal(f.id, f.epoch(), f.gen, own.OwnerInc, mqttDutyCleanup)
		if oerr != nil {
			t.Fatalf("the cleanup ordinal of %q: %v", c.name, oerr)
		}
		if f.consumerExists(t, c.js, c.name) &&
			rootA.Unresolved != 0 && rootA.Unresolved <= ord && ord < rootA.Resume {
			crossed = true
		}
	}
	if !crossed {
		t.Fatalf("no refused cleanup is below the cursor and kept unresolved: %+v", rootA)
	}
	if d := log.debugs(paced, fmt.Sprintf("client %q", other)); len(d) != 0 {
		t.Fatalf("a root that owed no delete was reported paced (a stale flag): %q", d)
	}
	if !f.consumerExists(t, mqttStreamName, f.src) && !f.consumerExists(t, mqttOutStreamName, f.pubRel) {
		t.Fatal("both consumers were deleted with no slot")
	}
	unhold()
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
}

// A live generation's paced cleanup is not kicked: the prompt drive visits only discarding roots.
func TestAPacedLiveRootIsLeftToTheNextPeriodicPass(t *testing.T) {
	e, done := testNewEnv(t, "pace-live")
	defer done()
	log := testCaptureServerLog(t, e.asm.server())
	root := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: "live-gen"}
	e.asm.reportPacedRecoveryVisit(e.asm.server(), root, 1, 1, false)
	rk := &e.asm.recoveryKick
	rk.mu.Lock()
	_, kicked := rk.keys[mqttRecoveryKickKey{id: e.id, epoch: e.epoch, gen: "live-gen"}]
	rk.mu.Unlock()
	if kicked {
		t.Fatal("a live generation's paced root was kicked")
	}
	if d := log.debugs("the next periodic pass owns it", `generation "live-gen"`); len(d) != 1 {
		t.Fatalf("the line must name the next periodic pass as the owner: %q", log.debugs("live-gen"))
	}
}

// The orphan sweep skips a candidate it has no slot for, and a later sweep with one deletes it.
func TestAnOrphanSweepSkipsWhatItHasNoSlotForAndALaterSweepDeletesIt(t *testing.T) {
	e := testNewInflightEnv(t, "pace-sweep")
	cl := testClaimedSourceConsumer(t, e, "pace.sweep")
	if step, err := testStepUntil(t, e.sess, testRetireItem(cl), 10); step != mqttReclaimDone {
		t.Fatalf("the retirement did not finish: %v %v", step, err)
	}
	// A delayed CREATE resurrects the RETIRED name.
	if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttStreamName,
		Config: ConsumerConfig{Durable: cl.name, DeliverSubject: mqttSubPrefix + nuid.Next(),
			AckPolicy: AckExplicit, DeliverPolicy: DeliverNew, FilterSubject: mqttStreamSubjectPrefix + "pace.sweep"}}); err != nil {
		t.Fatalf("the resurrection: %v", err)
	}
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	unhold := holdDeleteSlot(e.s)
	e.asm.sweepOrphanedConsumersBefore(e.s, time.Now().Add(time.Minute))
	if !testConsumerPresent(t, e, cl.name) {
		t.Fatal("the sweep deleted an orphan with no slot")
	}
	unhold()
	e.asm.sweepOrphanedConsumersBefore(e.s, time.Now().Add(time.Minute))
	if testConsumerPresent(t, e, cl.name) {
		t.Fatal("a later sweep with a slot left the resurrected orphan")
	}
}

// The orphaned QoS 2 sweep skips a resurrected PUBREL consumer it has no slot for, and a later pass
// with one deletes it.
func TestTheOrphanPubRelSweepSkipsWhatItHasNoSlotFor(t *testing.T) {
	f, unpark := testPacedDiscard(t, "pace-pubrel")
	ci, err := f.asm.jsa.lookupConsumer(mqttOutStreamName, f.pubRel)
	if err != nil || ci == nil || ci.Config == nil {
		t.Fatalf("fixture: the PUBREL consumer's config: %v", err)
	}
	cfg := *ci.Config
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
	// A delayed CREATE resurrects the RETIRED PUBREL name.
	if _, err := f.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttOutStreamName,
		Config: cfg}); err != nil {
		t.Fatalf("the resurrection: %v", err)
	}
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	unhold := holdDeleteSlot(f.s)
	for range 3 {
		f.asm.sweepOrphanedQoS2State(f.s)
	}
	if !f.consumerExists(t, mqttOutStreamName, f.pubRel) {
		t.Fatal("the sweep deleted an orphaned PUBREL consumer with no slot")
	}
	unhold()
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		f.asm.sweepOrphanedQoS2State(f.s)
		if f.consumerExists(t, mqttOutStreamName, f.pubRel) {
			return errors.New("the resurrected PUBREL consumer still stands")
		}
		return nil
	})
}

// Mixed sources on one broker: the orphaned-consumer sweep and the orphaned QoS 2 sweep, run at
// once and repeatedly, issue their paced deletes one at a time and the spacing apart, and each
// orphan is eventually deleted.
func TestMixedPacedSourcesIssueOneAtATimeTheSpacingApart(t *testing.T) {
	f, unpark := testPacedDiscard(t, "pace-mixed")
	src, err := f.asm.jsa.lookupConsumer(mqttStreamName, f.src)
	if err != nil || src == nil || src.Config == nil {
		t.Fatalf("fixture: the source consumer's config: %v", err)
	}
	pub, err := f.asm.jsa.lookupConsumer(mqttOutStreamName, f.pubRel)
	if err != nil || pub == nil || pub.Config == nil {
		t.Fatalf("fixture: the PUBREL consumer's config: %v", err)
	}
	unpark()
	f.asm.kickRecoveryRoot(f.id, f.epoch(), f.gen)
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error { return f.bothRetired(t) })
	testAwaitKickIdle(t, f.asm, f.id, f.epoch(), f.gen)
	// Both RETIRED names resurrected: one orphan for each sweep.
	for _, c := range []struct {
		stream string
		cfg    ConsumerConfig
	}{{mqttStreamName, *src.Config}, {mqttOutStreamName, *pub.Config}} {
		if _, err := f.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: c.stream, Config: c.cfg}); err != nil {
			t.Fatalf("the resurrection: %v", err)
		}
	}
	const spacing = 300 * time.Millisecond
	t.Cleanup(setMQTTBackgroundDeleteSpacing(spacing))
	var mu sync.Mutex
	var issued []time.Time
	h := func(_, name string) {
		if name == f.src || name == f.pubRel {
			mu.Lock()
			issued = append(issued, time.Now())
			mu.Unlock()
		}
	}
	prev := mqttTestConsumerDeleteRequestHookV.Swap(&h)
	t.Cleanup(func() { mqttTestConsumerDeleteRequestHookV.Store(prev) })

	var wg sync.WaitGroup
	for _, sweep := range []func(){
		func() { f.asm.sweepOrphanedConsumersBefore(f.s, time.Now().Add(time.Minute)) },
		func() { f.asm.sweepOrphanedQoS2State(f.s) },
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				sweep()
				if !f.consumerExists(t, mqttStreamName, f.src) && !f.consumerExists(t, mqttOutStreamName, f.pubRel) {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if f.consumerExists(t, mqttStreamName, f.src) || f.consumerExists(t, mqttOutStreamName, f.pubRel) {
		t.Fatal("the sweeps did not delete both orphans")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(issued) < 2 {
		t.Fatalf("fixture: %d paced deletes were observed, want both orphans' at least", len(issued))
	}
	for i := 1; i < len(issued); i++ {
		if d := issued[i].Sub(issued[i-1]); d < spacing {
			t.Fatalf("paced deletes %d and %d were issued %v apart, under the %v spacing", i-1, i, d, spacing)
		}
	}
}

// The retirement owner defers a copy refused a slot until it is due, and its siblings' progress
// does not step it again meanwhile.
func TestTheRetirementOwnerDefersAPacedCopyWhileItsSiblingsProgress(t *testing.T) {
	prevPoll := mqttDeletePacePendingPoll.Get()
	mqttDeletePacePendingPoll.Set(3 * time.Second) // the deferral, with pacing disabled
	t.Cleanup(func() { mqttDeletePacePendingPoll.Set(prevPoll) })
	e := testNewInflightEnv(t, "pace-owner")
	e.asm.mu.Lock()
	e.asm.sessions[e.sess.id] = e.sess // the owner runs only while its session is resident
	e.asm.mu.Unlock()
	a := testClaimedSourceConsumer(t, e, "pace.owner.a")
	b := testClaimedSourceConsumer(t, e, "pace.owner.b")
	var refuseA atomic.Bool
	refuseA.Store(true)
	del := func(stream, name string) error {
		if name == a.name && refuseA.Load() {
			return errMQTTDeletePaced
		}
		_, err := e.asm.jsa.deleteConsumer(stream, name, false, mqttDeleteForeground)
		return err
	}
	e.sess.testRetiredConsumerDelete.Store(&del)
	var pacedA, stepsB atomic.Int32
	var handB sync.Once
	itB := testRetireItem(b)
	after := func(k mqttRetainedReclaimKey, step mqttReclaimStep, err error) {
		switch k.inc {
		case a.inc:
			if errors.Is(err, errMQTTDeletePaced) {
				pacedA.Add(1)
				// The sibling starts only now, so all its steps run inside A's deferral.
				// Synchronously, from the owner's own goroutine: the sibling is pending before
				// this round decides how long to sleep.
				handB.Do(func() { e.sess.handSourceRetirement(itB) })
			}
		case b.inc:
			stepsB.Add(1)
		}
	}
	e.sess.testReclaimAfterStep.Store(&after)
	e.sess.handSourceRetirement(testRetireItem(a))

	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if testConsumerPresent(t, e, b.name) {
			return errors.New("the sibling is not retired yet")
		}
		return nil
	})
	if n, sb := pacedA.Load(), stepsB.Load(); n != 1 || sb < 2 {
		t.Fatalf("the paced copy was stepped %d time(s) while its sibling took %d steps, want once against at least two", n, sb)
	}
	refuseA.Store(false)
	checkFor(t, 15*time.Second, 50*time.Millisecond, func() error {
		if testConsumerPresent(t, e, a.name) {
			return errors.New("the deferred copy is not retired yet")
		}
		return nil
	})
}

// A copy refused a slot is not stepped again — no store re-read — while a delete still holds the
// slot, however often the owner wakes.
func TestARefusedCopyIsNotSteppedWhileTheSlotStaysBusy(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	e := testNewInflightEnv(t, "pace-busy")
	e.asm.mu.Lock()
	e.asm.sessions[e.sess.id] = e.sess
	e.asm.mu.Unlock()
	a := testClaimedSourceConsumer(t, e, "pace.busy.a")
	var pacedA, afterPaced atomic.Int32
	after := func(k mqttRetainedReclaimKey, _ mqttReclaimStep, err error) {
		if k.inc != a.inc {
			return
		}
		if pacedA.Load() > 0 {
			afterPaced.Add(1)
		}
		if errors.Is(err, errMQTTDeletePaced) {
			pacedA.Add(1)
		}
	}
	e.sess.testReclaimAfterStep.Store(&after)
	unhold := holdDeleteSlot(e.s) // a delete holding the slot, as one in flight does
	e.sess.handSourceRetirement(testRetireItem(a))
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		if pacedA.Load() == 0 {
			return errors.New("the copy has not reached its paced delete")
		}
		return nil
	})
	time.Sleep(time.Second) // fifty polls of a busy slot
	if n := afterPaced.Load(); n != 0 {
		t.Fatalf("the refused copy was stepped %d more time(s) while the slot stayed busy", n)
	}
	unhold()
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if testConsumerPresent(t, e, a.name) {
			return errors.New("the copy is not retired yet")
		}
		return nil
	})
}

// A copy handed to the owner while it sleeps behind a paced copy is not held back by that copy's
// deferral: the owner's own backoff still bounds its sleep.
func TestALateSiblingIsNotHeldBackByAPacedCopy(t *testing.T) {
	prevPoll := mqttDeletePacePendingPoll.Get()
	mqttDeletePacePendingPoll.Set(5 * time.Second)
	t.Cleanup(func() { mqttDeletePacePendingPoll.Set(prevPoll) })
	e := testNewInflightEnv(t, "pace-late")
	e.asm.mu.Lock()
	e.asm.sessions[e.sess.id] = e.sess
	e.asm.mu.Unlock()
	a := testClaimedSourceConsumer(t, e, "pace.late.a")
	b := testClaimedSourceConsumer(t, e, "pace.late.b")
	del := func(stream, name string) error {
		if name == a.name {
			return errMQTTDeletePaced
		}
		_, err := e.asm.jsa.deleteConsumer(stream, name, false, mqttDeleteForeground)
		return err
	}
	e.sess.testRetiredConsumerDelete.Store(&del)
	pacedA := make(chan struct{}, 1)
	firstB := make(chan time.Time, 1)
	after := func(k mqttRetainedReclaimKey, _ mqttReclaimStep, err error) {
		switch {
		case k.inc == a.inc && errors.Is(err, errMQTTDeletePaced):
			select {
			case pacedA <- struct{}{}:
			default:
			}
		case k.inc == b.inc:
			select {
			case firstB <- time.Now():
			default:
			}
		}
	}
	e.sess.testReclaimAfterStep.Store(&after)
	e.sess.handSourceRetirement(testRetireItem(a))
	<-pacedA
	time.Sleep(200 * time.Millisecond) // the owner is asleep behind the deferred copy
	handed := time.Now()
	e.sess.handSourceRetirement(testRetireItem(b))
	select {
	case at := <-firstB:
		if d := at.Sub(handed); d > time.Second {
			t.Fatalf("a sibling handed while the owner slept waited %v for its first step", d)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("a sibling handed while the owner slept was not stepped within the paced copy's deferral")
	}
}
