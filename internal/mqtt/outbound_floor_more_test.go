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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// T12. NO EXCHANGE ENUMERATION REACHES THE PAGED SUBJECT WALK (M6). streamSubjectsComplete is
// sound only over filters whose records are never deleted; since issue #114 exchange records are
// deleted behind the floor, so no production call may pass it the exchange walk filter, directly
// or through a variable.
func TestNoExchangeFilterReachesThePagedSubjectWalk(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	walks := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, rerr := os.ReadFile(name)
		if rerr != nil {
			t.Fatal(rerr)
		}
		f, perr := parser.ParseFile(fset, name, src, 0)
		if perr != nil {
			t.Fatalf("parsing %s: %v", name, perr)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			fn, ok := n.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				return true
			}
			body := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
			if strings.Contains(body, "streamSubjectsComplete(") {
				walks++
				if strings.Contains(body, "mqttExchangeWalkFilter(") {
					t.Errorf("%s: %s passes an exchange filter to the paged subject walk: exchange records are "+
						"deleted behind the floor, so the inventory [Lo, Hi] is the only sound enumeration (issue #114)",
						name, fn.Name.Name)
				}
			}
			return true
		})
	}
	if walks == 0 {
		t.Fatal("fixture: no caller of streamSubjectsComplete was found, so this check examined nothing")
	}
}

// T2d. The amortization rule (M9). Twenty long-lived obligations pin the prefix; reclaimable
// history arrives ten positions at a time, and the horizon is driven to idle after each arrival.
// Without the rule every arrival would rewrite the twenty pins; with it, total relocation writes
// stay within half the reclaimed positions plus one batch.
func TestRelocationIsAmortizedOverReclaimedHistory(t *testing.T) {
	t.Parallel()
	f := testWithdrawAdmitted(t, "f112-t2d", 1)
	e := f.e
	sess := e.sess
	jsa := &e.asm.jsa
	epoch := e.asm.sessStreamEpoch
	gen := f.gen
	admit := func(pi uint16, end bool) {
		t.Helper()
		al := jsa.loadOutboundAuthority(sess.id, epoch)
		txn := mqttNewInflightNonce()
		x := &mqttOutboundExchange{ID: sess.id, Epoch: epoch, Gen: gen, Nonce: mqttNewInflightNonce(),
			PI: pi, QoS: 1, Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: al.rec.Tenure}
		tr, err := testAdmitPublishTr(t, jsa, al.rec, al.seq, txn, "op-"+txn, x)
		if err != nil {
			t.Fatalf("composing: %v", err)
		}
		if _, err := jsa.commitAuthorityTransition(tr); err != nil {
			t.Fatalf("admitting: %v", err)
		}
		if !end {
			return
		}
		if _, err := testAdvanceLive(t, jsa, sess.id, epoch, gen, x.Nonce, mqttExchangeTerminal); err != nil {
			t.Fatalf("ending: %v", err)
		}
		testDropEndedSlot(t, jsa, sess.id, epoch, gen, x.Nonce)
	}
	start, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
	for i := 0; i < 20; i++ {
		admit(uint16(1000+i), false)
	}
	admissions := uint64(20)
	reclaimed := uint64(0)
	for round := 0; round < 12; round++ {
		for i := 0; i < 10; i++ {
			admit(1500, true)
		}
		admissions += 10
		for step := 0; step < 64; step++ {
			led, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
			progressed, more := sess.floorHorizonStep(gen, epoch, led)
			if !progressed && !more {
				break
			}
		}
	}
	led, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
	relocations := led.Hi - start.Hi - admissions
	reclaimed = led.Lo - 1 - relocations
	if relocations > reclaimed/2+mqttFloorBatchCarry {
		t.Fatalf("the floor wrote %d relocations while reclaiming %d positions: relocation is not amortized", relocations, reclaimed)
	}
	if led.Lo == 1 {
		t.Fatal("fixture: the floor never advanced, so the amortization was never exercised")
	}
}

// T6a. Deletion owed below the floor is discovered from a resident ledger read (M18): the floor is
// advanced and NOT deleted, the process forgets everything, and the census it rebuilds from arms
// the floor unit, which finishes the deletions with no ending, no admission and no manual kick.
func TestDeletionOwedBelowTheFloorIsFinishedFromALedgerRead(t *testing.T) {
	t.Parallel()
	f := testWithdrawAdmitted(t, "f112-t6a", 1)
	e := f.e
	sess := e.sess
	jsa := &e.asm.jsa
	epoch := e.asm.sessStreamEpoch
	gen := f.gen
	for i := 0; i < 40; i++ {
		al := jsa.loadOutboundAuthority(sess.id, epoch)
		txn := mqttNewInflightNonce()
		x := &mqttOutboundExchange{ID: sess.id, Epoch: epoch, Gen: gen, Nonce: mqttNewInflightNonce(),
			PI: 1600 + uint16(i), QoS: 1, Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: al.rec.Tenure}
		tr, _ := testAdmitPublishTr(t, jsa, al.rec, al.seq, txn, "op-"+txn, x)
		if _, err := jsa.commitAuthorityTransition(tr); err != nil {
			t.Fatalf("admitting: %v", err)
		}
		if _, err := testAdvanceLive(t, jsa, sess.id, epoch, gen, x.Nonce, mqttExchangeTerminal); err != nil {
			t.Fatalf("ending: %v", err)
		}
		testDropEndedSlot(t, jsa, sess.id, epoch, gen, x.Nonce)
		ord, _, _ := jsa.findDutyInInventory(sess.id, epoch, gen, func(d *mqttDutyEntry) bool { return d.Ref == x.Nonce })
		d, _, _ := jsa.loadDutyEntryAt(sess.id, epoch, gen, ord)
		root := &mqttRecoveryRoot{ID: sess.id, Epoch: epoch, Gen: gen}
		if err := jsa.opResolveDuty(root, mqttSweptDuty{Ord: ord, Entry: d}, mqttNewInflightNonce()); err != nil {
			t.Fatalf("resolving: %v", err)
		}
	}
	before, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
	fb, err := jsa.composeFloorBatch(sess.id, epoch, gen, before.Hi+1)
	if err != nil || fb == nil || len(fb.Positions) == 0 {
		t.Fatalf("composing: %v", err)
	}
	if err := jsa.opAdvanceFloor(fb, mqttNewInflightNonce()); err != nil {
		t.Fatalf("advancing: %v", err)
	}
	mid, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
	if mid.Del >= mid.Lo {
		t.Fatalf("fixture: deletion must be owed: %+v", mid)
	}
	testRestart(e)
	sess.reconstructCustody(gen)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		now, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
		if now != nil && now.Del == now.Lo {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	now, _, _ := jsa.loadGenLedger(sess.id, epoch, gen)
	t.Fatalf("deletion owed below the floor was not finished after a resident ledger read: %+v", now)
}

// A reclaimed lineage is released as the ending it proves: its custody holder, and its binding
// with the ended-and-deleted proof (a shared HandBack needs exactly that).
func TestAReclaimedLineageReleasesItsBindingAndItsCustody(t *testing.T) {
	t.Parallel()
	sess := testLateAckUnitSess()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.custody.ensureExchangeLocked("lin-r", 6)
	b := testLateAckUnitBinding(sess, mqttAckRoleHandBack, 6, "n6", "lin-r", mqttSharedConsumerDurablePrefix+"grp_inc")
	if !sess.installAbandonedAckLocked(b) {
		t.Fatal("fixture: the HandBack was not installed")
	}
	if !sess.acceptReclaimedLineageLocked(sess.gen, "lin-r") {
		t.Fatal("the reclaimed lineage's charge was not released")
	}
	if sess.custody.holdsPI(6) {
		t.Fatal("the reclaimed lineage still holds its identifier")
	}
	if sess.abandonedAcks[b.index()] != nil {
		t.Fatal("the reclaimed lineage's HandBack still stands")
	}
}

// Holistic round 2, finding 1. An EXCHANGE uncertainty — a census decoded a duty naming the
// exchange but could not read the exchange — whose lineage is since reclaimed behind the floor is
// discharged by its individual re-read, and allocation reopens. Before, only duty-subject
// uncertainty was discharged and this one withheld allocation for the generation's life.
func TestAReclaimedExchangesUncertaintyIsDischarged(t *testing.T) {
	t.Parallel()
	f := testWithdrawAdmitted(t, "f112-uncx", 1)
	e := f.e
	sess := e.sess
	jsa := &e.asm.jsa
	epoch := e.asm.sessStreamEpoch
	gen := f.gen
	al := jsa.loadOutboundAuthority(sess.id, epoch)
	txn := mqttNewInflightNonce()
	x := &mqttOutboundExchange{ID: sess.id, Epoch: epoch, Gen: gen, Nonce: mqttNewInflightNonce(),
		PI: 1700, QoS: 1, Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: al.rec.Tenure}
	tr, _ := testAdmitPublishTr(t, jsa, al.rec, al.seq, txn, "op-"+txn, x)
	if _, err := jsa.commitAuthorityTransition(tr); err != nil {
		t.Fatalf("admitting: %v", err)
	}
	xsubj := mqttExchangeSubject(sess.idHash, gen, x.Nonce)
	sess.mu.Lock()
	if sess.custody.uncertainSubjects == nil {
		sess.custody.uncertainSubjects = map[string]uint64{}
	}
	sess.custody.uncertainSubjects[xsubj] = 1
	withheld := sess.custody.withholdsAllocation()
	sess.mu.Unlock()
	if !withheld {
		t.Fatal("fixture: an uncertain exchange subject must withhold allocation")
	}
	if _, err := testAdvanceLive(t, jsa, sess.id, epoch, gen, x.Nonce, mqttExchangeTerminal); err != nil {
		t.Fatalf("ending: %v", err)
	}
	testDropEndedSlot(t, jsa, sess.id, epoch, gen, x.Nonce)
	ord, _, _ := jsa.findDutyInInventory(sess.id, epoch, gen, func(d *mqttDutyEntry) bool { return d.Ref == x.Nonce })
	d, _, _ := jsa.loadDutyEntryAt(sess.id, epoch, gen, ord)
	root := &mqttRecoveryRoot{ID: sess.id, Epoch: epoch, Gen: gen}
	if err := jsa.opResolveDuty(root, mqttSweptDuty{Ord: ord, Entry: d}, mqttNewInflightNonce()); err != nil {
		t.Fatalf("resolving: %v", err)
	}
	for i := 0; i < 64; i++ {
		fb, err := jsa.composeFloorBatch(sess.id, epoch, gen, ord+1)
		if err != nil || fb == nil || len(fb.Positions) == 0 {
			break
		}
		if err := jsa.opAdvanceFloor(fb, mqttNewInflightNonce()); err != nil {
			t.Fatalf("advancing: %v", err)
		}
	}
	for i := 0; i < 64; i++ {
		more, err := jsa.deleteRetiredPositionsStep(sess.id, epoch, gen, nil)
		if err != nil {
			t.Fatalf("deleting: %v", err)
		}
		if !more {
			break
		}
	}
	if _, _, xerr := jsa.loadOutboundExchange(sess.id, epoch, gen, x.Nonce); xerr == nil || !mqttExchangeReadAbsent(xerr) {
		t.Fatalf("fixture: the exchange was not reclaimed: %v", xerr)
	}
	sess.observeCustodyTarget(gen, mqttCustodyTarget{kind: mqttCustodyTargetUncertain, key: xsubj})
	sess.mu.Lock()
	_, still := sess.custody.uncertainSubjects[xsubj]
	withheld = sess.custody.withholdsAllocation()
	sess.mu.Unlock()
	if still || withheld {
		t.Fatalf("a reclaimed exchange's uncertainty was not discharged (uncertain %v, withholds %v)", still, withheld)
	}
}

// Holistic round 2, finding 2. The recovery sweep accounts a sealed generation's retired prefix in
// constant time: with the floor near the top of a long sealed inventory, its FIRST batch reaches
// the surviving duties, charging only the positions it reads.
func TestTheRecoverySweepJumpsTheRetiredPrefix(t *testing.T) {
	e, done := testFloorEnv(t, "f112-sweep")
	defer done()
	jsa := &e.asm.jsa
	const hi = 5000
	idHash := getHash(e.id)
	for _, ord := range []uint64{hi - 1, hi} {
		d := &mqttDutyEntry{ID: e.id, Epoch: e.epoch, Gen: testGen, Ord: ord, Kind: mqttDutyExchange,
			Ref: mqttNewInflightNonce(), State: mqttDutyPending}
		body, _ := json.Marshal(d)
		if _, err := jsa.storeMsg(mqttDutySubject(idHash, testGen, ord), -1, body); err != nil {
			t.Fatalf("planting duty %d: %v", ord, err)
		}
	}
	led := &mqttGenLedger{ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerSealed,
		Hi: hi, SealedHi: hi, Lo: hi - 1, Del: hi - 1}
	lbody, _ := json.Marshal(led)
	if _, err := jsa.storeMsg(mqttGenLedgerSubject(idHash, testGen), -1, lbody); err != nil {
		t.Fatalf("planting the ledger: %v", err)
	}
	root := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: testGen, SweepStart: 1, Resume: 1, Bound: hi}
	charged := 0
	swept, out, err := jsa.sweepOneBatchCharged(root, func() bool { charged++; return true }, false)
	if err != nil {
		t.Fatalf("sweeping: %v", err)
	}
	if out.Examined != hi || len(swept) != 2 || out.LowestUnresolved != hi-1 {
		t.Fatalf("the first batch examined %d (want %d) and returned %d surviving duties from %d (want 2 from %d)",
			out.Examined, hi, len(swept), out.LowestUnresolved, hi-1)
	}
	if charged != 2 {
		t.Fatalf("the first batch charged %d reads, want the 2 it made", charged)
	}
}

// Holistic round 3. An ordinary delivery admission is a FOREGROUND authority operation, and a
// background authority attempt of its client started while it is announced is held back. The
// INTERVAL is the coordinator's Announced(S) event for the admission's announcement S to its
// matching Released(S). The test asserts, for this fixture and client:
//
//  1. The coordinator records a refusal for the blocking probe inside the interval.
//  2. Every target op-admit-publish presend falls inside the interval, and at least one follows
//     the probe's refusal.
//  3. The ladder's testAdmitReserved callback falls inside the interval.
//  4. The coordinator records Released(S) on the goroutine that announced S. When the synchronous
//     release hook for S reads sess.pendingPublish under sess.mu, it finds the target delivery
//     promoted.
//  5. Every observed coordinator grant for the client carries N == 0.
//  6. The coordinator grants the probe after Released(S), and the probe then returns true.
//
// Order is read from ONE log, never from a flag sampled in the release hook: that hook runs after
// the coordinator released, so a probe the release woke may already be admitted by then (issue
// #197's failure). The log takes the coordinator's events under fgMu, attributed to their
// goroutine, the ladder's callback and admission writes, and the probe's return.
//
// Not parallel: the coordinator event seam is package-global, and every other installer is a
// sequential test.
func TestAnAdmissionHoldsBackgroundAuthorityAttemptsBack(t *testing.T) {
	f := testWithdrawAdmitted(t, "f112-fg", 1)
	sess := f.e.sess
	id := sess.id
	const targetSeq = testSharedSrcSeq + 50

	type entry struct {
		what string // "event", "reserved", "presend", "returned" or "released-hook"
		ev   mqttForegroundEvent
		g    uint64
		ok   bool
	}
	var (
		mu       sync.Mutex
		log      []entry
		stamp    uint64
		probeG   uint64
		promoted bool
		refused  = make(chan struct{})
		done     = make(chan struct{})
	)
	add := func(e entry) {
		mu.Lock()
		log = append(log, e)
		mu.Unlock()
	}
	evHook := func(ev mqttForegroundEvent) {
		if ev.ID == id {
			add(entry{what: "event", ev: ev, g: testGoroutineID()})
		}
	}
	prevEv := mqttTestForegroundEventV.Swap(&evHook)
	presend := func(at *mqttAuthorityTransition) {
		if at.Attempt != nil && at.Attempt.ID == id && at.Attempt.Op == "op-admit-publish" {
			add(entry{what: "presend"})
		}
	}
	f.e.asm.jsa.testTransitionPresend.Store(&presend)
	var refusedOnce sync.Once
	waitHook := func() {
		g := testGoroutineID()
		mu.Lock()
		mine := probeG != 0 && g == probeG
		mu.Unlock()
		if mine {
			refusedOnce.Do(func() { close(refused) })
		}
	}
	sess.testBackgroundWait.Store(&waitHook)
	// Claim 3: the ladder's testAdmitReserved callback.
	var reservedOnce sync.Once
	f.e.asm.mu.Lock()
	prevReserved := f.e.asm.testAdmitReserved
	f.e.asm.testAdmitReserved = func(s *mqttSession, _ string) {
		if s == sess {
			reservedOnce.Do(func() { add(entry{what: "reserved"}) })
		}
	}
	f.e.asm.mu.Unlock()
	announce := func(on bool, st uint64) {
		mu.Lock()
		first := on && stamp == 0
		if first {
			stamp = st
		}
		ours := !on && stamp != 0 && st == stamp
		mu.Unlock()
		if ours {
			// Claim 4's second half: the target's pending entry as this hook reads it under sess.mu.
			sess.mu.Lock()
			for _, p := range sess.pendingPublish {
				if p.jsDur == testSharedSrcDur && p.sseq == targetSeq {
					promoted = p.kind == mqttPendingOrdinary && !p.regPending && p.regSeq != 0
				}
			}
			sess.mu.Unlock()
			add(entry{what: "released-hook"})
			return
		}
		if !first {
			return
		}
		started := make(chan struct{})
		go func() {
			defer close(done)
			mu.Lock()
			probeG = testGoroutineID()
			mu.Unlock()
			close(started)
			ok := sess.admitBackgroundAuthority()
			add(entry{what: "returned", g: testGoroutineID(), ok: ok})
		}()
		<-started
		select {
		case <-refused:
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("fixture: the probe was neither refused nor returned within 5 s of the announcement")
		}
	}
	sess.testForegroundAnnounce.Store(&announce)
	t.Cleanup(func() {
		sess.testForegroundAnnounce.Store(nil)
		sess.testBackgroundWait.Store(nil)
		f.e.asm.jsa.testTransitionPresend.Store(nil)
		f.e.asm.mu.Lock()
		f.e.asm.testAdmitReserved = prevReserved
		f.e.asm.mu.Unlock()
		mqttTestForegroundEventV.Store(prevEv)
	})
	testWithdrawAdmitMore(t, f.e, targetSeq, 1)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the background attempt was never admitted after the admission returned")
	}

	mu.Lock()
	defer mu.Unlock()
	if stamp == 0 {
		t.Fatal("fixture: the admission announced no foreground operation, so nothing here is tested")
	}
	announced, released, reserved, probeRefused, probeAdmitted, returned := -1, -1, -1, -1, -1, -1
	var announcedG, releasedG uint64
	var presends []int
	returnedOK := false
	for i, e := range log {
		switch e.what {
		case "reserved":
			reserved = i
		case "presend":
			presends = append(presends, i)
		case "returned":
			returned, returnedOK = i, e.ok
		case "event":
			switch {
			case e.ev.Kind == mqttForegroundAnnounced && e.ev.Stamp == stamp:
				announced, announcedG = i, e.g
			case e.ev.Kind == mqttForegroundReleased && e.ev.Stamp == stamp:
				released, releasedG = i, e.g
			case e.ev.Kind == mqttForegroundRefused && e.g == probeG && probeRefused < 0:
				probeRefused = i
			case e.ev.Kind == mqttForegroundAdmitted:
				if e.ev.N != 0 {
					t.Errorf("admission %d was granted with the client's announcement count at %d, not 0",
						e.ev.Admission, e.ev.N)
				}
				if e.g == probeG && probeAdmitted < 0 {
					probeAdmitted = i
				}
			}
		}
	}
	if announced < 0 || released < 0 {
		t.Fatalf("fixture: the coordinator did not report the admission's announcement %d and its release", stamp)
	}
	if reserved < 0 {
		t.Fatal("fixture: the admission never reached its ladder, so nothing here is tested")
	}
	if reserved < announced || reserved > released {
		t.Errorf("the admission ladder's testAdmitReserved callback ran at %d, outside its announcement %d..%d",
			reserved, announced, released)
	}
	if len(presends) == 0 {
		t.Fatal("fixture: the admission made no admission write, so its ladder was not observed")
	}
	if probeRefused < announced || probeRefused > released {
		t.Errorf("the background attempt was not held by the admission's announcement (refused at %d, "+
			"announcement %d..%d)", probeRefused, announced, released)
	}
	for _, i := range presends {
		if i < announced || i > released {
			t.Errorf("the admission's write at %d fell outside its announcement %d..%d", i, announced, released)
		}
	}
	if presends[len(presends)-1] < probeRefused {
		t.Errorf("the admission made no write after the background attempt was held")
	}
	if releasedG != announcedG {
		t.Errorf("the admission's announcement was released on goroutine %d, not the ladder's own %d",
			releasedG, announcedG)
	}
	if !promoted {
		t.Errorf("the release hook for announcement %d did not find the target delivery promoted", stamp)
	}
	if probeAdmitted < released {
		t.Errorf("the background attempt was admitted at %d, not after the admission's release at %d",
			probeAdmitted, released)
	}
	if !returnedOK || returned < probeAdmitted {
		t.Errorf("the background attempt returned %v at %d, want true after its admission at %d",
			returnedOK, returned, probeAdmitted)
	}
}

// testSessionFloorEnded admits one QoS 1 obligation on the session's generation and ends it, its slot
// cleared and its duty left Pending.
func testSessionFloorEnded(t *testing.T, f *testWithdrawFix, pi uint16) {
	t.Helper()
	jsa := &f.e.asm.jsa
	nonce := testSessionFloorLive(t, f, pi)
	if _, err := testAdvanceLive(t, jsa, f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, nonce, mqttExchangeTerminal); err != nil {
		t.Fatalf("ending: %v", err)
	}
	testDropEndedSlot(t, jsa, f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, nonce)
}

// testSessionFloorLive admits one QoS 1 obligation on the session's generation and leaves it live.
func testSessionFloorLive(t *testing.T, f *testWithdrawFix, pi uint16) string {
	t.Helper()
	jsa, sess, epoch := &f.e.asm.jsa, f.e.sess, f.e.asm.sessStreamEpoch
	al := jsa.loadOutboundAuthority(sess.id, epoch)
	txn := mqttNewInflightNonce()
	x := &mqttOutboundExchange{ID: sess.id, Epoch: epoch, Gen: f.gen, Nonce: mqttNewInflightNonce(),
		PI: pi, QoS: 1, Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: al.rec.Tenure}
	tr, err := testAdmitPublishTr(t, jsa, al.rec, al.seq, txn, "op-"+txn, x)
	if err != nil {
		t.Fatalf("composing: %v", err)
	}
	if _, err := jsa.commitAuthorityTransition(tr); err != nil {
		t.Fatalf("admitting: %v", err)
	}
	return x.Nonce
}

func testSessionFloorLedger(t *testing.T, f *testWithdrawFix) *mqttGenLedger {
	t.Helper()
	led, _, err := f.e.asm.jsa.loadGenLedger(f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen)
	if err != nil || led == nil {
		t.Fatalf("reading the ledger: %+v (%v)", led, err)
	}
	return led
}

// testFloorExecuting drives the floor's scan until it qualified an advance.
func testFloorExecuting(t *testing.T, f *testWithdrawFix) {
	t.Helper()
	for step := 0; step < 64; step++ {
		if testFloorHorizonExecutes(f.e.sess) {
			return
		}
		f.e.sess.floorHorizonStep(f.gen, f.e.asm.sessStreamEpoch, testSessionFloorLedger(t, f))
	}
	t.Fatal("fixture: the floor never qualified a batch to execute")
}

func testFloorHorizonExecutes(sess *mqttSession) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.floorHorizon != nil && sess.floorHorizon.executing
}

// THE FLOOR DOES NOT YIELD: with a foreground operation of its client announced, as one always is
// while deliveries do not pause, a floor ready to execute composes its batch and advances.
//
// Mutation: the step asks for admission -> nothing is composed and the floor stands.
func TestTheFloorAdvancesUnderAnAnnouncedForeground(t *testing.T) {
	f := testWithdrawAdmitted(t, "floor-announced", 1)
	sess := f.e.sess
	for i := 0; i < 40; i++ {
		testSessionFloorEnded(t, f, 1700+uint16(i))
	}
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	testFloorExecuting(t, f)
	before := testSessionFloorLedger(t, f)
	if progressed, _ := sess.floorHorizonStep(f.gen, f.e.asm.sessStreamEpoch, before); !progressed {
		t.Fatal("the floor's step made no progress under an announced foreground operation")
	}
	if after := testSessionFloorLedger(t, f); after.Lo <= before.Lo {
		t.Fatalf("the floor stands at %d under an announced foreground operation", after.Lo)
	}
}

// A LOST LEDGER KEEPS THE HORIZON: an admission that lands after the advance's last read defeats it,
// and the next step composes again and lands without measuring the inventory a second time.
//
// Mutation: every failed advance discards the horizon -> the next step only scans.
func TestALostFloorAdvanceKeepsItsHorizon(t *testing.T) {
	f := testWithdrawAdmitted(t, "floor-keeps-horizon", 1)
	sess, jsa, epoch := f.e.sess, &f.e.asm.jsa, f.e.asm.sessStreamEpoch
	for i := 0; i < 40; i++ {
		testSessionFloorEnded(t, f, 1700+uint16(i))
	}
	testFloorExecuting(t, f)
	before := testSessionFloorLedger(t, f)
	testAtFloorPresend(t, jsa, func() { testSessionFloorLive(t, f, 1900) })
	if progressed, more := sess.floorHorizonStep(f.gen, epoch, before); progressed || !more {
		t.Fatalf("an advance that lost the ledger reported progress %v, more %v", progressed, more)
	}
	lost := testSessionFloorLedger(t, f)
	if lost.Lo != before.Lo || lost.Hi != before.Hi+1 {
		t.Fatalf("fixture: the admission did not defeat the advance: %+v after %+v", lost, before)
	}
	if !testFloorHorizonExecutes(sess) {
		t.Fatal("the lost advance discarded the horizon")
	}
	if progressed, _ := sess.floorHorizonStep(f.gen, epoch, lost); !progressed {
		t.Fatal("the next step did not advance")
	}
	if after := testSessionFloorLedger(t, f); after.Lo <= lost.Lo {
		t.Fatalf("the next step left the floor at %d", after.Lo)
	}
}

// testFloorDriven drives the floor unit by hand as its dispatcher does, on a session whose endings
// reach the inventory without being observed. resolved is how many duties each resolving batch held.
type testFloorDriven struct {
	f        *testWithdrawFix
	pi       uint16
	resolved []int
}

func testFloorDrive(t *testing.T, cid string) *testFloorDriven {
	t.Helper()
	d := &testFloorDriven{f: testWithdrawAdmitted(t, cid, 1), pi: 1000}
	note := func(tr *mqttAuthorityTransition) {
		if tr.Attempt.Kind != mqttTransitionResolveDuties {
			return
		}
		n := 0
		for _, e := range tr.Extra {
			if mqttIsDutySubject(e.subj) {
				n++
			}
		}
		if n > 0 {
			d.resolved = append(d.resolved, n)
		}
	}
	jsa := &d.f.e.asm.jsa
	jsa.testTransitionPresend.Store(&note)
	t.Cleanup(func() { jsa.testTransitionPresend.Store(nil) })
	return d
}

func (d *testFloorDriven) ended(t *testing.T) {
	t.Helper()
	d.pi++
	testSessionFloorEnded(t, d.f, d.pi)
}

// due reports whether the unit would be taken now.
func (d *testFloorDriven) due() bool {
	d.f.e.sess.mu.Lock()
	defer d.f.e.sess.mu.Unlock()
	return d.f.e.sess.floorDueLocked(time.Now())
}

// run runs the unit until it schedules itself for later, as one tick or one arm does.
func (d *testFloorDriven) run(t *testing.T) {
	t.Helper()
	for i := 0; i < 64; i++ {
		d.f.e.sess.runFloorUnit(d.f.gen, d.f.e.asm.sessStreamEpoch)
		if !d.due() {
			return
		}
	}
	t.Fatal("the floor unit never came to rest")
}

func (d *testFloorDriven) awaits() uint64 {
	d.f.e.sess.mu.Lock()
	defer d.f.e.sess.mu.Unlock()
	return d.f.e.sess.floorAwaits
}

func (d *testFloorDriven) arm(n int) {
	d.f.e.sess.mu.Lock()
	defer d.f.e.sess.mu.Unlock()
	d.f.e.sess.armFloorForEndingsLocked(d.f.gen, n)
}

// pendingEnded counts the duties inside the inventory whose obligation ended and which are not
// resolved.
func (d *testFloorDriven) pendingEnded(t *testing.T) int {
	t.Helper()
	jsa, id, epoch := &d.f.e.asm.jsa, d.f.e.sess.id, d.f.e.asm.sessStreamEpoch
	led, n := testSessionFloorLedger(t, d.f), 0
	for ord := led.Lo; ord <= led.Hi; ord++ {
		e, _, err := jsa.loadDutyEntryAt(id, epoch, d.f.gen, ord)
		if err != nil || e == nil {
			t.Fatalf("reading duty %d: %v", ord, err)
		}
		if e.Kind != mqttDutyExchange || e.State != mqttDutyPending {
			continue
		}
		if x, _, xerr := jsa.loadOutboundExchange(id, epoch, d.f.gen, e.Ref); xerr != nil {
			t.Fatalf("reading exchange %q: %v", e.Ref, xerr)
		} else if mqttExchangeDeliveryDutyEnded(x.Phase) {
			n++
		}
	}
	return n
}

// THE FLOOR RUNS WHEN ENOUGH HAS ENDED. With endings arriving one by one no resolving batch is sent
// for a single one, and the floor still follows the history.
//
// Mutations: resolved at every scan, or every ending arms the unit -> batches of one duty.
func TestTheFloorResolvesInBatchesUnderEndingsThatArriveSingly(t *testing.T) {
	d := testFloorDrive(t, "floor-paced")
	// Three deliveries stay outstanding, so an advance carries three positions: a full scan then leaves
	// more than one ending to wait for.
	for pi := uint16(900); pi < 902; pi++ {
		testSessionFloorLive(t, d.f, pi)
	}
	const endings = 100
	for i := 0; i < endings; i++ {
		d.ended(t)
		d.arm(1)
		if d.due() {
			d.run(t)
		}
	}
	if len(d.resolved) == 0 {
		t.Fatalf("%d endings and no resolving batch", endings)
	}
	for _, n := range d.resolved {
		if n < 2 {
			t.Fatalf("a batch resolved a single duty; the batches of %d endings: %v", endings, d.resolved)
		}
	}
	if led := testSessionFloorLedger(t, d.f); led.Hi-led.Lo > 3*mqttFloorMinReclaim {
		t.Fatalf("the floor fell behind: %+v", led)
	}
}

// AN UNSPENT COUNT MEANS THE ENDINGS DID NOT COME: a scan short of an advance leaves its ended duties
// Pending and counts what it awaits; endings below the count do not arm the unit; and the run that
// finds the count standing resolves them, while one that finds none does not.
//
// Mutation: the unspent count ignored -> an idle session's ended duties stay Pending for good.
func TestAnIdleFloorResolvesWhatItsScanFellShortWith(t *testing.T) {
	d := testFloorDrive(t, "floor-unspent")
	for testSpan := uint64(0); testSpan <= mqttFloorSlack; {
		testSessionFloorLive(t, d.f, 2000+uint16(testSpan))
		testSpan = mqttLedgerSpan(testSessionFloorLedger(t, d.f))
	}
	d.ended(t)
	d.ended(t)
	d.arm(1)
	d.run(t)
	if n, k := d.pendingEnded(t), d.awaits(); n != 2 || k < 2 {
		t.Fatalf("fixture: %d ended duties pending and %d endings awaited after a first run", n, k)
	}
	awaited := d.awaits()
	d.arm(1)
	if d.due() || d.awaits() != awaited-1 {
		t.Fatalf("an ending below the count: due %v, awaiting %d of %d", d.due(), d.awaits(), awaited)
	}
	d.f.e.sess.mu.Lock()
	d.f.e.sess.floorAwaits = 0
	d.f.e.sess.mu.Unlock()
	d.run(t)
	if n := d.pendingEnded(t); n != 2 {
		t.Fatalf("a run on a spent count resolved early: %d pending, want 2", n)
	}
	// THE TICK, on a count that stands. The ended duties lie behind more live ones than one step
	// scans, so the permission has to last for the whole scan.
	if led := testSessionFloorLedger(t, d.f); led.Hi-led.Lo < mqttFloorUnitPositions {
		t.Fatalf("fixture: one step scans the whole inventory: %+v", led)
	}
	if d.awaits() == 0 {
		t.Fatal("fixture: the run left no count")
	}
	d.run(t)
	if n := d.pendingEnded(t); n != 0 {
		t.Fatalf("%d ended duties are still pending after the tick of an idle session", n)
	}
	// AN ARM NEVER SHORTENS A BACKOFF, the ending that spends the count included.
	far := time.Now().Add(time.Hour)
	d.f.e.sess.mu.Lock()
	d.f.e.sess.floorWanted, d.f.e.sess.floorAwaits = true, 1
	d.f.e.sess.floorDelay, d.f.e.sess.floorDueAt = time.Second, far
	d.f.e.sess.mu.Unlock()
	d.arm(1)
	if d.due() {
		t.Fatal("an ending pulled a unit that is backing off forward")
	}
}

// THE COUNT WITHHOLDS NOTHING BUT ENDINGS: with one standing, the dispatcher still runs the unit at its
// scheduled time, and a ledger observation still makes it due at once.
func TestTheFloorsTickRunsOnAStandingCount(t *testing.T) {
	d := testFloorDrive(t, "floor-count-tick")
	sess := d.f.e.sess
	for i := 0; mqttLedgerSpan(testSessionFloorLedger(t, d.f)) <= mqttFloorSlack; i++ {
		testSessionFloorLive(t, d.f, 2000+uint16(i))
	}
	d.ended(t)
	sess.mu.Lock()
	sess.floorWanted, sess.floorAwaits, sess.floorDueAt = true, 1000, time.Now().Add(200*time.Millisecond)
	sess.mu.Unlock()
	go sess.startCustodyDispatcher()
	testDriverWait(t, "the scheduled run resolves on a standing count", 10*time.Second, func() bool {
		return d.pendingEnded(t) == 0
	})
	led := testSessionFloorLedger(t, d.f)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.floorWanted, sess.floorAwaits, sess.floorDelay, sess.floorDueAt = true, 1000, 0, time.Now().Add(time.Hour)
	sess.noteLedgerObservationLocked(d.f.gen, led)
	if !sess.floorDueLocked(time.Now()) {
		t.Fatal("a ledger observation did not make the unit due on a standing count")
	}
	sess.floorWanted, sess.floorAwaits, sess.floorDueAt = false, 0, time.Time{}
}
