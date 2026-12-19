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
	"sync/atomic"
	"testing"

	"github.com/nats-io/nuid"
)

// The survivor observation (issue #257): a stale terminal worker's nonce-less exclusion records the
// allocation it read, and that allocation alone may open a send section through it.

func testExclusionOf(sess *mqttSession, pi uint16) *mqttSlotExclusion {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if h := sess.sendsInFlight[pi]; h != nil {
		return h.slotOwed
	}
	return nil
}

// A strict restriction never relaxes, and two observations never pass either allocation.
// Mutations: the merge keeps the first observation (M5); an identical reassertion does not advance
// the instance (M6).
func TestSurvivorExclusionMergeNeverRelaxes(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-merge")
	sess := e.sess
	bind := func(pi uint16, observed string) string {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		subject := sess.inflightSubjectLocked(pi)
		sess.excludeIdentifierObservedLocked(pi, subject, _EMPTY_, observed)
		return subject
	}
	observedOf := func(pi uint16) []string {
		x := testExclusionOf(sess, pi)
		if x == nil {
			t.Fatalf("identifier %d holds no exclusion", pi)
		}
		var out []string
		for _, b := range x.binds {
			out = append(out, b.observed)
		}
		return out
	}
	for _, c := range []struct {
		name  string
		pi    uint16
		first string
		then  string
	}{
		{"strict then observed", 4101, _EMPTY_, "B"},
		{"observed then another", 4102, "B", "C"},
		{"observed then strict", 4103, "B", _EMPTY_},
	} {
		bind(c.pi, c.first)
		bind(c.pi, c.then)
		if got := observedOf(c.pi); len(got) != 1 || got[0] != _EMPTY_ {
			t.Fatalf("%s: the bind must be strict, got observations %v", c.name, got)
		}
	}

	// An identical reassertion keeps the observation and advances the instance, so an absence observed
	// before it cannot lift it.
	subject := bind(4104, "B")
	first := testExclusionOf(sess, 4104).inst
	bind(4104, "B")
	x := testExclusionOf(sess, 4104)
	if got := observedOf(4104); len(got) != 1 || got[0] != "B" {
		t.Fatalf("an identical reassertion must keep the observation, got %v", got)
	}
	if x.inst <= first {
		t.Fatalf("an identical reassertion must advance the instance: %d after %d", x.inst, first)
	}
	sess.mu.Lock()
	sess.liftIdentifierExclusionLocked(4104, first, map[string]bool{subject: true})
	sess.mu.Unlock()
	if testExclusionOf(sess, 4104) == nil {
		t.Fatal("an absence observed before the reassertion lifted the exclusion")
	}
}

// The opener passes an exclusion only for the allocation every bind observed, on its own slot, with
// nothing else live. Synthetic holds and entries, asking the opener's own predicate.
// Mutations: the opener ignores the observation (M2), accepts a named bind (M3), skips the kind or
// slot-nonce check (M7).
func TestObservedExclusionAdmitsOnlyItsOwnAllocation(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-admits")
	sess := e.sess
	const subj, other = "$MQTT.inflight.h.g.7", "$MQTT.inflight.h.g.8"
	entry := func(kind mqttPendingKind, regNonce, slotNonce string) *mqttPending {
		p := &mqttPending{kind: kind, regNonce: regNonce}
		p.slot.nonce = slotNonce
		p.slot.name.subject = subj
		return p
	}
	hold := func(binds ...mqttSlotExclusionBind) *mqttSendHold {
		return &mqttSendHold{slotOwed: &mqttSlotExclusion{binds: binds, inst: 1}}
	}
	observedB := mqttSlotExclusionBind{subject: subj, observed: "B"}
	for _, c := range []struct {
		name string
		h    *mqttSendHold
		ack  *mqttPending
		want bool
	}{
		{"ordinary B through observed B", hold(observedB), entry(mqttPendingOrdinary, "B", "B"), true},
		{"retained B through observed B", hold(observedB), entry(mqttPendingRetained, "B", "B"), true},
		{"another allocation C", hold(observedB), entry(mqttPendingOrdinary, "C", "C"), false},
		{"named B alone", hold(mqttSlotExclusionBind{subject: subj, nonce: "B"}), entry(mqttPendingRetained, "B", "B"), false},
		{"an independent strict bind", hold(observedB, mqttSlotExclusionBind{subject: subj}), entry(mqttPendingOrdinary, "B", "B"), false},
		{"a bind on another subject", hold(observedB, mqttSlotExclusionBind{subject: other, observed: "B"}), entry(mqttPendingOrdinary, "B", "B"), false},
		{"slot nonce disagrees", hold(observedB), entry(mqttPendingOrdinary, "B", "C"), false},
		{"affine kind (synthetic)", hold(observedB), entry(mqttPendingAffine, "B", "B"), false},
		{"fast kind (synthetic)", hold(observedB), entry(mqttPendingFast, "B", "B"), false},
		{"a hold kind", hold(observedB), entry(mqttPendingHold, "B", "B"), false},
	} {
		sess.mu.Lock()
		got := sess.observedExclusionAdmitsLocked(c.h, c.ack)
		sess.mu.Unlock()
		if got != c.want {
			t.Fatalf("%s: admits=%v, want %v", c.name, got, c.want)
		}
	}
	// Any other live term vetoes.
	terminal := hold(observedB)
	terminal.terminalOwed = "A"
	open := hold(observedB)
	open.token = "t"
	for name, h := range map[string]*mqttSendHold{"a terminal hold": terminal, "an open section": open} {
		sess.mu.Lock()
		got := sess.observedExclusionAdmitsLocked(h, entry(mqttPendingOrdinary, "B", "B"))
		sess.mu.Unlock()
		if got {
			t.Fatalf("%s must veto the observed allocation", name)
		}
	}
}

// Through the real opener: the observed allocation's section opens, and the section carries the SAME
// exclusion object, so the identifier is still reserved when the section ends; once the allocation
// leaves, the allocator still skips the identifier. Mutation: the pass replaces the hold without the
// exclusion (M4).
func TestObservedSectionCarriesTheExclusion(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-carry")
	dur := e.sess.idHash + "_" + nuid.Next()
	pi := e.track(t, dur, 7, 2)
	e.sess.mu.Lock()
	b := e.sess.pendingPublish[pi]
	subject, nonce := b.slot.name.subject, b.regNonce
	e.sess.excludeIdentifierObservedLocked(pi, subject, _EMPTY_, nonce)
	excl := e.sess.sendsInFlight[pi].slotOwed
	inst := excl.inst
	e.sess.mu.Unlock()

	tok := e.openSection(t, pi, dur, 7)
	e.sess.mu.Lock()
	carried := e.sess.sendsInFlight[pi].slotOwed
	e.sess.mu.Unlock()
	if carried != excl {
		t.Fatal("the section did not carry the exclusion object it opened through")
	}
	// The register moves under the open section: the durable acquisition refuses it, and the section
	// ends without output.
	cur, smsg, _ := e.asm.jsa.loadInflightRecord(subject)
	if cur == nil || smsg == nil {
		t.Fatal("fixture: the allocation's register is not in the store")
	}
	moved := *cur
	moved.Nonce, moved.Lin = mqttNewInflightNonce(), mqttNewInflightNonce()
	if _, err := e.asm.jsa.storeInflightCAS(subject, smsg.Sequence, &moved); err != nil {
		t.Fatalf("moving the register: %v", err)
	}
	if e.sess.acquirePublishAction(e.c, pi, &tok) {
		t.Fatal("the durable acquisition accepted a register that names another allocation")
	}
	e.sess.endPublishSend(e.c, pi, tok, mqttIntentNone, false)
	e.sess.mu.Lock()
	h := e.sess.sendsInFlight[pi]
	reserved := e.sess.sendReservedLocked(pi)
	e.sess.mu.Unlock()
	if h == nil || h.slotOwed != excl || excl.inst != inst || !reserved {
		t.Fatalf("the exclusion did not survive the section's end: hold %+v", h)
	}

	// The allocation leaves; the identifier is still the exclusion's, as the allocator asks it.
	e.sess.mu.Lock()
	e.sess.untrackPublishEntry(pi, mqttUntrackEnded)
	stillReserved := e.sess.sendReservedLocked(pi)
	e.sess.last_pi = pi - 1
	next := e.sess.bumpPI()
	e.sess.mu.Unlock()
	if !stillReserved || next == pi {
		t.Fatalf("the allocator may hand out identifier %d while its exclusion stands (reserved=%v, next=%d)",
			pi, stillReserved, next)
	}
}

// Recovery restores the allocation whose admission was abandoned beside a stale worker's observation of
// it: the abandonment's own named restriction is discharged, the observation stays (same object, same
// instance), and the restored allocation can open. Any other set is left alone. Mutations: the
// discharge removed (M8), removes both (M8a), or acts on any set containing named B (M8b).
func TestRestoreDischargesOnlyTheAbandonedAdmissionsOwnRestriction(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-restore")
	sess := e.sess
	sess.mu.Lock()
	subj := sess.inflightSubjectLocked(4201)
	sess.excludeIdentifierLocked(4201, subj, "B")
	sess.excludeIdentifierObservedLocked(4201, subj, _EMPTY_, "B")
	excl := sess.sendsInFlight[4201].slotOwed
	inst := excl.inst
	sess.dischargeAbandonedAdmissionOverObservationLocked(4201, subj, "B")
	sess.mu.Unlock()
	if x := testExclusionOf(sess, 4201); x != excl || x.inst != inst || len(x.binds) != 1 ||
		x.binds[0].nonce != _EMPTY_ || x.binds[0].observed != "B" {
		t.Fatalf("only the named constituent must go: %+v", x)
	}

	sess.mu.Lock()
	subj2 := sess.inflightSubjectLocked(4202)
	sess.excludeIdentifierLocked(4202, subj2, "B")
	sess.excludeIdentifierObservedLocked(4202, subj2, _EMPTY_, "B")
	sess.excludeIdentifierLocked(4202, sess.inflightSubjectLocked(4203), _EMPTY_)
	excl2 := sess.sendsInFlight[4202].slotOwed
	before := append([]mqttSlotExclusionBind(nil), excl2.binds...)
	inst2 := excl2.inst
	sess.dischargeAbandonedAdmissionOverObservationLocked(4202, subj2, "B")
	sess.mu.Unlock()
	if x := testExclusionOf(sess, 4202); x != excl2 || x.inst != inst2 || len(x.binds) != len(before) {
		t.Fatalf("a set beyond the abandonment and the observation must be left whole: %+v, was %+v", x, before)
	}

	// Another allocation's named restriction on the SAME subject is not the abandonment's either.
	sess.mu.Lock()
	subj3 := sess.inflightSubjectLocked(4204)
	sess.excludeIdentifierLocked(4204, subj3, "B")
	sess.excludeIdentifierObservedLocked(4204, subj3, _EMPTY_, "B")
	sess.excludeIdentifierLocked(4204, subj3, "C")
	n3 := len(sess.sendsInFlight[4204].slotOwed.binds)
	sess.dischargeAbandonedAdmissionOverObservationLocked(4204, subj3, "B")
	sess.mu.Unlock()
	if x := testExclusionOf(sess, 4204); x == nil || len(x.binds) != n3 {
		t.Fatalf("a set naming another allocation on the same subject must be left whole: %+v", x)
	}
}

// The wiring: a same-object recovery that restores the acting allocation runs the discharge, and the
// restored allocation then opens through the observation.
func TestSameObjectRecoveryOpensTheRestoredAllocationThroughTheObservation(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-recovery")
	dur := e.sess.idHash + "_" + nuid.Next()
	sseq, reply := e.publishOfferedSource(t, dur)
	pi := e.trackAdmitted(t, dur, sseq, 2, reply)
	e.sess.mu.Lock()
	b := e.sess.pendingPublish[pi]
	subject, nonce := b.slot.name.subject, b.regNonce
	// The abandoned admission's shape: its own named restriction beside the worker's observation, and
	// the entry untracked.
	e.sess.excludeIdentifierObservedLocked(pi, subject, _EMPTY_, nonce)
	e.sess.excludeIdentifierLocked(pi, subject, nonce)
	e.sess.untrackPublishEntry(pi, mqttUntrackEnded)
	e.sess.mu.Unlock()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatalf("same-object recovery: %v", err)
	}
	e.sess.mu.Lock()
	restored := e.sess.pendingPublish[pi]
	var admits bool
	if restored != nil {
		admits = e.sess.observedExclusionAdmitsLocked(e.sess.sendsInFlight[pi], restored)
	}
	e.sess.mu.Unlock()
	if restored == nil || restored.regNonce != nonce || !restored.acts() {
		t.Fatalf("fixture: recovery did not restore the acting allocation: %+v", restored)
	}
	if !admits {
		t.Fatalf("the restored allocation cannot open through its own observation: %+v", testExclusionOf(e.sess, pi))
	}
}

// testPlantOccupant replaces the register on te's subject with occupant as mutate shapes it from the
// current record, by CAS at its current sequence.
func testPlantOccupant(t *testing.T, te *testTerminalEnv, mutate func(r *mqttInflightRecord)) *mqttInflightRecord {
	t.Helper()
	cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
	if err != nil || cur == nil {
		t.Fatalf("loading the register to replace: %+v %v", cur, err)
	}
	next := *cur
	mutate(&next)
	if _, err := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &next); err != nil {
		t.Fatalf("planting the occupant: %v", err)
	}
	return &next
}

func testObservedBinds(sess *mqttSession, pi uint16) (n int, observed string) {
	x := testExclusionOf(sess, pi)
	if x == nil {
		return 0, _EMPTY_
	}
	for _, b := range x.binds {
		if b.nonce == _EMPTY_ {
			n++
			observed = b.observed
		}
	}
	return n, observed
}

// The initial survivor read: a different allocation on the subject is recorded; the same allocation's
// newer transmission, and a body whose identifier disagrees with the subject, are not. Mutations: the
// observation never recorded (M1), the subject agreement dropped (M9).
func TestStaleTerminalWorkerRecordsTheSuccessorItRead(t *testing.T) {
	succ := mqttNewInflightNonce()
	for _, c := range []struct {
		name   string
		mutate func(r *mqttInflightRecord)
		want   string // observed nonce, "" for strict
	}{
		{"another allocation", func(r *mqttInflightRecord) { r.Nonce, r.Lin = succ, succ }, succ},
		{"the same allocation's newer transmission", func(r *mqttInflightRecord) { r.Acq++ }, _EMPTY_},
		{"a body naming another identifier", func(r *mqttInflightRecord) {
			r.Nonce, r.Lin = succ, succ
			r.PI++
		}, _EMPTY_},
	} {
		t.Run(c.name, func(t *testing.T) {
			te := testNewTerminalEnv(t, "survivor-read-"+nuid.Next())
			te.sess.mu.Lock()
			ref := te.sess.pendingPublish[te.pi].slot
			te.sess.mu.Unlock()
			testPlantOccupant(t, te, c.mutate)
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, false)
			n, observed := testObservedBinds(te.sess, te.pi)
			if n != 1 || observed != c.want {
				t.Fatalf("survivor exclusion: %d nonce-less binds, observed %q; want one, observed %q", n, observed, c.want)
			}
		})
	}
}

// The post-advance reread: the worker's own advance lands, and the reread finds another allocation.
func TestStaleTerminalWorkerRecordsTheSuccessorAfterItsAdvance(t *testing.T) {
	te := testNewTerminalEnv(t, "survivor-advance")
	te.sess.mu.Lock()
	ref := te.sess.pendingPublish[te.pi].slot
	te.sess.mu.Unlock()
	succ := mqttNewInflightNonce()
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		seq, err := write()
		if err == nil {
			testPlantOccupant(t, te, func(r *mqttInflightRecord) {
				r.Nonce, r.Lin, r.State = succ, succ, mqttInflightPublish
			})
		}
		return seq, err
	}
	te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
	if te.advanced.Load() == 0 {
		t.Fatal("fixture: the acknowledgement never advanced, so the reread was never reached")
	}
	if n, observed := testObservedBinds(te.sess, te.pi); n != 1 || observed != succ {
		t.Fatalf("post-advance survivor exclusion: %d nonce-less binds, observed %q", n, observed)
	}
}

// The terminal reap's two survivor exits record the allocation they read too: the post-delete
// confirmation that finds a successor where the deleted register was (EstablishedOther), and the
// gated reap that finds another allocation in place of the one it came to delete (PreservedOther).
// Mutation: either exit records nothing (M10).
func TestTerminalReapRecordsTheSuccessorItRead(t *testing.T) {
	t.Run("after its delete", func(t *testing.T) {
		te := testNewTerminalEnv(t, "survivor-reap-after-delete")
		te.sess.mu.Lock()
		ref := te.sess.pendingPublish[te.pi].slot
		te.sess.mu.Unlock()
		succ := mqttNewInflightNonce()
		var planted *mqttInflightRecord
		te.asm.mu.Lock()
		te.asm.testInflightDelete = func(seq uint64) error {
			cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
			err := te.asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
			if err == nil && planted == nil && cur != nil && smsg != nil && smsg.Sequence == seq {
				next := *cur
				next.Nonce, next.Lin, next.State, next.Acq = succ, succ, mqttInflightPublish, 0
				if _, perr := te.asm.jsa.storeInflightCAS(te.subject, 0, &next); perr != nil {
					t.Errorf("planting the successor after the delete: %v", perr)
				}
				planted = &next
			}
			return err
		}
		te.asm.mu.Unlock()
		te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
		if planted == nil {
			t.Fatal("fixture: the terminal delete never ran, so the confirmation never met a successor")
		}
		if n, observed := testObservedBinds(te.sess, te.pi); n != 1 || observed != succ {
			t.Fatalf("post-delete survivor exclusion: %d nonce-less binds, observed %q, want one observing %q", n, observed, succ)
		}
	})
	t.Run("in place of its register", func(t *testing.T) {
		// The acknowledgement terminalizes A, but its delete is refused: A stands at publish_terminal.
		te := testNewTerminalEnv(t, "survivor-reap-in-place")
		te.sess.mu.Lock()
		ref := te.sess.pendingPublish[te.pi].slot
		te.sess.mu.Unlock()
		te.failing.Store(true)
		te.failDeletes()
		te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
		terminal, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
		if terminal == nil || smsg == nil || terminal.State != mqttInflightPublishTerminal {
			t.Fatalf("fixture: A did not stand terminal: %+v", terminal)
		}
		seq := smsg.Sequence
		// Another allocation replaces it before the next reap reads the subject.
		succ := mqttNewInflightNonce()
		testPlantOccupant(t, te, func(r *mqttInflightRecord) {
			r.Nonce, r.Lin, r.State, r.Acq = succ, succ, mqttInflightPublish, 0
		})
		te.failing.Store(false)
		if !te.sess.recoverPublishTerminalSlot(te.c, te.subject, seq, terminal) {
			t.Fatal("the reap must discharge an obligation whose register another allocation replaced")
		}
		if n, observed := testObservedBinds(te.sess, te.pi); n != 1 || observed != succ {
			t.Fatalf("in-place survivor exclusion: %d nonce-less binds, observed %q, want one observing %q", n, observed, succ)
		}
	})
}

// testReuseInTheInstallGap arms the survivor-install hook once for te's subject: inside the gap
// between a survivor exit's read and its install, the survivor completes and the session allocates
// the identifier again, to C: C's register replaces the survivor's on the subject, and inGap, under
// the session lock, leaves the session's own state for C (slot is the shape of the identifier's
// first allocation). It returns C's nonce and whether the gap was reached.
func testReuseInTheInstallGap(t *testing.T, te *testTerminalEnv, inGap func(c string, slot mqttInflightSlotRef)) (string, *atomic.Bool) {
	t.Helper()
	c := mqttNewInflightNonce()
	var reached atomic.Bool
	te.sess.mu.Lock()
	var slot mqttInflightSlotRef
	if a := te.sess.pendingPublish[te.pi]; a != nil {
		slot = a.slot
	}
	te.sess.mu.Unlock()
	if slot.name.subject != te.subject {
		t.Fatalf("fixture: no slot of the identifier's first allocation to shape C from")
	}
	mqttTestSurvivorInstallHook.Set(func(pi uint16, subject string) {
		if pi != te.pi || subject != te.subject || !reached.CompareAndSwap(false, true) {
			return
		}
		testPlantOccupant(t, te, func(r *mqttInflightRecord) {
			r.Nonce, r.Lin, r.State, r.Acq = c, c, mqttInflightPublish, 0
		})
		te.sess.mu.Lock()
		inGap(c, slot)
		te.sess.mu.Unlock()
	})
	t.Cleanup(func() { mqttTestSurvivorInstallHook.Set(nil) })
	return c, &reached
}

// A survivor exit reads B; before it takes the session lock, B completes and the session allocates
// the identifier again to C. The install must not leave a bind observing B, which would refuse C's
// every send while C's own register keeps the bind from lifting; the retry reads again and records
// C. Covered at all four survivor exits, for an admitted ordinary C, a pre-promotion C and a
// retained C. Mutation M-survivor-install-ignore-live-allocation: the install ignores the session's
// own allocation on the identifier.
func TestSurvivorInstallIsFencedAgainstTheIdentifiersReuse(t *testing.T) {
	// sess is bound per subtest; the shapes run under its lock, inside the gap.
	var sess *mqttSession
	var pi uint16
	var subject string
	tracked := func(e *mqttPending) func(c string, slot mqttInflightSlotRef) {
		return func(c string, slot mqttInflightSlotRef) {
			e := *e
			e.regNonce = c
			if e.kind != mqttPendingHold {
				slot.nonce = c
				e.slot = slot
			}
			sess.pendingPublish[pi] = &e
		}
	}
	shapes := []struct {
		name  string
		inGap func(c string, slot mqttInflightSlotRef)
	}{
		// The session's own entry on the identifier is C (the allocation-conflict guard).
		{"admitted ordinary C", tracked(&mqttPending{kind: mqttPendingOrdinary})},
		{"pre-promotion C", tracked(&mqttPending{kind: mqttPendingHold, regPending: true})},
		{"retained C", tracked(&mqttPending{kind: mqttPendingRetained})},
		// C was allocated after the snapshot and holds no entry any more (the mint-count guard).
		{"C allocated, then outside the pending maps", func(c string, _ mqttInflightSlotRef) {
			delete(sess.pendingPublish, pi)
			sess.countMintLocked(pi) // what bumpPI records for an allocation (TestAWatchedIdentifierCountsItsAllocations)
		}},
		// C was allocated before the snapshot, and its admission was abandoned after the read: it
		// is untracked and its abandonment names it (the exclusion-instance guard).
		{"C abandoned after the read", func(c string, _ mqttInflightSlotRef) {
			delete(sess.pendingPublish, pi)
			sess.excludeIdentifierLocked(pi, subject, c)
		}},
	}
	bind := func(te *testTerminalEnv) { sess, pi, subject = te.sess, te.pi, te.subject }
	b := mqttNewInflightNonce()
	asB := func(r *mqttInflightRecord) { r.Nonce, r.Lin, r.State, r.Acq = b, b, mqttInflightPublish, 0 }
	refuted := func(t *testing.T, te *testTerminalEnv, reached *atomic.Bool) {
		t.Helper()
		if !reached.Load() {
			t.Fatal("fixture: the survivor exit never reached its install")
		}
		if _, observed := testObservedBinds(te.sess, te.pi); observed == b {
			t.Fatalf("a bind observing B was installed after the identifier went to another allocation")
		}
		testNoMintWatchLeft(t, te.sess)
	}
	for _, sh := range shapes {
		t.Run("initial read/"+sh.name, func(t *testing.T) {
			te := testNewTerminalEnv(t, "survivor-gap-read-"+nuid.Next())
			bind(te)
			te.sess.mu.Lock()
			ref := te.sess.pendingPublish[te.pi].slot
			te.sess.mu.Unlock()
			testPlantOccupant(t, te, asB)
			c, reached := testReuseInTheInstallGap(t, te, sh.inGap)
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, false)
			refuted(t, te, reached)
			// The retry reads the slot again and records the allocation that holds it now.
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, false)
			if n, observed := testObservedBinds(te.sess, te.pi); n != 1 || observed != c {
				t.Fatalf("after the retry: %d nonce-less binds, observed %q, want one observing C %q", n, observed, c)
			}
			if sh.name != "C abandoned after the read" {
				return
			}
			// Same-object recovery restores C: its abandonment's own named restriction is
			// discharged beside the observation of C, and C opens through what remains.
			te.sess.mu.Lock()
			te.sess.dischargeAbandonedAdmissionOverObservationLocked(te.pi, te.subject, c)
			te.sess.mu.Unlock()
			x := testExclusionOf(te.sess, te.pi)
			if x == nil || len(x.binds) != 1 || x.binds[0].observed != c || x.binds[0].nonce != _EMPTY_ {
				t.Fatalf("after the restore's discharge: %+v, want only the observation of C", x)
			}
			restored := &mqttPending{kind: mqttPendingOrdinary, regNonce: c, slot: ref}
			restored.slot.nonce = c
			te.sess.mu.Lock()
			h := te.sess.sendsInFlight[te.pi]
			admits := te.sess.observedExclusionAdmitsLocked(h, restored)
			hold := fmt.Sprintf("%+v", h)
			te.sess.mu.Unlock()
			if !admits {
				t.Fatalf("the restored C must open through the observation of C: hold %s", hold)
			}
		})
		t.Run("post-advance reread/"+sh.name, func(t *testing.T) {
			te := testNewTerminalEnv(t, "survivor-gap-advance-"+nuid.Next())
			bind(te)
			te.sess.mu.Lock()
			ref := te.sess.pendingPublish[te.pi].slot
			te.sess.mu.Unlock()
			te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
				seq, err := write()
				if err == nil {
					testPlantOccupant(t, te, asB)
				}
				return seq, err
			}
			_, reached := testReuseInTheInstallGap(t, te, sh.inGap)
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
			refuted(t, te, reached)
		})
		t.Run("reap in place/"+sh.name, func(t *testing.T) {
			te := testNewTerminalEnv(t, "survivor-gap-reap-"+nuid.Next())
			bind(te)
			te.sess.mu.Lock()
			ref := te.sess.pendingPublish[te.pi].slot
			te.sess.mu.Unlock()
			_, reached := testReuseInTheInstallGap(t, te, sh.inGap)
			te.failing.Store(true)
			te.failDeletes()
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
			terminal, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
			if terminal == nil || smsg == nil || terminal.State != mqttInflightPublishTerminal {
				t.Fatalf("fixture: A did not stand terminal: %+v", terminal)
			}
			testPlantOccupant(t, te, asB)
			te.failing.Store(false)
			if te.sess.recoverPublishTerminalSlot(te.c, te.subject, smsg.Sequence, terminal) {
				t.Fatal("a refused install must leave the reap not-done, so its retry reads again")
			}
			refuted(t, te, reached)
		})
		t.Run("post-delete confirmation/"+sh.name, func(t *testing.T) {
			te := testNewTerminalEnv(t, "survivor-gap-confirm-"+nuid.Next())
			bind(te)
			te.sess.mu.Lock()
			ref := te.sess.pendingPublish[te.pi].slot
			te.sess.mu.Unlock()
			var planted atomic.Bool
			te.asm.mu.Lock()
			te.asm.testInflightDelete = func(seq uint64) error {
				cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
				err := te.asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
				if err == nil && cur != nil && smsg != nil && smsg.Sequence == seq && planted.CompareAndSwap(false, true) {
					next := *cur
					asB(&next)
					if _, perr := te.asm.jsa.storeInflightCAS(te.subject, 0, &next); perr != nil {
						t.Errorf("planting B after the delete: %v", perr)
					}
				}
				return err
			}
			te.asm.mu.Unlock()
			_, reached := testReuseInTheInstallGap(t, te, sh.inGap)
			te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, true)
			if !planted.Load() {
				t.Fatal("fixture: the terminal delete never ran")
			}
			refuted(t, te, reached)
		})
	}
	// The generation moves inside the gap: the read is about a subject the session no longer owns.
	t.Run("generation change", func(t *testing.T) {
		te := testNewTerminalEnv(t, "survivor-gap-gen")
		te.sess.mu.Lock()
		ref := te.sess.pendingPublish[te.pi].slot
		gen := te.sess.gen
		te.sess.mu.Unlock()
		testPlantOccupant(t, te, asB)
		var reached atomic.Bool
		mqttTestSurvivorInstallHook.Set(func(pi uint16, subject string) {
			if pi == te.pi && subject == te.subject && reached.CompareAndSwap(false, true) {
				te.sess.mu.Lock()
				te.sess.gen = mqttNewInflightNonce()
				te.sess.mu.Unlock()
			}
		})
		t.Cleanup(func() {
			mqttTestSurvivorInstallHook.Set(nil)
			te.sess.mu.Lock()
			te.sess.gen = gen
			te.sess.mu.Unlock()
		})
		te.sess.attemptTerminalRegisterRelease(te.c, te.pi, ref, false)
		refuted(t, te, &reached)
	})
}

// testNoMintWatchLeft fails when a survivor exit returned without releasing its watch: every exit
// releases on every return, so none may remain once the exits under test have returned. Mutation
// M-survivor-watch-not-released: an exit's deferred release is dropped.
func testNoMintWatchLeft(t *testing.T, sess *mqttSession) {
	t.Helper()
	sess.mu.Lock()
	n, m := len(sess.mintWatches), sess.mintWatches
	sess.mu.Unlock()
	if n != 0 || m != nil {
		t.Fatalf("%d identifier watches left after every survivor exit returned", n)
	}
}

// A watched identifier counts its allocations, including the same identifier again after a reused
// object's allocator restart, while an unwatched one leaves nothing behind; overlapping watches
// share one count, and the watch leaves only with its last holder. Mutation
// M-survivor-mint-not-counted: bumpPI does not count.
func TestAWatchedIdentifierCountsItsAllocations(t *testing.T) {
	e := testNewInflightEnv(t, "survivor-mint-count")
	sess := e.sess
	sess.mu.Lock()
	sess.last_pi = 0
	unwatched := sess.bumpPI()
	if unwatched == 0 {
		sess.mu.Unlock()
		t.Fatal("fixture: no identifier allocated")
	}
	if sess.mintWatches != nil {
		sess.mu.Unlock()
		t.Fatalf("allocating unwatched %d retained a watch: %v", unwatched, sess.mintWatches)
	}
	pi := unwatched + 1
	first := sess.watchMintsLocked(pi)
	second := sess.watchMintsLocked(pi)
	snap := sess.survivorSnapshotLocked(pi, first)
	if first != second {
		sess.mu.Unlock()
		t.Fatal("two watches of one identifier must share its count")
	}
	if got := sess.bumpPI(); got != pi {
		sess.mu.Unlock()
		t.Fatalf("fixture: allocation returned %d, want %d", got, pi)
	}
	moved := !sess.survivorSnapshotHoldsLocked(pi, snap)
	sess.last_pi = pi - 1 // what a reused object's restart at 1 does: the same identifier is next
	delete(sess.pendingPublish, pi)
	again := sess.bumpPI()
	count := first.mints
	sess.mu.Unlock()
	if !moved {
		t.Fatalf("allocating watched %d left the snapshot holding", pi)
	}
	if again != pi || count != 2 {
		t.Fatalf("re-allocating %d (got %d): count %d, want 2", pi, again, count)
	}
	sess.releaseMintWatch(pi, first)
	sess.mu.Lock()
	kept := sess.mintWatches[pi] == second
	sess.mu.Unlock()
	if !kept {
		t.Fatal("the watch left while another exit still held it")
	}
	sess.releaseMintWatch(pi, second)
	testNoMintWatchLeft(t, sess)
}
