// Copyright 2025 The mqtt-nats-broker Authors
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
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// AN ACKNOWLEDGEMENT'S TERMINAL CLEANUP IS NEVER DROPPED (issue #100, holistic review round 1,
// finding 5; C13 order 5). Before the fix a failed `publish -> publish_terminal` advance only
// logged and a failed delete was ignored — after the entry had already been untracked — so a
// connected, idle session had no continuation at all and the identifier's fate was left to a
// later event that never has to come.
//
// The IDENTIFIER is held from the untrack until the delete is confirmed; the CAPACITY is freed
// at once, because the client's acknowledgement ended the exchange for the client.

type testTerminalEnv struct {
	*testInflightEnv
	pi      uint16
	dur     string
	sseq    uint64
	subject string
	failing atomic.Bool
	advance func(r *mqttInflightRecord, write func() (uint64, error)) (uint64, error)
	// advanced counts the terminal advances the fixture intercepted, so a scenario that depends
	// on its injection can prove the injection was reached.
	advanced atomic.Int64
	// deleteFailed counts the register deletes failDeletes refused: the same proof for the
	// delete fault.
	deleteFailed atomic.Int64
}

func testNewTerminalEnv(t *testing.T, clientID string) *testTerminalEnv {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	te := &testTerminalEnv{testInflightEnv: e}
	te.dur = e.sess.idHash + "_" + nuid.Next()
	sseq, reply := e.publishOfferedSource(t, te.dur)
	te.sseq = sseq
	// ADMITTED, as production admits an ordinary obligation: the terminal arrow is then the
	// atomic exchange-and-slot advance, and an exchange-less register's acknowledgement is refused.
	// An ordinary obligation is QoS 2, so the acknowledgement that ends it at its PUBLISH, the
	// terminal arrow this family drives, is a refused PUBREC (Rejected).
	te.pi = e.trackAdmitted(t, te.dur, te.sseq, 2, reply)
	te.subject = mqttInflightSubject(e.sess.idHash, e.sess.gen, te.pi)
	e.asm.mu.Lock()
	// A pass-through register store: tests in this family chain their own store faults onto it
	// (`store := te.asm.testInflightStore`), so it must stand even though the terminal write no
	// longer goes through it.
	e.asm.testInflightStore = func(subject string, expect uint64, r *mqttInflightRecord) (uint64, error) {
		return e.asm.jsa.storeInflightCAS(subject, expect, r)
	}
	// The terminal write is the ATOMIC ADVANCE now, which the register store seam never sees; the
	// fixture's advance hook moves onto the advance's own seam, handed the slot as the batch
	// would write it.
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.To != mqttExchangeRejected || req.Register == nil ||
			mqttInflightSubject(e.sess.idHash, req.Gen, req.Register.PI) != te.subject || te.advance == nil {
			return write()
		}
		te.advanced.Add(1)
		next := *req.Register
		next.State = mqttInflightPublishTerminal
		var out mqttOpOutcome
		seq, err := te.advance(&next, func() (uint64, error) {
			o, werr := write()
			out = o
			return o.Seq, werr
		})
		out.Seq = seq
		return out, err
	}
	e.asm.mu.Unlock()
	e.c.mqtt = &mqtt{sess: e.sess, proto: mqttProtoLevel5}
	e.sess.mu.Lock()
	e.sess.c = e.c
	e.sess.mu.Unlock()
	// The replaced connection state carries no accepted entitlement, and an ordinary acquisition
	// names the connection's own (issue #107 row 2): accept it under the serving authority again.
	testStampAcceptedConnection(t, e)
	t.Cleanup(func() {
		e.sess.mu.Lock()
		e.sess.c = nil
		e.sess.mu.Unlock()
	})
	return te
}

func (te *testTerminalEnv) failDeletes() {
	te.asm.mu.Lock()
	te.asm.testInflightDelete = func(seq uint64) error {
		if te.failing.Load() {
			te.deleteFailed.Add(1)
			return errors.New("test: the register delete could not be confirmed")
		}
		return te.asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
	}
	te.asm.mu.Unlock()
}

// identifierHeld reports the two halves separately: the identifier reserved, and the
// capacity (the pending entry) freed.
func (te *testTerminalEnv) identifierHeld() (reserved, entry bool) {
	te.sess.mu.Lock()
	defer te.sess.mu.Unlock()
	_, entry = te.sess.pendingPublish[te.pi]
	return te.sess.sendReservedLocked(te.pi), entry
}

func (te *testTerminalEnv) slot() *mqttInflightRecord {
	cur, _, _ := te.asm.jsa.loadInflightRecord(te.subject)
	return cur
}

// acknowledge drives the ending acknowledgement (a refused PUBREC) through the named path.
func (te *testTerminalEnv) acknowledge(t *testing.T, deferred bool) {
	t.Helper()
	var tok mqttSendToken
	if deferred {
		tok = te.openSection(t, te.pi, te.dur, te.sseq)
	}
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	if deferred {
		// The acknowledgement parked on the open section; its end performs the settlement.
		te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)
	}
}

func (te *testTerminalEnv) waitDischarged(t *testing.T, why string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		reserved, _ := te.identifierHeld()
		// DISCHARGED MEANS NOTHING LEFT BEHIND: no register, no identifier hold, and no source-
		// suppression owner or retired-source reading for this delivery. An owner left over from
		// a stale acquisition ordinal would suppress the source for the life of the session.
		te.sess.mu.Lock()
		owners := len(te.sess.terminalSources)
		retired := te.sess.sourceRetiredLocked(te.dur, te.sseq)
		te.sess.mu.Unlock()
		if te.slot() == nil && !reserved && owners == 0 && !retired {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the terminal cleanup never completed on an idle session: slot=%+v reserved=%v "+
				"suppression owners=%d retired=%v", why, te.slot(), reserved, owners, retired)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Mutations: M103 (no identifier hold), M104 (no continuation on failure).
func TestMQTTAcknowledgementTerminalCleanupSurvivesFailures(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		for _, fault := range []string{"advance refused", "advance landed, response lost", "delete fails"} {
			deferred, fault := deferred, fault
			path := "immediate"
			if deferred {
				path = "deferred"
			}
			t.Run(path+"/"+fault, func(t *testing.T) {
				t.Parallel()
				te := testNewTerminalEnv(t, "terminal-"+path)
				te.failing.Store(true)
				var lost atomic.Bool
				switch fault {
				case "advance refused":
					te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
						if te.failing.Load() {
							return 0, errors.New("test: the terminal advance was refused")
						}
						return write()
					}
				case "advance landed, response lost":
					te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
						seq, err := write()
						if err == nil && lost.CompareAndSwap(false, true) {
							return 0, errors.New("test: the terminal advance landed but its response was lost")
						}
						return seq, err
					}
				case "delete fails":
					te.failDeletes()
				}

				te.acknowledge(t, deferred)
				// The capacity is freed AT the acknowledgement, on both paths — before, and
				// independently of, any cleanup the acknowledgement hands off.
				if _, entry := te.identifierHeld(); entry {
					t.Fatal("the capacity must be freed at the acknowledgement: the client has completed")
				}

				// The fault must have been INJECTED before its consequences are read, and before
				// storage is restored below. On the deferred path the attempt is handed off
				// (handOffAcknowledgedPublish) and runs on the terminal-retry worker, so the
				// injection is awaited rather than assumed to have happened inside acknowledge.
				injected := func() bool {
					switch fault {
					case "advance refused":
						return te.advanced.Load() > 0
					case "advance landed, response lost":
						return lost.Load()
					default: // "delete fails"
						return te.deleteFailed.Load() > 0
					}
				}
				for deadline := time.Now().Add(5 * time.Second); !injected(); {
					if time.Now().After(deadline) {
						t.Fatalf("the fixture never reached the injection, so %q was never injected", fault)
					}
					time.Sleep(5 * time.Millisecond)
				}
				if fault == "advance landed, response lost" {
					// A LANDED advance is not a failure to survive: the release re-runs its contended
					// attempt from a fresh read, finds publish_terminal and finishes it (D3), with the
					// one advance it made. On the immediate path that happens inside the
					// acknowledgement itself, so the obligation is discharged when it returns; the
					// deferred path's dispatcher runs the same attempt, and needs no further one.
					if n := te.advanced.Load(); n != 1 {
						t.Fatalf("a landed advance must be adopted, not advanced again: %d advances", n)
					}
					if !deferred {
						reserved, _ := te.identifierHeld()
						te.sess.mu.Lock()
						owners := len(te.sess.terminalSources)
						retired := te.sess.sourceRetiredLocked(te.dur, te.sseq)
						te.sess.mu.Unlock()
						if te.slot() != nil || reserved || owners != 0 || retired {
							t.Fatalf("a landed advance must be finished within the acknowledgement: slot=%+v "+
								"reserved=%v suppression owners=%d retired=%v", te.slot(), reserved, owners, retired)
						}
					}
					te.failing.Store(false)
					te.waitDischarged(t, fault)
					if n := te.advanced.Load(); n != 1 {
						t.Fatalf("a landed advance must be adopted, not advanced again: %d advances", n)
					}
					return
				}
				reserved, entry := te.identifierHeld()
				if !reserved {
					t.Fatalf("the identifier was released while its slot still names the exchange (%s)", fault)
				}
				if entry {
					t.Fatal("the capacity must be freed at the acknowledgement: the client has completed")
				}
				if te.slot() == nil {
					t.Fatalf("the slot must still exist while the %s", fault)
				}

				te.failing.Store(false)
				te.waitDischarged(t, fault)
			})
		}
	}
}

// A LIVE ACTION on the slot waits: no delete under a holder, then cleanup once it clears.
func TestMQTTAcknowledgementTerminalCleanupWaitsForALiveAction(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-held")
	peer := mqttNewInflightNonce()
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		// A holder acquires the slot between the continuation's read and its advance: the
		// token lands on the unanswered PUBLISH, so the batch — conditioned on the read — is
		// refused, and every later attempt must find the token and write nothing.
		cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
		held := *cur
		held.ActionToken, held.ActionClaim, held.ActionClaimSeq = peer, held.Claim, held.ClaimSeq
		if _, err := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &held); err != nil {
			t.Errorf("installing the holder's token: %v", err)
		}
		return write()
	}
	te.acknowledge(t, false)

	time.Sleep(mqttActionReconcileDelay + time.Second) // an enrolled attempt has certainly run
	cur := te.slot()
	if cur == nil || cur.ActionToken != peer || cur.State != mqttInflightPublish {
		t.Fatalf("terminal cleanup acted under a live action: %+v", cur)
	}
	if n := te.advanced.Load(); n != 1 {
		t.Fatalf("the continuation attempted %d advances; under a live token it must write nothing after the first", n)
	}
	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatal("the identifier was released while a holder still acts on the slot")
	}

	// The holder drains.
	te.advance = nil
	cleared := *cur
	cleared.ActionToken, cleared.ActionClaim, cleared.ActionClaimSeq = _EMPTY_, _EMPTY_, 0
	_, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
	if _, err := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &cleared); err != nil {
		t.Fatalf("draining the holder's token: %v", err)
	}
	te.waitDischarged(t, "after the holder drained")
}

// A SUCCESSOR transmission is not this acknowledgement's to finish: the continuation stops,
// leaves it alone, and releases its own hold. Mutation M105: compare only nonce and source.
func TestMQTTAcknowledgementTerminalCleanupLeavesASuccessor(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-successor")
	te.failing.Store(true)
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		if te.failing.Load() {
			return 0, errors.New("test: the terminal advance was refused")
		}
		return write()
	}
	te.acknowledge(t, false)
	if te.advanced.Load() == 0 {
		t.Fatal("the fixture never reached the terminal advance, so no refusal was injected")
	}

	// A successor transmission of the same allocation lands before the retry.
	cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
	succ := *cur
	succ.Acq = cur.Acq + 1
	if _, err := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &succ); err != nil {
		t.Fatalf("installing the successor: %v", err)
	}
	te.failing.Store(false)
	te.waitSourceOwnerGone(t) // M-C55-survivor: done must not strand suppression.

	// THE OBLIGATION IS DISCHARGED; THE IDENTIFIER IS NOT RELEASED (issue #100, plan revision 16
	// D11, holistic review round 7). The continuation stops retrying — the record is a
	// SUCCESSOR and is not this obligation's to touch — but a successor's identifier is not
	// ours to free either, so the exclusion is handed off with the hold. Waiting for the
	// identifier to become allocatable here required the state C-IV exists to prevent.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, entry := te.identifierHeld(); !entry {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the continuation never discharged its own obligation")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatalf("packet identifier %d was released over a SURVIVING successor", te.pi)
	}
	after := te.slot()
	if after == nil || after.Acq != succ.Acq || after.State != mqttInflightPublish {
		t.Fatalf("the successor must be untouched: %+v", after)
	}
}

// A SUCCESSOR AT THE SAME ALLOCATION IS STILL ANOTHER EXCHANGE (issue #107 WP-F W2, row C5/M8).
// The continuation's identity is the whole transmission - exchange nonce, lineage AND
// allocation - so a register on this identifier whose Acq happens to equal the answered one but
// whose nonce and lineage differ is not this acknowledgement's to terminalize: its exchange is
// not the one the client answered, and the answered exchange stays where the acknowledgement
// found it until the continuation that owns it is told otherwise.
//
// BOUNDARY HARDENING: the successor is PLANTED by a raw register CAS on the same subject. On the
// production route a different exchange cannot occupy this (generation, identifier) while the
// answered one is unended - one unended obligation per (gen, PI), enforced by
// checkIdentifierExclusivity and the allocator's bumpPI/holdsPI - so this pins the comparison,
// not a reachable schedule. Mutations (M8): the identity clauses at the continuation's
// survivor test reduced to Acq-only, or to matchesRecord-only.
func TestMQTTAcknowledgementTerminalCleanupLeavesASameAllocationSuccessor(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-successor-same-acq")
	te.failing.Store(true)
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		if te.failing.Load() {
			return 0, errors.New("test: the terminal advance was refused")
		}
		return write()
	}
	te.acknowledge(t, false)
	if te.advanced.Load() == 0 {
		t.Fatal("the fixture never reached the terminal advance, so no refusal was injected")
	}

	// The answered exchange as the refused advance left it: still at PUBLISH.
	cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
	if cur == nil || cur.Lin == _EMPTY_ {
		t.Fatalf("the admitted register names no exchange: %+v", cur)
	}
	answered := cur.Lin
	x0, x0seq, err := te.asm.jsa.loadOutboundExchange(te.sess.id, te.asm.sessStreamEpoch, te.sess.gen, answered)
	if err != nil || x0.Phase != mqttExchangePublish {
		t.Fatalf("the answered exchange must still stand at PUBLISH after the refused advance: %+v err=%v", x0, err)
	}

	// The planted successor: the SAME allocation, another exchange identity.
	succ := *cur
	succ.Nonce = mqttNewInflightNonce()
	succ.Lin = mqttNewInflightNonce()
	succSeq, err := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &succ)
	if err != nil {
		t.Fatalf("installing the successor: %v", err)
	}
	if succ.Acq != cur.Acq {
		t.Fatalf("the fixture must plant the SAME allocation: %d != %d", succ.Acq, cur.Acq)
	}
	advancesAtPlant := te.advanced.Load()
	te.failing.Store(false)
	te.waitSourceOwnerGone(t)

	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, entry := te.identifierHeld(); !entry {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the continuation never discharged its own obligation")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatalf("packet identifier %d was released over a SURVIVING successor", te.pi)
	}
	// TARGET: the answered exchange is unchanged at PUBLISH, and the successor register is
	// untouched - same stored sequence, same identity, same phase.
	x1, x1seq, err := te.asm.jsa.loadOutboundExchange(te.sess.id, te.asm.sessStreamEpoch, te.sess.gen, answered)
	if err != nil || x1.Phase != mqttExchangePublish || x1seq != x0seq {
		t.Fatalf("the answered exchange was advanced through a successor's register: %+v seq=%d (was %d) err=%v",
			x1, x1seq, x0seq, err)
	}
	after, asmsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
	if after == nil || asmsg == nil || asmsg.Sequence != succSeq || after.Nonce != succ.Nonce ||
		after.Lin != succ.Lin || after.Acq != succ.Acq || after.State != mqttInflightPublish {
		t.Fatalf("the same-allocation successor must be untouched: %+v (planted %+v at %d)", after, succ, succSeq)
	}
	if _, _, err := te.asm.jsa.loadOutboundExchange(te.sess.id, te.asm.sessStreamEpoch, te.sess.gen, succ.Lin); err == nil {
		t.Fatal("an exchange was written for the planted successor's lineage")
	}
	// TARGET: no terminal advance was ATTEMPTED over the survivor. A continuation that compared
	// only the allocation would go on to advance through the successor's register, and that
	// advance - naming a lineage with no exchange - fails without moving anything, so the
	// unchanged records above cannot tell it apart; the attempt itself can.
	time.Sleep(mqttActionReconcileDelay + time.Second)
	if n := te.advanced.Load(); n != advancesAtPlant {
		t.Fatalf("the continuation attempted %d terminal advance(s) through a same-allocation successor's register",
			n-advancesAtPlant)
	}
}

// WORKER ADMISSION CLOSED: the obligation is handed to the shutdown registry and finished by
// the final pass. Mutation M106: drop the hand-off.
func TestMQTTAcknowledgementTerminalCleanupReachesTheFinalPass(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-shutdown")
	te.failing.Store(true)
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		if te.failing.Load() {
			return 0, errors.New("test: the terminal advance was refused")
		}
		return write()
	}
	te.s.closeWillDispatch() // shutdown Phase 2: no new workers
	te.acknowledge(t, false)
	if te.advanced.Load() == 0 {
		t.Fatal("the fixture never reached the terminal advance, so no refusal was injected")
	}

	te.s.owedTerminalsMu.Lock()
	owed := len(te.s.owedTerminals)
	te.s.owedTerminalsMu.Unlock()
	if owed != 1 {
		t.Fatalf("a refused admission must hand the cleanup to the shutdown registry, got %d", owed)
	}
	te.failing.Store(false)
	te.s.finishOwedTerminals()
	if reserved, _ := te.identifierHeld(); te.slot() != nil || reserved {
		t.Fatalf("the final pass must finish the cleanup: slot=%+v reserved=%v", te.slot(), reserved)
	}
}

// Recovery's enrolment carries NO acknowledgement, so it may never terminalize an ordinary
// PUBLISH slot. Mutation M107: ignore the acknowledged flag.
func TestMQTTTerminalCleanupNeverTerminalizesWithoutEvidence(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-no-evidence")
	cur, smsg, _ := te.asm.jsa.loadInflightRecord(te.subject)
	ref := mqttSlotRefFromRecord(te.subject, smsg.Sequence, cur)
	if !te.sess.attemptTerminalRegisterRelease(te.c, te.pi, *ref, false) {
		t.Fatal("an unacknowledged PUBLISH slot is not this continuation's: the attempt must discharge")
	}
	after := te.slot()
	if after == nil || after.State != mqttInflightPublish {
		t.Fatalf("a PUBLISH slot was terminalized with no acknowledgement behind it: %+v", after)
	}
}

// A RECOVERED TERMINAL RECORD RESERVES ONLY ITS OWN IDENTIFIER, AND ITS CLEANUP RELEASES IT
// (issue #100, holistic review round 2, finding 3). Recovery meets a `publish_terminal` register whose
// delete fails. It used to reserve the identifier OPAQUE, which marks the whole identifier space
// incomplete — and the continuation that later confirmed the delete had nothing to undo that
// with, so a finite storage fault withheld every new outbound QoS 1/2 allocation until the next
// reconnect. The reservation is now the identity-bound terminal hold the continuation releases.
//
// Mutations: M114 (no hold installed), M115 (reserve opaque, as round 2 found it), M116 (no
// continuation armed).
func TestMQTTRecoveredTerminalRecordReleasesItsReservation(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-recovered")
	te.transmit(t, te.pi, te.dur, te.sseq, true)
	te.waitMarkerAbsent(t, te.pi)
	// The register as a crash leaves it: the acknowledgement recorded the phase and the delete
	// never landed.
	var cur *mqttInflightRecord
	var smsg *StoredMsg
	deadline := time.Now().Add(5 * time.Second)
	for {
		var err error
		cur, smsg, err = te.asm.jsa.loadInflightRecord(te.subject)
		if err == nil && cur != nil && cur.ActionToken == _EMPTY_ {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the transmission's action never drained: rec=%+v err=%v", cur, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	terminal := *cur
	testAdvanceTerminalPair(t, te.testInflightEnv, te.subject, smsg.Sequence, &terminal)
	te.forgetInMemory()
	te.sess.mu.Lock()
	te.sess.sendsInFlight = nil
	te.sess.mu.Unlock()

	te.failDeletes()
	te.failing.Store(true)
	if _, err := te.sess.recoverInflightRegisters(te.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}
	if te.slot() == nil {
		t.Fatal("the fixture must reach the unresolved branch: the terminal record was deleted")
	}
	te.sess.mu.Lock()
	reserved := te.sess.sendReservedLocked(te.pi)
	next := te.sess.bumpPI()
	te.sess.mu.Unlock()
	// THE TWO HALVES, MEASURED APART. The identifier this record names is not re-mintable, and
	// every OTHER identifier still is: an opaque reservation fails the second, a missing
	// reservation the first.
	if next == te.pi {
		t.Fatalf("allocation minted %d, the identifier its own terminal record still names", te.pi)
	}
	if next == 0 {
		t.Fatal("allocation is withheld for the whole session by one terminal record")
	}
	if !reserved {
		t.Fatalf("identifier %d is not reserved while its terminal record still names the exchange", te.pi)
	}

	te.failing.Store(false)
	te.waitDischarged(t, "recovered terminal record")
	te.sess.mu.Lock()
	incomplete := te.sess.piSpaceIncomplete
	te.sess.mu.Unlock()
	if incomplete {
		t.Fatal("allocation is still withheld after the terminal cleanup was confirmed")
	}
}

// A SUCCESSOR THAT ARRIVES INSIDE THE CAS IS NOT TERMINALIZED (issue #100, holistic review round 3,
// finding 1). The acknowledgement's continuation checks the transmission identity on its own
// read, but casInflightSlot refreshes its base on every internal attempt: the caller reads
// transmission k, a peer acquires k+1, and the CAS's own load returns that successor — whose
// identifier, nonce and source all match, because matchesRecord deliberately omits the counter.
// Writing `publish_terminal` there records that the client answered a transmission it never
// saw, and the delete that terminal authority licenses follows.
//
// The fixture installs the successor BETWEEN the continuation's read and its write — on the
// atomic path, from inside the advance's own seam, before the batch commits; the batch is still
// conditioned on the record as read. That is the only window that matters:
// TestMQTTAcknowledgementTerminalCleanupLeavesASuccessor installs it before the outer read,
// where the caller's own check already catches it.
//
// Mutation M119: drop the acknowledged arrow's identity predicate.
func TestMQTTAcknowledgementTerminalCleanupLeavesASuccessorRacingTheCAS(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-cas-successor")
	var installed atomic.Int64
	var succAcq uint64
	var refused atomic.Bool
	nonce := te.slot().Lin
	te.advance = func(_ *mqttInflightRecord, write func() (uint64, error)) (uint64, error) {
		if installed.CompareAndSwap(0, 1) {
			cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
			if err != nil || cur == nil || smsg == nil {
				t.Errorf("reading the slot to install the successor: %v", err)
				return write()
			}
			succ := *cur
			succ.Acq = cur.Acq + 1
			succAcq = succ.Acq
			if _, werr := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &succ); werr != nil {
				t.Errorf("installing the successor: %v", werr)
			}
			seq, werr := write()
			if werr != nil {
				refused.Store(true) // THE ORDER: the successor landed first, so the batch lost
			}
			return seq, werr
		}
		return write()
	}

	te.acknowledge(t, false)

	// THE OBLIGATION IS DISCHARGED; THE IDENTIFIER IS NOT RELEASED (issue #100, plan revision 16
	// D11, holistic review round 7). The continuation stops retrying — the record is a
	// SUCCESSOR and is not this obligation's to touch — but a successor's identifier is not
	// ours to free either, so the exclusion is handed off with the hold. Waiting for the
	// identifier to become allocatable here required the state C-IV exists to prevent.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, entry := te.identifierHeld(); !entry {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the continuation never discharged its own obligation")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatalf("packet identifier %d was released over a SURVIVING successor", te.pi)
	}
	if installed.Load() == 0 {
		t.Fatal("the fixture never reached the advance: no successor was installed")
	}
	if !refused.Load() {
		t.Fatal("the batch was not refused although the successor landed before it committed")
	}
	sess := te.sess
	if x, _, xerr := sess.jsa.loadOutboundExchange(sess.id, te.asm.sessStreamEpoch, sess.gen, nonce); xerr != nil ||
		x == nil || x.Phase != mqttExchangePublish {
		t.Fatalf("the exchange must still stand at PUBLISH: its answer named a transmission the successor replaced: %+v (%v)", x, xerr)
	}
	after := te.slot()
	if after == nil {
		t.Fatal("the successor was DELETED: terminal authority was recorded for a transmission the acknowledgement never named")
	}
	if after.Acq != succAcq || after.State != mqttInflightPublish {
		t.Fatalf("the successor must be untouched, got %+v (want Acq %d, still publish)", after, succAcq)
	}
	te.waitSourceOwnerGone(t) // M-C55-survivor-CAS: the racing exit owes the same discharge.
}

// AN ACKNOWLEDGEMENT AFTER AN ADOPTED RETRANSMISSION STILL CLEANS UP (issue #100 C-I, holistic
// review round 5, finding 1). A retransmission acquires the action again — the counter advances
// on the record — and its CAS response is lost. The section adopts the landed token for
// cleanup, but if the ENTRY keeps the pre-acquisition counter, the PUBACK for the outstanding
// PUBLISH stamps its completion evidence with an identity the slot no longer carries: the
// terminal continuation reads its own exchange as a successor, releases the identifier hold and
// drops the cleanup, leaving a nonterminal register with nothing owed to it.
//
// Mutation M124: adopt the landed acquisition without reconciling its counter.
func TestMQTTAcknowledgementAfterAnAdoptedRetransmissionStillCleansUp(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-adopted")
	cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("the fixture needs its register: %+v %v", cur, err)
	}
	ref := mqttSlotRefFromRecord(te.subject, smsg.Sequence, cur)
	if ref == nil {
		t.Fatal("the seeded slot must yield a reference")
	}
	before := cur.Acq

	// The retransmission's acquisition LANDS and loses its response.
	tok := mqttSendToken{token: mqttNewInflightNonce(), slot: *ref}
	lost := testLoseNextAcquisitionResponse(t, te.testInflightEnv)
	if te.sess.acquirePublishAction(te.c, te.pi, &tok) {
		t.Fatal("an acquisition whose response was lost must not authorize a transmission")
	}
	if !lost.Load() {
		t.Fatal("the fixture never lost an acquisition response, so nothing here is tested")
	}
	after, _, _ := te.asm.jsa.loadInflightRecord(te.subject)
	if after == nil || after.Acq != before+1 {
		t.Fatalf("the acquisition must have landed on the record: %+v", after)
	}
	// THE ADOPTION'S OWN HALF, measured before the drain can repair it: the section and its
	// entry must already name the transmission the record carries.
	if tok.slot.acq != before+1 {
		t.Fatalf("the adopted section still names counter %d, want the landed %d", tok.slot.acq, before+1)
	}
	te.sess.mu.Lock()
	entryAcq := uint64(0)
	if ack := te.sess.pendingPublish[te.pi]; ack != nil {
		entryAcq = ack.slot.acq
	}
	te.sess.mu.Unlock()
	if entryAcq != before+1 {
		t.Fatalf("the entry still stamps counter %d, want the landed %d: its own acknowledgement "+
			"would read as a successor's", entryAcq, before+1)
	}
	if !te.sess.drainPublishAction(te.c, tok) {
		t.Fatal("the adopted token must drain at the section's end")
	}

	// And now the client acknowledges the exchange.
	te.acknowledge(t, false)
	te.waitDischarged(t, "acknowledgement after an adopted retransmission")
}

// THE DRAIN RECONCILES WHAT THE ADOPTION COULD NOT (issue #100 C-I, holistic review round 5,
// finding 1, second half). When the resolving read is unavailable, the adoption keeps its
// cleanup mark but learns nothing: the section and its entry still name the pre-acquisition
// counter. The section's own drain is then the first reader of the landed one, and it owes the
// same write-back — otherwise the acknowledgement that follows stamps an identity the slot no
// longer carries and its terminal cleanup is dropped.
//
// Mutation M124b: let the drain clear the token without reconciling the counter.
func TestMQTTDrainReconcilesAnUnresolvedAcquisitionsCounter(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-drain-reconcile")
	cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("the fixture needs its register: %+v %v", cur, err)
	}
	ref := mqttSlotRefFromRecord(te.subject, smsg.Sequence, cur)
	if ref == nil {
		t.Fatal("the seeded slot must yield a reference")
	}
	before := cur.Acq

	tok := mqttSendToken{token: mqttNewInflightNonce(), slot: *ref}
	lost := testLoseNextAcquisitionResponse(t, te.testInflightEnv)
	var reading atomic.Bool
	reading.Store(true)
	te.asm.mu.Lock()
	load := te.asm.testInflightLoad
	te.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		// Only AFTER the acquisition has landed: its own pre-read must succeed.
		if lost.Load() && reading.Load() && subj == te.subject {
			return nil, nil, errors.New("test: the resolving read is unavailable")
		}
		if load != nil {
			return load(subj)
		}
		return te.asm.jsa.loadInflightRecord(subj)
	}
	te.asm.mu.Unlock()

	if te.sess.acquirePublishAction(te.c, te.pi, &tok) {
		t.Fatal("an acquisition whose response was lost must not authorize a transmission")
	}
	if !lost.Load() {
		t.Fatal("the fixture never lost an acquisition response, so nothing here is tested")
	}
	if !tok.actionHeld {
		t.Fatal("an indeterminate resolution must KEEP the section's cleanup ownership")
	}
	if tok.slot.acq != before {
		t.Fatalf("the fixture must leave the section STALE (counter %d), or the drain's half is "+
			"not what is being tested", before)
	}

	reading.Store(false) // storage recovers, and the drain is the first to read the landed counter
	if !te.sess.drainPublishAction(te.c, tok) {
		t.Fatal("the adopted token must drain once storage is back")
	}
	te.sess.mu.Lock()
	entryAcq := uint64(0)
	if ack := te.sess.pendingPublish[te.pi]; ack != nil {
		entryAcq = ack.slot.acq
	}
	te.sess.mu.Unlock()
	if entryAcq != before+1 {
		t.Fatalf("the entry still stamps counter %d, want the landed %d", entryAcq, before+1)
	}

	te.acknowledge(t, false)
	te.waitDischarged(t, "acknowledgement after a drain-reconciled acquisition")
}

// AN ACKNOWLEDGEMENT PARKED ON AN UNRESOLVED SECTION BINDS LATER, NOT WRONGLY (issue #100, holistic
// review round 6, finding 1). A retransmission's acquisition lands and loses its response, and
// reads stay unavailable through the section's end: the drain cannot resolve, so the entry the
// settlement untracks may already be one counter behind the record. Binding the acknowledged
// cleanup there stamps an identity the slot has moved past — the continuation then reads its own
// exchange as a successor, releases the identifier hold and drops the obligation, and the later
// drain has no resident entry left to repair.
//
// The obligation therefore rides the TOKEN until whoever resolves it — here the shutdown's own
// final pass — binds it to the record in hand.
//
// Mutation M128: bind the acknowledged cleanup at the settlement regardless of resolution.
func TestMQTTParkedAcknowledgementBindsWhenTheActionResolves(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-unresolved-park")
	tok := te.openSection(t, te.pi, te.dur, te.sseq)
	lost := testLoseNextAcquisitionResponse(t, te.testInflightEnv)
	var reading atomic.Bool
	reading.Store(true)
	te.asm.mu.Lock()
	load := te.asm.testInflightLoad
	te.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		// Only AFTER the acquisition has landed: its own pre-read must succeed.
		if lost.Load() && reading.Load() && subj == te.subject {
			return nil, nil, errors.New("test: reads are unavailable")
		}
		if load != nil {
			return load(subj)
		}
		return te.asm.jsa.loadInflightRecord(subj)
	}
	te.asm.mu.Unlock()

	if te.sess.acquirePublishAction(te.c, te.pi, &tok) {
		t.Fatal("an acquisition whose response was lost must not authorize a transmission")
	}
	if !lost.Load() {
		t.Fatal("the fixture never lost an acquisition response, so nothing here is tested")
	}

	// The client acknowledges while the section is still open, so the settlement is parked.
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)

	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatal("an acknowledgement whose cleanup is not yet bound must keep its identifier")
	}
	if slot := te.slot(); slot == nil {
		t.Fatal("the register must survive an unresolved section: nothing has confirmed its delete")
	}

	reading.Store(false)    // storage recovers...
	te.s.finishOwedDrains() // ...and the final pass resolves the token that carries the obligation
	te.waitDischarged(t, "acknowledgement parked on an unresolved section")
}

// A PRESERVED REWRITE IS NOT A CONFIRMED RELEASE (issue #100, holistic review round 6, finding 4).
// recoverPublishTerminalSlot used the BOOLEAN reap wrapper, which reports success for a
// same-identity rewrite — and an exact-sequence delete reads an ALREADY-ABSENT sequence as
// success too, so a rewrite that outran the delete looked identical to a clean one. Reporting
// success there released the identifier hold and scheduled nothing, leaving a `publish_terminal`
// record with no continuation at all.
//
// Nothing is stubbed: the rewrite is a real CAS at a new sequence, and the caller is given the
// sequence it observed BEFORE it — which is exactly the stale view the schedule produces.
//
// Mutation M131: report success from the boolean wrapper again.
func TestMQTTRecoverPublishTerminalSlotRefusesAPreservedRewrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		rewrite         bool
		rewriteAtDelete bool
		wantClosed      bool
	}{
		{name: "a same-identity rewrite outran the delete", rewrite: true},
		// The one the classified outcome alone cannot catch: the rewrite lands INSIDE the
		// gate, between its load and its delete, so the exact-sequence delete finds its
		// sequence already absent and reports success. Only re-reading the subject tells
		// that apart from a clean release.
		{name: "a rewrite landed between the load and the delete", rewriteAtDelete: true},
		{name: "the subject is genuinely clear", wantClosed: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			te := testNewTerminalEnv(t, "terminal-rewrite-"+strings.ReplaceAll(tc.name, " ", "")[:12])
			cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
			if err != nil || cur == nil || smsg == nil {
				t.Fatalf("the fixture needs its register: %+v %v", cur, err)
			}
			terminal := *cur
			observed := testAdvanceTerminalPair(t, te.testInflightEnv, te.subject, smsg.Sequence, &terminal)
			if tc.rewrite {
				// A retirement mark or custody write of the SAME exchange lands between the
				// caller's observation and its delete: same identity, new sequence.
				// The same record at a NEW sequence: what a custody write or a mark looks
				// like from here. The body is unchanged on purpose — the identity is what
				// this test is about, not the content.
				moved := terminal
				if _, werr := te.asm.jsa.storeInflightCAS(te.subject, observed, &moved); werr != nil {
					t.Fatalf("installing the rewrite: %v", werr)
				}
			}

			if tc.rewriteAtDelete {
				// The rewrite lands while the gate is between its load and its delete.
				var once atomic.Bool
				te.asm.mu.Lock()
				te.asm.testInflightDelete = func(seq uint64) error {
					if once.CompareAndSwap(false, true) {
						moved := terminal
						if _, werr := te.asm.jsa.storeInflightCAS(te.subject, observed, &moved); werr != nil {
							t.Errorf("installing the interleaved rewrite: %v", werr)
						}
					}
					return te.asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
				}
				te.asm.mu.Unlock()
			}

			got := te.sess.recoverPublishTerminalSlot(te.c, te.subject, observed, &terminal)
			if got != tc.wantClosed {
				t.Fatalf("recoverPublishTerminalSlot = %v, want %v: a record still occupying the "+
					"subject under our own identity is not a confirmed release", got, tc.wantClosed)
			}
			after := te.slot()
			if (tc.rewrite || tc.rewriteAtDelete) && after == nil {
				t.Fatal("the rewritten record was deleted on a stale sequence")
			}
			if !tc.rewrite && !tc.rewriteAtDelete && after != nil {
				t.Fatalf("the register survived a confirmed release: %+v", after)
			}
		})
	}
}

// AN UNREADABLE OCCUPANT IS NOT A CLEARED SUBJECT (issue #100, holistic review round 7, finding 4).
// The loader reports a present-but-unattributable record as a nil record with a non-nil stored
// message, and the post-delete confirmation read treated that as proof the subject was clear:
// the identifier hold was released and no continuation was scheduled, over a record a rewrite
// may have left racing the delete.
//
// Mutation M133: read an unreadable occupant as a cleared subject again.
func TestMQTTRecoverPublishTerminalSlotRefusesAnUnreadableConfirmation(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "terminal-unreadable")
	cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("the fixture needs its register: %+v %v", cur, err)
	}
	terminal := *cur
	observed := testAdvanceTerminalPair(t, te.testInflightEnv, te.subject, smsg.Sequence, &terminal)

	// After the delete lands, the subject reads as PRESENT BUT UNREADABLE.
	var gone atomic.Bool
	te.asm.mu.Lock()
	te.asm.testInflightDelete = func(seq uint64) error {
		derr := te.asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
		gone.Store(true)
		return derr
	}
	te.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		if subj == te.subject && gone.Load() {
			return nil, &StoredMsg{Sequence: observed + 1, Subject: subj}, nil
		}
		return te.asm.jsa.loadInflightRecord(subj)
	}
	te.asm.mu.Unlock()

	if te.sess.recoverPublishTerminalSlot(te.c, te.subject, observed, &terminal) {
		t.Fatal("an unreadable occupant was read as a confirmed release: the identifier hold " +
			"would be freed and no continuation scheduled over a record nothing can interpret")
	}
	if !gone.Load() {
		t.Fatal("the delete was never reached; the unreadable confirmation was not exercised")
	}
}

// testUnresolvedSection opens a section, lets its acquisition LAND and lose its response, and
// keeps reads unavailable so the section's own drain cannot resolve it. It returns the token
// and a func that restores reads.
func testUnresolvedSection(t *testing.T, te *testTerminalEnv) (mqttSendToken, func()) {
	t.Helper()
	tok := te.openSection(t, te.pi, te.dur, te.sseq)
	lost := testLoseNextAcquisitionResponse(t, te.testInflightEnv)
	var reading atomic.Bool
	reading.Store(true)
	te.asm.mu.Lock()
	load := te.asm.testInflightLoad
	te.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		if lost.Load() && reading.Load() && subj == te.subject {
			return nil, nil, errors.New("test: reads are unavailable")
		}
		if load != nil {
			return load(subj)
		}
		return te.asm.jsa.loadInflightRecord(subj)
	}
	te.asm.mu.Unlock()
	if te.sess.acquirePublishAction(te.c, te.pi, &tok) {
		t.Fatal("an acquisition whose response was lost must not authorize a transmission")
	}
	if !lost.Load() {
		t.Fatal("the fixture never lost an acquisition response, so nothing here is tested")
	}
	return tok, func() { reading.Store(false) }
}

// AN ACKNOWLEDGEMENT ARRIVING AFTER THE SECTION CLOSED IS BOUND BY THE SAME CELL (issue #100,
// holistic review round 7, finding 1). The token-keyed hand-off covered only acknowledgements
// parked inside an open section; one arriving afterwards took the immediate path and captured
// the entry's stale counter.
//
// Mutation M134: bypass the cell on the immediate path.
func TestMQTTAcknowledgementAfterSectionEndBindsThroughTheCell(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "cell-after-section")
	tok, restoreReads := testUnresolvedSection(t, te)
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)

	// The client acknowledges AFTER the section closed, while the acquisition is unresolved.
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	if slot := te.slot(); slot == nil {
		t.Fatal("nothing may have deleted the register while the acquisition was unresolved")
	}
	restoreReads()
	te.s.finishOwedDrains() // the resolver publishes, and its publication claims the cleanup
	te.waitDischarged(t, "acknowledgement after section end")
}

// A RESOLUTION THAT COMPLETES FIRST IS NOT LOST (issue #100, holistic review round 7, finding 2).
// The hand-off had a lost wakeup: the resolver could finish between the failed section-end
// drain and the registration, leaving the registration with nothing to consume it. The cell
// retains the result instead, so the LATE registrant claims the continuation.
//
// Mutation M135: drop the claim from the registration side.
func TestMQTTResolutionBeforeRegistrationStillRunsTheCleanup(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "cell-resolve-first")
	tok, restoreReads := testUnresolvedSection(t, te)
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)

	// The resolver runs BEFORE any acknowledgement registers.
	restoreReads()
	te.s.finishOwedDrains()

	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	// PROMPTLY, and the bound is what makes this test about the REGISTRANT's claim: the
	// resolver has already run and published, so if registration does not claim the
	// continuation, the only thing left that would is the drain reconciler's next attempt —
	// a whole mqttActionReconcileDelay away. A generous window would accept that and prove
	// nothing about the pair.
	deadline := time.Now().Add(mqttActionReconcileDelay / 2)
	for {
		reserved, _ := te.identifierHeld()
		if te.slot() == nil && !reserved {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the acknowledgement did not claim the continuation its resolution had " +
				"already made runnable: the cleanup waited for another resolver pass")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// THE CONTINUATION IS CLAIMED EXACTLY ONCE (issue #100, Codex's design ruling). Both publishers
// write to the same cell, and either order completes the pair — but only one of them may run
// the cleanup, or an acknowledged exchange gets two continuations racing the same delete.
//
// Mutation M138: drop the claimed guard.
func TestAckResolutionClaimsTheContinuationExactlyOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		order []string
	}{
		{name: "resolution then registration", order: []string{"publish", "register", "publish", "register"}},
		{name: "registration then resolution", order: []string{"register", "publish", "register", "publish"}},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sess := &mqttSession{}
			ref := mqttInflightSlotRef{
				name: mqttInflightName{pi: 7}, nonce: "xxxxxxxxxxxxxxxxxxxxxx",
				dur: "SRC", sseq: 41, acq: 1,
			}
			ref.name.subject = mqttInflightStreamSubjectPrefix + "abcdefgh.gggggggggggggggggggggg.7"
			res := &mqttAckResolution{ref: ref}
			runs := 0
			sess.mu.Lock()
			const attempt = "this-sections-token"
			sess.markAckResolutionPendingLocked(res, attempt)
			for _, step := range tc.order {
				var run bool
				if step == "publish" {
					run, _, _ = sess.publishAckResolutionLocked(res, ref, true, attempt)
				} else {
					run, _ = sess.registerAckCleanupLocked(res, 7)
				}
				if run {
					runs++
				}
			}
			sess.mu.Unlock()
			if runs != 1 {
				t.Fatalf("the continuation was claimed %d times, want exactly 1", runs)
			}
		})
	}
}

// A FOREIGN SUCCESSOR IS NEVER TERMINALIZED ON OUR ACKNOWLEDGEMENT (issue #100 C-I, holistic review
// round 7, finding 3). The drain can find a DIFFERENT token on the slot — a peer acquired it —
// and that observation says nothing about which acquisition we owned. Adopting its counter let
// a predecessor's acknowledgement terminalize the successor; the cleanup must instead discharge
// by releasing its OWN hold, leaving the successor untouched.
//
// Mutation M136: publish the observed identity when the token is foreign.
func TestMQTTForeignSuccessorIsNotTerminalizedByOurAcknowledgement(t *testing.T) {
	t.Parallel()
	for _, drained := range []bool{false, true} {
		drained := drained
		name := "the peer's action is live"
		if drained {
			name = "the peer has already drained"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testForeignSuccessorSurvives(t, drained)
		})
	}
}

// testForeignSuccessorSurvives is the body of the case above, run with the peer's action live
// and with it already DRAINED. The drained variant is the one Codex's ruling turned on: no live
// token is present, so nothing but C-I's evidence binding stands between a predecessor's
// acknowledgement and a successor the client may still owe an answer for — the failed-PUBREC
// schedule.
func testForeignSuccessorSurvives(t *testing.T, peerDrained bool) {
	t.Helper()
	suffix := "live"
	if peerDrained {
		suffix = "drained"
	}
	te := testNewTerminalEnv(t, "cell-foreign-succ-"+suffix)
	tok, restoreReads := testUnresolvedSection(t, te)
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}

	// A PEER acquires the same allocation: same subject and nonce, a higher counter, and a
	// token that is not ours.
	cur, smsg, err := te.asm.jsa.loadInflightRecord(te.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("reading the slot: %+v %v", cur, err)
	}
	peer := *cur
	peer.Acq++
	if peerDrained {
		// ALREADY DRAINED: no token at a higher counter. Nothing but C-I's evidence binding
		// stands between our acknowledgement and this transmission, which is the schedule
		// Codex's ruling turned on — the client may still owe an answer for it.
		peer.ActionToken, peer.ActionClaim, peer.ActionClaimSeq = _EMPTY_, _EMPTY_, 0
	} else {
		peer.ActionToken = mqttNewInflightNonce()
		peer.ActionClaim, peer.ActionClaimSeq = peer.Claim, peer.ClaimSeq
	}
	if _, werr := te.asm.jsa.storeInflightCAS(te.subject, smsg.Sequence, &peer); werr != nil {
		t.Fatalf("installing the peer's acquisition: %v", werr)
	}

	restoreReads()
	te.s.finishOwedDrains() // our drain observes a FOREIGN token and publishes nothing

	// THE OBLIGATION IS DISCHARGED; THE IDENTIFIER IS NOT RELEASED (issue #100, plan revision 16
	// D11, holistic review round 7). This assertion is a CONTRACT CORRECTION, not a loosened
	// one: the earlier version waited for the identifier to become unreserved and so required
	// the very state C-IV exists to prevent — a peer is transmitting under that identifier
	// right now, and our acknowledgement says nothing about its transmission. The
	// successor-survives assertions below are unchanged.
	//
	// What ends is our TERMINAL CLEANUP's entry: the obligation is not ours to retry, because
	// the record is not ours. What remains is the identifier's exclusion, handed off because
	// the subject is provably occupied by somebody else.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, entry := te.identifierHeld()
		if !entry {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("our acknowledgement's entry was never discharged against the foreign successor")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reserved, _ := te.identifierHeld(); !reserved {
		t.Fatalf("packet identifier %d was released while a FOREIGN successor holds its "+
			"subject: the peer may be transmitting under it, and our acknowledgement is "+
			"evidence about our own transmission only ([MQTT-2.3.1-4])", te.pi)
	}
	// ...and the exclusion holds ONE identifier rather than wedging the space: the retained
	// allocator, which consults no register at all, still allocates a different one.
	te.sess.mu.Lock()
	other := te.sess.trackPublishRetained(1)
	te.sess.mu.Unlock()
	if other == 0 || other == te.pi {
		t.Fatalf("retained allocation returned %d, want a different nonzero identifier", other)
	}

	after := te.slot()
	if after == nil {
		t.Fatal("the peer's transmission was DELETED on our acknowledgement")
	}
	if after.State != mqttInflightPublish || after.Acq != peer.Acq || after.ActionToken != peer.ActionToken {
		t.Fatalf("the peer's transmission was mutated by our acknowledgement: %+v", after)
	}
	te.waitSourceOwnerGone(t) // M-C55-foreign: live and drained foreign actions.
	// Again once the owner has settled: the cleanup is handed off and runs asynchronously, so
	// a successor terminalized by it is only visible after it ran (M136, drained schedule).
	if after := te.slot(); after == nil || after.State != mqttInflightPublish || after.Acq != peer.Acq ||
		after.ActionToken != peer.ActionToken {
		t.Fatalf("the peer's transmission was deleted or mutated by our settled cleanup: %+v", after)
	}
}

// A DRAIN PUBLISHES THE IDENTITY IT OBSERVED, NOT ONLY THE ONE IT WROTE (issue #100, holistic review
// round 8). Observing our own token on the slot is itself proof of which acquisition we owned.
// If the publication waits for the clearing CAS, a CAS that LANDS and loses its response throws
// that proof away: the next pass sees a cleared token — indistinguishable from a foreign one —
// resolves without publishing, and the acknowledged cleanup then binds to a standing identity
// the record has already moved past, so it reads its own exchange as a successor and drops the
// obligation with storage healthy.
//
// Mutation M139: publish only from the CAS.
func TestMQTTDrainPublishesTheIdentityItObserved(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "cell-observed")
	tok, restoreReads := testUnresolvedSection(t, te)
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	restoreReads()

	// The drain's clearing CAS lands, and its response is lost.
	var lostCAS atomic.Bool
	te.asm.mu.Lock()
	store := te.asm.testInflightStore
	te.asm.testInflightStore = func(subj string, expect uint64, r *mqttInflightRecord) (uint64, error) {
		seq, err := store(subj, expect, r)
		if subj == te.subject && err == nil && r.ActionToken == _EMPTY_ &&
			lostCAS.CompareAndSwap(false, true) {
			return 0, errors.New("test: the drain's CAS landed but its response was lost")
		}
		return seq, err
	}
	te.asm.mu.Unlock()

	te.s.finishOwedDrains()
	if !lostCAS.Load() {
		t.Fatal("the fixture never lost the drain's CAS response, so nothing here is tested")
	}
	te.waitDischarged(t, "drain whose clearing CAS response was lost")
}

// A STALE RESOLVER MAY NOT SETTLE A NEWER ATTEMPT (issue #100, holistic review round 9, finding 1).
// The cell is shared across sections, so an older section's drain can resume long after a NEW
// section has marked the cell pending for its own acquisition. Clearing `pending` on that older
// proof lets an acknowledgement bind to an identity the newer acquisition has already moved
// past — and once the continuation is claimed, the newer publication cannot restart it.
//
// Mutation M140: clear pending regardless of which attempt published.
func TestAckResolutionIgnoresAStaleResolver(t *testing.T) {
	t.Parallel()
	sess := &mqttSession{}
	ref := mqttInflightSlotRef{
		name: mqttInflightName{pi: 7}, nonce: "xxxxxxxxxxxxxxxxxxxxxx",
		dur: "SRC", sseq: 41, acq: 1,
	}
	ref.name.subject = mqttInflightStreamSubjectPrefix + "abcdefgh.gggggggggggggggggggggg.7"
	res := &mqttAckResolution{ref: ref}
	const older, newer = "older-sections-token", "newer-sections-token"

	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.markAckResolutionPendingLocked(res, older)
	sess.markAckResolutionPendingLocked(res, newer) // a new section takes over the exchange

	// The OLDER section's drain finally publishes what it saw.
	stale := ref
	stale.acq = 1
	if run, _, _ := sess.publishAckResolutionLocked(res, stale, true, older); run {
		t.Fatal("a stale resolver claimed the continuation")
	}
	if !res.pending {
		t.Fatal("a stale resolver settled the newer attempt: an acknowledgement would now bind " +
			"to an identity that attempt may already have advanced past")
	}
	if run, _ := sess.registerAckCleanupLocked(res, 7); run {
		t.Fatal("the acknowledgement claimed a cleanup while the newer attempt was unresolved")
	}

	// The NEWER attempt resolves, and only then is the cleanup runnable.
	landed := ref
	landed.acq = 2
	run, pi, bound := sess.publishAckResolutionLocked(res, landed, true, newer)
	if !run || pi != 7 {
		t.Fatalf("the newer attempt's publication must claim the waiting cleanup, got run=%v pi=%d", run, pi)
	}
	if bound.acq != landed.acq {
		t.Fatalf("the cleanup is bound to counter %d, want the newer attempt's %d", bound.acq, landed.acq)
	}
}

// A PROVEN ABSENCE RESOLVES THE CELL (issue #100, holistic review round 9, finding 2). When the
// register disappears between the acquisition's read and its CAS, the resolving read proves
// absence — sufficient resolution evidence. The arm used to clear the section's cleanup mark and
// return, which ALSO stopped the section's drain (it refuses an unheld token), so nothing was
// enrolled anywhere: an acknowledgement registering against the still-pending cell held its
// identifier with no delivery, timer or shutdown pass able to reach it.
//
// Mutation M141: return from the absence arm without resolving the cell.
// M-C56-coupled-holds: require source settlement before releasing the absent slot's
// identifier hold. The identifier assertion and active-owner assertion distinguish
// decoupling from either retaining both holds or dropping the source continuation.
func TestMQTTAbsentRegisterResolvesTheAcknowledgementCell(t *testing.T) {
	t.Parallel()
	te := testNewTerminalEnv(t, "cell-absent")
	tok := te.openSection(t, te.pi, te.dur, te.sseq)

	// The register disappears between the acquisition's read and its batch — the authority commit
	// now, since an ordinary acquisition does not go through the register store (issue #107 row 2).
	var vanished atomic.Bool
	testSetTransitionCommit(t, te.testInflightEnv, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if testAcquisitionTokenOf(tr) != tok.token || !vanished.CompareAndSwap(false, true) {
			return send()
		}
		_, smsg, lerr := te.asm.jsa.loadInflightRecord(te.subject)
		if lerr != nil || smsg == nil {
			t.Errorf("reading the register to remove: %v", lerr)
			return send()
		}
		if derr := te.asm.jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true); derr != nil {
			t.Errorf("removing the register: %v", derr)
		}
		return send()
	})

	if te.sess.acquirePublishAction(te.c, te.pi, &tok) {
		t.Fatal("an acquisition whose subject is empty must not authorize a transmission")
	}
	if !vanished.Load() {
		t.Fatal("the fixture never emptied the subject, so nothing here is tested")
	}
	te.sess.endPublishSend(te.c, te.pi, tok, mqttIntentNone, false)

	// The client acknowledges. Nothing else will run: no delivery, no timer, no shutdown pass.
	if err := te.c.mqttProcessPublishReceived(te.pi, true, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	deadline := time.Now().Add(mqttActionReconcileDelay / 2)
	for {
		if reserved, _ := te.identifierHeld(); !reserved {
			te.sess.mu.Lock()
			var unowned []mqttInflightSlotRef
			for key, w := range te.sess.terminalSources {
				active := false
				for rk := range te.sess.terminalRetries {
					active = active || (rk.source == key && rk.acq == w.ref.acq &&
						rk.epoch == w.epoch && rk.acknowledged)
				}
				if !active {
					unowned = append(unowned, w.ref)
				}
			}
			te.sess.mu.Unlock()
			te.s.owedTerminalsMu.Lock()
			for _, ref := range unowned {
				active := false
				for _, o := range te.s.owedTerminals {
					active = active || (o.sess == te.sess && o.acknowledged &&
						mqttTerminalSourceKeyOf(o.ref) == mqttTerminalSourceKeyOf(ref) &&
						o.ref.acq == ref.acq && o.ref.terminalEpoch == te.asm.sessStreamEpoch)
				}
				if !active {
					t.Error("retained source suppression has no active terminal owner")
				}
			}
			te.s.owedTerminalsMu.Unlock()
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the acknowledgement's identifier is still held although the acquisition was " +
				"PROVEN not to have happened: nothing is left to resolve it")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A PROMPT retry — the handoff of a send section's acknowledgement release
// (handOffAcknowledgedPublish) — attempts at once, and only its FIRST attempt is prompt: a
// failed one is retried at the ordinary pace. Promptness survives a recovery scope, whether
// the retry was armed inside it or the scope began after the retry was scheduled, and a
// second arm of the same retry neither re-prompts it nor starts another worker.
//
// Observed through the attempt's first register read, which the fixture fails, so every
// attempt is indeterminate and changes nothing.
//
// Mutation: dispatch a prompt retry at the ordinary delay, and every case's first attempt
// arrives late.
func TestMQTTTerminalRetryPromptFirstAttempt(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T, clientID string) (*testInflightEnv, mqttInflightSlotRef, func() []time.Time) {
		t.Helper()
		e := testNewInflightEnv(t, clientID)
		dur := e.sess.idHash + "_" + nuid.Next()
		sseq, reply := e.publishOfferedSource(t, dur)
		pi := e.trackAdmitted(t, dur, sseq, 2, reply)
		e.sess.mu.Lock()
		ref := e.sess.pendingPublish[pi].slot
		e.sess.mu.Unlock()
		var mu sync.Mutex
		var reads []time.Time
		e.asm.mu.Lock()
		e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
			mu.Lock()
			reads = append(reads, time.Now())
			mu.Unlock()
			return nil, nil, errors.New("test: the register read is indeterminate")
		}
		e.asm.mu.Unlock()
		return e, ref, func() []time.Time {
			mu.Lock()
			defer mu.Unlock()
			return append([]time.Time(nil), reads...)
		}
	}
	waitReads := func(t *testing.T, reads func() []time.Time, n int, within time.Duration) []time.Time {
		t.Helper()
		for deadline := time.Now().Add(within); ; time.Sleep(5 * time.Millisecond) {
			if got := reads(); len(got) >= n {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected %d attempt(s) within %v, saw %d", n, within, len(reads()))
			}
		}
	}
	prompt := mqttActionReconcileDelay / 4

	t.Run("first attempt is prompt, the retry is paced", func(t *testing.T) {
		t.Parallel()
		e, ref, reads := setup(t, "retry-prompt")
		armed := time.Now()
		e.sess.mu.Lock()
		w := e.sess.armTerminalRetryPromptLocked(nil, ref, true)
		e.sess.mu.Unlock()
		if w == nil {
			t.Fatal("the prompt retry was not armed")
		}
		defer e.sess.disarmTerminalRetry(w)
		got := waitReads(t, reads, 1, prompt)
		if d := got[0].Sub(armed); d > prompt {
			t.Fatalf("the first attempt came %v after arming; a prompt retry owes it at once", d)
		}
		got = waitReads(t, reads, 2, 3*mqttActionReconcileDelay)
		if gap := got[1].Sub(got[0]); gap < mqttActionReconcileDelay*3/4 {
			t.Fatalf("a failed prompt attempt was retried after %v; only the FIRST attempt is prompt", gap)
		}
	})

	t.Run("a second arm does not re-prompt", func(t *testing.T) {
		t.Parallel()
		e, ref, reads := setup(t, "retry-rearm")
		e.sess.mu.Lock()
		w := e.sess.armTerminalRetryPromptLocked(nil, ref, true)
		e.sess.mu.Unlock()
		defer e.sess.disarmTerminalRetry(w)
		waitReads(t, reads, 1, prompt)
		e.sess.mu.Lock()
		again := e.sess.armTerminalRetryPromptLocked(nil, ref, true)
		e.sess.mu.Unlock()
		if again != nil {
			t.Fatal("a second arm of the same retry must not create another")
		}
		time.Sleep(mqttActionReconcileDelay / 2)
		if n := len(reads()); n != 1 {
			t.Fatalf("a second arm re-prompted the failed retry: %d attempts", n)
		}
	})

	t.Run("armed inside a recovery scope", func(t *testing.T) {
		t.Parallel()
		e, ref, reads := setup(t, "retry-in-scope")
		release := e.sess.deferTerminalRetries()
		e.sess.mu.Lock()
		w := e.sess.armTerminalRetryPromptLocked(nil, ref, true)
		e.sess.mu.Unlock()
		defer e.sess.disarmTerminalRetry(w)
		time.Sleep(prompt)
		if n := len(reads()); n != 0 {
			release()
			t.Fatalf("a retry armed inside a recovery scope attempted %d time(s) before the scope ended", n)
		}
		exited := time.Now()
		release()
		got := waitReads(t, reads, 1, prompt)
		if d := got[0].Sub(exited); d > prompt {
			t.Fatalf("the first attempt came %v after the scope ended; it is still owed at once", d)
		}
	})

	t.Run("a scope begun after scheduling", func(t *testing.T) {
		t.Parallel()
		e, ref, reads := setup(t, "retry-scope-after")
		// Scheduled (its worker waits on the session lock) and a recovery scope begun, in one
		// critical section: the worker then meets the scope and must yield without attempting.
		e.sess.mu.Lock()
		w := e.sess.armTerminalRetryPromptLocked(nil, ref, true)
		e.sess.terminalRecoveryDepth++
		e.sess.mu.Unlock()
		defer e.sess.disarmTerminalRetry(w)
		for deadline := time.Now().Add(prompt); ; time.Sleep(time.Millisecond) {
			e.sess.mu.Lock()
			yielded := !w.scheduled
			e.sess.mu.Unlock()
			if yielded {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the scheduled worker never met the recovery scope")
			}
		}
		if n := len(reads()); n != 0 {
			t.Fatalf("the worker attempted %d time(s) inside the recovery scope", n)
		}
		// The scope ends through the production exit: one more scope is opened and the
		// hand-made one retired, so the release below is the outermost exit.
		release := e.sess.deferTerminalRetries()
		e.sess.mu.Lock()
		e.sess.terminalRecoveryDepth--
		e.sess.mu.Unlock()
		exited := time.Now()
		release()
		got := waitReads(t, reads, 1, prompt)
		if d := got[0].Sub(exited); d > prompt {
			t.Fatalf("a worker that yielded to recovery lost its promptness: first attempt %v after the scope", d)
		}
	})
}
