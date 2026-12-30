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
	"errors"
)

// What a recovery pass may DO about an outstanding duty (issue #107, row 6).
//
// # The permitted operations are NAMED, not inferred
//
// classifyOutstandingDutyIn says what a duty owes. It says nothing about whether THIS actor may do
// it, and a future executor that read a verdict as permission would still be refused by the act it
// attempted — but "would be refused" is not a design. So the set this pass performs is written
// down, and everything else is withheld by a stated rule:
//
//	may-resolve                                  -> performed: the entry is continued to terminal
//	provision / cleanup, for a RETAINED PAYLOAD  -> performed, BEFORE classification: one step of
//	                                                the copy's reclamation (issue #107 7c,
//	                                                outbound_retained_reclaim.go), whose boundary
//	                                                arms decide whether the copy may close
//	authorize-deletion / cleanup, a SOURCE or
//	PUBREL consumer of a DISCARDED generation    -> performed (issue #107 7d): the physical delete, then
//	                                                the completion and the duty's resolution in ONE
//	                                                batch. In a live generation their retirement is
//	                                                the session's
//	                                                (outbound_source_retire.go). Shared group
//	                                                durables are no resource kind at all
//	                                                (shared_lifecycle.go)
//	discard-end / discard-cleanup / dispose,
//	a DISCARDED generation                       -> performed (issue #107 7d, outbound_discard_exec.go),
//	                                                each licensed by the committed discarding closure
//	deliver, release                             -> WITHHELD: both need an action acquired under a
//	                                                SERVING authority, which this pass holds none of;
//	                                                in a discarded generation they are not owed
//	drain                                        -> WITHHELD by rule. Acquisition fences delivery
//	                                                and release; it does not by itself prove a
//	                                                background drain impossible, so this is stated
//	                                                rather than inherited
//	provision                                    -> WITHHELD: the materialization half is not built
//
// # What this pass may act under
//
// A retired generation's disposal runs under the CLOSED authority the client still carries:
// mqttTransitionDisposeResource is permitted under any authority state, and a resource member may
// name an EARLIER generation, which is the whole reason that kind exists. Nothing deletes the
// authority record, so a restarted broker still finds it — and an ABSENT one WITHHOLDS every duty
// rather than licensing anything, because an absence is not permission.

// executeRecoveryDuty acts on one swept duty, within the pass's budget.
//
// discarded says the root's generation's committed closure discards, read once by the visit
// (issue #107 7d). For a CENSUS entry — a resolved exchange duty of a discarded generation — it reports
// whether discard work remained when the entry was classified, which is what keeps the root from
// certifying past it; for every other entry the result is unused (it is unresolved by being swept).
func (as *mqttAccountSessionManager) executeRecoveryDuty(s *Server, root *mqttRecoveryRoot,
	d mqttSweptDuty, b *mqttRecoveryBudget, stop func() bool, discarded bool) (remains bool) {

	if d.Entry == nil {
		// A MISSING OR MALFORMED ENTRY IS AN INCONSISTENCY, never completed work. It is already
		// in this sweep's accumulator; there is nothing to act on.
		return true
	}
	// ONE ADMITTED ATTEMPT PER DUTY STEP, before the step's first read
	// (outbound_foreground_priority.go): every step below performs at most one authority attempt,
	// and none re-attempts one. A refused step leaves its duty outstanding, exactly as a withheld
	// one does, and the visit admits nothing more.
	if !as.admitRecoveryAttempt(root.ID, b) {
		return true
	}
	// THE KIND IS EXCLUDED BEFORE THE CLASSIFIER RUNS, not after it: one record read decides
	// whether this pass may act on the duty at all, so no classification is performed for a
	// duty whose verdict would be thrown away.
	if !b.spend(1) {
		return true
	}
	if !d.Census && as.dispatchRetainedPayloadDuty(s, root, d, b) {
		return true
	}
	if d.Entry.Kind == mqttDutyCleanup && !as.transferredCleanupKind(root, d.Entry.Ref, discarded) {
		return true
	}
	// A discarded generation's exchange is classified with its canonical PUBREL and register too.
	cost := 2
	if discarded && d.Entry.Kind == mqttDutyExchange {
		cost = 4
	}
	if !b.spend(cost) {
		return true
	}
	v := as.jsa.classifyOutstandingDutyIn(root.ID, root.Epoch, root.Gen, discarded, d.Entry)
	if v.Disposition == mqttDutyWithheld && s.debugEnabled() {
		// Before the census split, so a resolved exchange the census sweeps is reported too.
		s.Debugf("MQTT recovery: duty %d (%s) of generation %q of client %q (epoch %q) is classified "+
			"withheld: %s", d.Ord, d.Entry.Kind, root.Gen, root.ID, root.Epoch, v.Why)
	}
	if d.Census {
		// A RESOLVED DUTY IS NEVER RESOLVED AGAIN. MayResolve here means the obligation owes no
		// discard work, which is the whole of what the census asks.
		if v.Disposition != mqttDutyOwesWork {
			return v.Disposition != mqttDutyMayResolve
		}
		if as.recoveryActorIsAuthorized(s, root, "performing discard work on") {
			as.performRecoveryWork(s, root, d, v, b, stop)
		}
		return true
	}
	switch v.Disposition {
	case mqttDutyMayResolve:
		as.resolveRecoveryDuty(s, root, d, b)
	case mqttDutyOwesWork:
		if !as.recoveryActorIsAuthorized(s, root, "performing work on") {
			return true
		}
		as.performRecoveryWork(s, root, d, v, b, stop)
	default:
		// WITHHELD. The duty stays outstanding and the sweep comes back for it, which is the
		// honest answer for conditional work that is not yet possible and for anything this
		// broker could not read.
	}
	return true
}

// dispatchRetainedPayloadDuty performs one step of a retained copy's reclamation for either of its
// duties, and reports whether the duty was a retained payload's (issue #107 7c).
//
// BEFORE CLASSIFICATION, because the classifier's answers for this kind are the wrong question: it
// withholds a cleanup while the owner still carries its retained-material edge and a provision while
// it is unsealed, and releasing that edge and sealing are exactly the reclamation's own steps. What
// may happen is the reclamation's boundary arms' to decide — the close admits only a copy never
// admitted (under the tenure fence) or one whose exchange ended, carries the retained abandonment
// fact, or whose generation was discarded — so a pass acting on a copy that is still needed is
// refused at the write, never by a read here.
func (as *mqttAccountSessionManager) dispatchRetainedPayloadDuty(s *Server, root *mqttRecoveryRoot,
	d mqttSweptDuty, b *mqttRecoveryBudget) bool {

	if d.Entry.Kind != mqttDutyProvision && d.Entry.Kind != mqttDutyCleanup {
		return false
	}
	r, _, rerr := as.jsa.loadOutboundResource(root.ID, root.Epoch, root.Gen, d.Entry.Ref)
	if rerr != nil || r == nil || r.Kind != mqttResourceRetainedPayload {
		// Unreadable falls to the classifier, which withholds what it cannot read.
		return false
	}
	if !as.recoveryActorIsAuthorized(s, root, "reclaiming a retained copy of") || !b.spend(2) {
		return true
	}
	if _, err := as.jsa.reclaimRetainedPayloadStep(as, root.ID, root.Epoch, root.Gen, r.Inc); err != nil {
		s.Debugf("MQTT recovery pass: reclaiming retained copy %q of %q/%q: %v", r.Inc, root.ID, root.Gen, err)
	}
	return true
}

// performRecoveryWork executes the work kinds this pass is permitted to perform.
func (as *mqttAccountSessionManager) performRecoveryWork(s *Server, root *mqttRecoveryRoot,
	d mqttSweptDuty, v mqttDutyVerdict, b *mqttRecoveryBudget, stop func() bool) {

	switch v.Work {
	case mqttDutyWorkAuthorizeDeletion, mqttDutyWorkCleanup:
	case mqttDutyWorkDiscardEnd, mqttDutyWorkDiscardCleanup, mqttDutyWorkDispose:
		// A DISCARDED generation's retirement (issue #107 7d), each licensed by its closure.
		as.performDiscardWork(s, root, d, v, b)
		return
	default:
		// deliver, release, drain and provision: WITHHELD by the rule above.
		if s.debugEnabled() {
			s.Debugf("MQTT recovery: duty %d (%s) of generation %q of client %q (epoch %q) owes %s, "+
				"which recovery does not perform", d.Ord, d.Entry.Kind, root.Gen, root.ID, root.Epoch, v.Work)
		}
		return
	}
	if !b.spend(1) {
		return
	}
	r, rseq, rerr := as.jsa.loadOutboundResource(root.ID, root.Epoch, root.Gen, d.Entry.Ref)
	if rerr != nil || r == nil {
		// A resource this broker cannot read is one it may neither act on nor call finished.
		return
	}
	stream, isConsumer := mqttResourceConsumerStream(r.Kind)
	if !isConsumer {
		// THE TRANSFERRED CONSUMER KINDS are the source and PUBREL consumers of a discarded
		// generation, the only place their cleanup duty classifies as owed work without a live
		// route's decision (issue #107 7d). Shared group durables are not a resource kind at all; they
		// are released by arbitration on their own group record (shared_lifecycle_ops.go).
		return
	}

	if v.Work == mqttDutyWorkAuthorizeDeletion {
		if !b.spend(2) {
			return
		}
		txn := mqttNewInflightNonce()
		if _, aerr := as.jsa.opAuthorizeDeletion(root.ID, root.Epoch, txn, "op-"+txn,
			root.Gen, r.Inc); aerr != nil {
			s.Debugf("MQTT recovery pass: authorizing the cleanup of %q/%q/%q: %v",
				root.ID, root.Gen, r.Inc, aerr)
		}
		return
	}

	// CLEANUP. Deletion is authorized and the classified outcome is not recorded.
	if !b.spend(3) {
		return
	}
	outcome, ok, waited := as.deleteRecoveryConsumer(s, root, stream, r, b, stop)
	if !ok {
		// AN AMBIGUOUS DELETE RECORDS NOTHING. The duty stays DELETE_AUTHORIZED and the next pass
		// re-acts, which is safe here for a reason worth stating rather than assuming: a source or
		// PUBREL name was RETIRED by the authorization itself, so a late or duplicated delete names a
		// consumer no live session can hold — a fresh one is never given a retired name.
		return
	}
	// A DELETE THAT WAITED FOR ITS PACED SLOT (issue #212) RE-ADMITS ITS COMPLETION: the step's
	// admission was taken before the wait, and the client — usually one that just reconnected — may
	// have announced foreground work since. A refusal records nothing: the duty stays
	// DELETE_AUTHORIZED, and its retry deletes again and classifies its own answer — gone, or
	// removed if a delayed create resurrected the retired name meanwhile — and completes.
	if waited && !as.admitRecoveryAttempt(root.ID, b) {
		return
	}
	txn := mqttNewInflightNonce()
	if cerr := as.jsa.completeCleanupAndResolve(root, r, rseq, d, txn, outcome); cerr != nil {
		s.Debugf("MQTT recovery pass: completing the cleanup of %q/%q/%q: %v",
			root.ID, root.Gen, r.Inc, cerr)
	}
}

// resolveRecoveryDuty continues a duty entry to terminal.
//
// COMPLETING A RESOURCE DOES NOT COMPLETE ITS INVENTORY ENTRY, and this is the act that does. The
// boundary re-reads the standing entry and judges the ending against the records — a duty whose
// thing has not ended is refused here whatever this pass believes.
func (as *mqttAccountSessionManager) resolveRecoveryDuty(s *Server, root *mqttRecoveryRoot,
	d mqttSweptDuty, b *mqttRecoveryBudget) {

	if !b.spend(2) {
		return
	}
	txn := mqttNewInflightNonce()
	if err := as.jsa.opResolveDuty(root, d, txn); err != nil {
		s.Debugf("MQTT recovery pass: resolving duty %d of %q/%q: %v", d.Ord, root.ID, root.Gen, err)
	}
}

// concludeRecoveryRoot rolls a finished sweep, or retires the generation.
//
// # Retirement is CERTIFICATE FIRST, then the root
//
// The certificate is what satisfies the release gate after the root is gone, so writing it first
// is the fence: a crash between the two leaves both, which converges — the next pass re-derives
// retirement, validates the standing certificate and deletes the root again. The other order would
// leave a generation with neither, and the gate would then refuse a release for ever on evidence
// that was destroyed rather than superseded.
//
// AN ABSENT READ AFTER A TIMEOUT IS NOT PROOF THE CERTIFICATE NEVER LANDED. The original
// publication may still commit, so absence means retry the IDENTICAL certificate; only a present,
// validated, matching one settles success, and the root delete waits for that.
func (as *mqttAccountSessionManager) concludeRecoveryRoot(s *Server, root *mqttRecoveryRoot,
	rootSeq uint64, b *mqttRecoveryBudget, stop func() bool) {

	if !b.spend(1) {
		return
	}
	led, _, lerr := as.jsa.loadGenLedger(root.ID, root.Epoch, root.Gen)
	if lerr != nil {
		return
	}
	// DELETIONS AUTHORIZED BELOW A SEALED FLOOR FINISH HERE (issue #114), one bounded step per visit,
	// before the root may retire: a root that retired with them outstanding would leave them
	// nobody's.
	if led != nil && led.Del < led.Lo {
		if !b.spendProgress(1) {
			return
		}
		// THE FLOOR ADVANCEMENT IS ADMITTED ON ITS OWN, immediately before it and after the position
		// deletes. Its batch writes no authority; the refusal is what stops this visit from going on
		// to roll or conclude under an announcement that landed between the two, and the deletes it
		// leaves behind are repeated by the next visit as already-gone.
		admit := func() bool { return as.admitRecoveryAttempt(root.ID, b) }
		if _, derr := as.jsa.deleteRetiredPositionsStep(root.ID, root.Epoch, root.Gen, admit); derr != nil {
			s.Debugf("MQTT recovery pass: deleting retired positions of %q/%q was not confirmed: %v",
				root.ID, root.Gen, derr)
		}
		if b.refused {
			// A REFUSED FLOOR LEAVES THE ROOT UNCONCLUDED: no roll, no certificate.
			return
		}
		if led, _, lerr = as.jsa.loadGenLedger(root.ID, root.Epoch, root.Gen); lerr != nil {
			return
		}
	}
	if mqttRootRetires(root, led) {
		// A DISCARDED GENERATION CERTIFIES ONLY WITH ITS SHARED LEDGER SEALED AND EMPTY (issue #107
		// 7e). Checked here, after the roll decision, so an unresolved sweep still rolls whatever
		// the shared closing does; the root stays until a visit completes it.
		if !as.stepSharedClosing(s, root, b, stop) {
			return
		}
		as.retireRecoveryRoot(s, root, rootSeq, b)
		return
	}
	// CAUGHT UP, NOT COMPLETED. An OPEN generation whose sweep has finished, or one with
	// unresolved work, is revisited for growth or for sealing: the next sweep starts at this
	// one's accumulator, or past its bound when it left none.
	bound := uint64(0)
	if led != nil {
		bound = led.Hi
		if led.State == mqttGenLedgerSealed {
			bound = led.SealedHi
		}
	}
	next, rerr := mqttRollSweep(root, bound)
	if rerr != nil || next == nil {
		return
	}
	if !b.spendProgress(1) {
		return
	}
	if _, perr := as.jsa.persistSweep(next, rootSeq); perr != nil {
		s.Debugf("MQTT recovery pass: rolling the sweep of %q/%q was not confirmed: %v",
			root.ID, root.Gen, perr)
	}
}

// retireRecoveryRoot writes the completion certificate and then removes the root.
func (as *mqttAccountSessionManager) retireRecoveryRoot(s *Server, root *mqttRecoveryRoot,
	rootSeq uint64, b *mqttRecoveryBudget) {

	if !b.spendProgress(3) {
		return
	}
	cert := &mqttGenCompletionCertificate{
		ID: root.ID, Epoch: root.Epoch, Gen: root.Gen, SealedHi: root.Bound,
	}
	// Every authority attempt of this conclusion is admitted on its own: the certificate's
	// fenced batch and each retirement control.
	admit := func() bool { return as.admitRecoveryAttempt(root.ID, b) }
	if err := as.jsa.publishGenCompletionCert(cert, admit); err != nil {
		// NOT CONFIRMED, so the root stays. The next visit re-derives retirement and retries the
		// identical certificate; nothing here concludes the publication failed.
		s.Debugf("MQTT recovery pass: certifying %q/%q was not confirmed: %v", root.ID, root.Gen, err)
		return
	}
	// WAITED FOR: the generation's retirement below is licensed by the root being gone.
	if derr := as.jsa.deleteMsg(mqttSessStreamName, rootSeq, false); derr != nil {
		// The certificate stands, so the generation is certified even though its root remains.
		// The next pass finds the root, re-derives retirement, validates the certificate it
		// already wrote, and deletes the root again. A conflict or an ambiguity never escalates
		// to an unconditional delete.
		s.Debugf("MQTT recovery pass: removing the root of %q/%q was not confirmed: %v",
			root.ID, root.Gen, derr)
		return
	}
	// AND THE GENERATION RETIRES (issue #133), in the same visit and under its admission: its
	// work is done, so its records are reclaimed and its Outstanding entry removed. Anything this
	// visit cannot finish (a release still pending, an announcement, a crash) is completed by the
	// lifecycle sweep from the phase the authority records.
	if as.testHoldGenerationRetirement.Load() {
		return
	}
	if rerr := as.jsa.retireGeneration(root.ID, root.Epoch, root.Gen, admit); rerr != nil &&
		!errors.Is(rerr, errMQTTGenerationNotRetirable) {
		s.Debugf("MQTT recovery pass: retiring %q/%q: %v", root.ID, root.Gen, rerr)
	}
}

// transferredCleanupKind reports whether this cleanup duty's resource is one this change's pass
// may act on at all.
//
// Read from the resource record rather than inferred, and asked BEFORE the duty classifier, so
// no verdict is computed for a duty this pass will not act on. An unreadable resource is NOT
// transferred: a record this broker cannot read is one it may neither act on nor reason about.
//
// A source or PUBREL consumer is transferred only in a DISCARDED generation (issue #107 7d), where no
// live route remains to retire it. In a live generation its retirement is the session's
// (outbound_source_retire.go).
func (as *mqttAccountSessionManager) transferredCleanupKind(root *mqttRecoveryRoot, inc string, discarded bool) bool {
	r, _, err := as.jsa.loadOutboundResource(root.ID, root.Epoch, root.Gen, inc)
	if err != nil || r == nil {
		return false
	}
	return discarded && mqttResourceLogicalUseKind(r.Kind)
}

// recoveryActorIsAuthorized reads the client's authority before this pass MUTATES anything on its
// behalf, and says so in the operator's words when it cannot.
//
// # Why this is one check and not one per branch
//
// Every duty whose act is a RECORD is protected without it: the act CASes the authority and
// `commitAuthorityTransition` refuses a batch with no predecessor. That made a per-branch check
// look redundant — and it was, right up until a branch whose act is PHYSICAL. The consumer delete
// CASes nothing, so nothing downstream refuses it; it was reached with no authority
// read, and the refusal arrived after the irreversible half.
//
// So the check is placed where the pass DISPATCHES work, covering the family rather than the
// instance: `mqttResourceDeleteAuthorized` and an enrolled closure say a past batch licensed an
// act, never that this actor may still perform one.
func (as *mqttAccountSessionManager) recoveryActorIsAuthorized(s *Server, root *mqttRecoveryRoot,
	doing string) bool {

	load := as.jsa.loadOutboundAuthority(root.ID, root.Epoch)
	if load.status == mqttOutboundValid && load.rec != nil {
		return true
	}
	s.Debugf("MQTT recovery pass: the authority of %q could not be established (status %v), so "+
		"%s %q is withheld rather than performed", root.ID, load.status, doing, root.Gen)
	return false
}
