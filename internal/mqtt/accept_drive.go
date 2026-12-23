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
	"sort"
	"sync/atomic"
	"time"
)

// Driving one CONNECT's acceptance (issue #133, plan 5.1).
//
// The acceptance is one batch, so there is nothing to finalize, cancel or abandon afterwards:
// it landed or it did not. What remains is telling those apart when the store's answer is
// lost, and the rule is the batch's own atomicity: an acceptance landed iff the authority
// names its nonce, and a frozen batch whose authority expectation is stale can never land.

// errMQTTForkFenceMoved is an accepting CONNECT finding the outbound authority past the sequence
// fork repair read its consumers under (issue #107 7f): something — a disposal among them — wrote it
// since, so what the merge reinstated is no longer proven to serve. Nothing landed; the CONNECT
// re-drives from the authoritative restore, which re-runs fork repair on fresh reads.
var errMQTTForkFenceMoved = errors.New("the outbound authority moved past fork repair's reads")

// mqttTestForkFenceRedriveV observes the accept loop taking the fork-fence re-drive. nil in
// production.
var mqttTestForkFenceRedriveV atomic.Pointer[func(clientID string)]

// mqttOwnershipStepReattempts is the per-CONNECT allowance of re-attempts of an authority write
// (the bind's) proven never to have landed.
const mqttOwnershipStepReattempts = 4

// errMQTTAcceptRecordMoved reports that the acceptance batch was refused because the session
// record it would replace moved: the CONNECT re-reads the record and decides again.
var errMQTTAcceptRecordMoved = errors.New("the session record this acceptance would replace moved")

// mqttTestAcceptResolverReadHook sees the acceptance resolver's authority read return, before it
// decides on what it read. Nil in production.
var mqttTestAcceptResolverReadHook = new(mqttKnob[func(id string)])

// mqttTestAcceptAuthorityReadHookV runs before an acceptance reads the authority it will
// displace: the window between fork repair's reads and the acceptance's own. nil in production.
var mqttTestAcceptAuthorityReadHookV atomic.Pointer[func(id string)]

// mqttAcceptTestReadToSendHookV runs between an acceptance's or a bind's authority read and its
// send, with the stage ("accept" or "bind"): the window a pre-admitted background write
// invalidates. nil in production.
var mqttAcceptTestReadToSendHookV atomic.Pointer[func(id, stage string)]

func mqttAcceptReadToSend(id, stage string) {
	if h := mqttAcceptTestReadToSendHookV.Load(); h != nil {
		(*h)(id, stage)
	}
}

// acceptOwnership commits this CONNECT's acceptance and returns the generation, tenure and
// acceptance nonce it installed. retryOK charges the CONNECT's create-retry allowance for a
// re-send after same-subject contention (10164); stepAllow charges its per-CONNECT allowance of
// re-attempts for every other re-send or recomposition, which a re-drive does not replenish.
func (sess *mqttSession) acceptOwnership(tok recordTx, clientID, sessEpoch string, cleanStart bool,
	targets mqttCleanStartRetireTargets, budget *mqttOwnershipBudget, retryOK, stepAllow func() error,
	willDelayCapable bool) (gen, tenure, nonce string, anchor *mqttWillAnchorRef, err error) {

	jsa := budget.deadlineView(sess.jsa)
	id := sess.id
	epoch := _EMPTY_
	if sess.asm != nil {
		epoch = sess.asm.sessStreamEpoch
	}
	// THE ACCEPTANCE IS FOREGROUND AUTHORITY WORK: while it stands, no background authority
	// write of this client (a generation's retirement, the lifecycle sweep, an abort) is
	// admitted, so the composition contends only with what was admitted before it.
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	var retire mqttClosingTargets
	if cleanStart {
		retire.AffineDurable, retire.AffineGen, retire.PubRelDurable =
			mqttAffineRetireDescriptor(targets.AffineDurable, targets.AffineGen, targets.PubRelDurable)
	}
	// THE BUDGET OUTLASTS THE PRE-ADMITTED WRITERS: each composition after the first follows a
	// batch PROVEN never to land because the authority moved under it (resolveAcceptance's
	// retry), which is contention, so it draws on the announcement's derived budget and the
	// absolute deadline, never on stepAllow; a re-send of an unchanged batch charges stepAllow
	// inside resolveAcceptance, and a moved record returns to the CONNECT's own cycle bound. A
	// recomposition forced by a moved SHARED shard is another client's write, which that derived
	// budget does not count: it spends no attempt while the CONNECT's shared-shard allowance stands
	// (one per CONNECT, kept on its ownership budget, so no re-drive replenishes it), and the
	// deadline is still checked before it, because the check is keyed on a composition having been
	// sent rather than on the attempt counter.
	composed := false
	// AN ACCEPTANCE NOT CONFIRMED LANDED STILL DRIVES ITS CLIENT'S ENDED GENERATIONS (issue #209).
	// A batch whose answer was lost and whose readback failed may have landed, and the CONNECT is
	// refused without knowing. Its retry is not a dependable driver: a reopen that landed in the
	// lifecycle's last generation slot leaves a Clean Start retry refused at the cap before it can
	// kick anything. So every return that did not confirm a landing kicks the generations that
	// were outstanding BEFORE the last acceptance passed to the save path (sentUnlanded). Each of
	// those already has its discarding closure (the batch that appended an entry wrote its closure)
	// or has retired, so the kick is right whether or not the batch landed. What that batch itself
	// would have discarded — a Clean Start handoff's predecessor, still serving if it did not
	// land — is NOT kicked here: before its closure exists a visit would read Gone and could
	// swallow a later confirmed kick. It waits for a later landed acceptance or the periodic pass
	// (docs/CONFORMANCE.md).
	var sentT *mqttAuthorityTransition
	landedHere := false
	defer func() {
		if !landedHere {
			sess.kickUnlandedAcceptanceRecovery(sentT)
		}
	}()
	for attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++ {
		if composed {
			if rerr := mqttOwnershipStepAllowed(budget, time.Now(), "acceptance recomposition"); rerr != nil {
				return _EMPTY_, _EMPTY_, _EMPTY_, nil, rerr
			}
		}
		if sess.asm != nil {
			sess.asm.mu.RLock()
			entry := sess.asm.testAcceptEntry
			sess.asm.mu.RUnlock()
			if entry != nil {
				if herr := entry(); herr != nil {
					return _EMPTY_, _EMPTY_, _EMPTY_, nil, herr
				}
			}
		}
		if h := mqttTestAcceptAuthorityReadHookV.Load(); h != nil {
			(*h)(id)
		}
		al := jsa.loadOutboundAuthority(id, epoch)
		// THE FORK FENCE (issue #107 7f): fork repair read the consumers it reinstated under the
		// authority at sess.forkFence, so the acceptance must displace exactly that authority. A
		// later one was written after those reads, and the CONNECT re-runs fork repair instead.
		sess.mu.Lock()
		fence := sess.forkFence
		sess.mu.Unlock()
		if fence != 0 && al.status == mqttOutboundValid && al.seq != fence {
			return _EMPTY_, _EMPTY_, _EMPTY_, nil, fmt.Errorf("accepting %q over authority sequence %d, but fork "+
				"repair read its reinstated consumers at %d: %w", id, al.seq, fence, errMQTTForkFenceMoved)
		}
		var reg mqttRegistryLoad
		if al.status == mqttOutboundAbsent {
			reg = jsa.loadLifecycleRegistryShard(epoch, mqttLifecycleRegistryShardFor(getHash(id)))
		}
		sess.mu.Lock()
		r := mqttAcceptRequest{
			ID: id, Epoch: epoch, Txn: mqttNewInflightNonce(), Tenure: mqttNewInflightNonce(),
			Nonce: mqttNewInflightNonce(), At: time.Now().UnixNano(), CleanStart: cleanStart,
			PriorExpiry: sess.expiryInterval, PriorClean: sess.clean, Retire: retire, RecordExists: sess.seq != 0,
			DisplacedMarker: sess.displacedMarker, WillDelayCapable: willDelayCapable,
			ForkCkPinned: sess.forkCkPinned, ForkCkSeq: sess.forkCkSeq,
		}
		read := mqttSessSaveDetail{domainTk: sess.domainTk, cidHash: sess.idHash, baseSeq: sess.seq}
		sess.mu.Unlock()
		ca, cerr := jsa.composeAcceptance(r, al, reg)
		mqttAcceptReadToSend(id, "accept")
		if cerr != nil {
			if !errors.Is(cerr, errMQTTForkFenceMoved) && sess.acceptReadsMoved(jsa, read, id, epoch, al, reg) {
				cerr = fmt.Errorf("%v: %w", cerr, errMQTTAcceptRecordMoved)
			}
			return _EMPTY_, _EMPTY_, _EMPTY_, nil, fmt.Errorf("the acceptance of %q cannot be composed: %w", id, cerr)
		}
		// THE RECORD CARRIES THE GENERATION THE AUTHORITY INSTALLS. A resume keeps it; a
		// creation, a Clean Start and a reopen take the lifecycle's next one, which only the
		// authority read could say.
		sess.mu.Lock()
		if sess.gen != ca.Gen {
			sess.deriveGenerationLocked(ca.Gen)
		}
		sess.mu.Unlock()
		var ref *mqttWillAnchorRef
		if ca.Anchor != nil {
			ref = &mqttWillAnchorRef{L: ca.L, Ord: ca.Anchor.Ord}
		}
		composed = true
		sentT = ca.T
		detail, serr := sess.saveAcceptShape(jsa, tok, clientID, sessEpoch, ca.T)
		if serr == nil {
			landedHere = true
			sess.kickRetirementAfterAcceptance(ca.T)
			return ca.Gen, r.Tenure, r.Nonce, ref, nil
		}
		landed, retry, rerr := sess.resolveAcceptance(jsa, detail, r.Nonce, retryOK, stepAllow)
		switch {
		case rerr != nil:
			return _EMPTY_, _EMPTY_, _EMPTY_, nil, rerr
		case landed:
			landedHere = true
			sess.kickRetirementAfterAcceptance(ca.T)
			return ca.Gen, r.Tenure, r.Nonce, ref, nil
		case retry == mqttAcceptNoRetry:
			return _EMPTY_, _EMPTY_, _EMPTY_, nil, serr
		case retry == mqttAcceptRecomposeShared:
			if budget.sharedShardAllowance().absorbs() {
				attempt--
			}
			sess.authorityContentionWait()
		}
	}
	return _EMPTY_, _EMPTY_, _EMPTY_, nil, fmt.Errorf("the acceptance of %q did not land within %d compositions", id, fg.budget(mqttForegroundAcquireAttempts))
}

// mqttAcceptRetry is how a failed acceptance that did not land is to be retried.
type mqttAcceptRetry uint8

const (
	// mqttAcceptNoRetry: landed, or refused with the error returned beside it.
	mqttAcceptNoRetry mqttAcceptRetry = iota
	// mqttAcceptRecompose: the authority moved past the frozen batch, which can never land.
	mqttAcceptRecompose
	// mqttAcceptRecomposeShared: a shared shard the batch expected (its lifecycle registry shard, or
	// a Clean Start handoff's directory shard) moved under it, so it can never land. Another
	// client's write, which the CONNECT's derived budget does not count (frozen_shared_members.go).
	mqttAcceptRecomposeShared
)

// resolveAcceptance classifies a failed acceptance batch: landed (adopted here), proven never
// to land (retry with a fresh composition), or an error the CONNECT refuses on.
func (sess *mqttSession) resolveAcceptance(jsa *mqttJSA, detail mqttSessSaveDetail, nonce string,
	retryOK, stepAllow func() error) (landed bool, retry mqttAcceptRetry, err error) {

	t := detail.acceptShape
	if t == nil {
		return false, mqttAcceptNoRetry, detail.rawErr
	}
	a := t.Attempt
	// sharedMoved decides a refusal under a shared member that moved: the frozen batch cannot land
	// after the shared read, but an earlier ambiguous send may have landed before it, so the
	// authority is read AFTER it. Ours is landed; a readable other answer recomposes; an unreadable
	// one refuses, because it does not prove the earlier send did not land.
	sharedMoved := func() (handled, landed bool, retry mqttAcceptRetry, err error) {
		moved, merr := jsa.sharedMembersMoved(t)
		if merr != nil {
			return true, false, mqttAcceptNoRetry, fmt.Errorf("the acceptance of %q is unresolved: %w", a.ID, merr)
		}
		if !moved {
			return false, false, mqttAcceptNoRetry, nil
		}
		al := jsa.loadOutboundAuthority(a.ID, a.Epoch)
		switch {
		case al.status == mqttOutboundValid && al.rec != nil && al.rec.Life != nil && al.rec.Life.Accept.Nonce == nonce:
			sess.adoptCommittedMetadata(detail, al.seq+1)
			return true, true, mqttAcceptNoRetry, nil
		case al.status != mqttOutboundValid && al.status != mqttOutboundAbsent:
			return true, false, mqttAcceptNoRetry, fmt.Errorf("the acceptance of %q is unresolved: its authority reads %v", a.ID, al.status)
		}
		return true, false, mqttAcceptRecomposeShared, nil
	}
	for {
		// SAME-SUBJECT CONTENTION (10164) DECIDED NOTHING: the batch is atomic and a rejected
		// send stored no member. Unless a shared member it expects has moved — then it can never
		// land — the SAME frozen batch is re-sent within the CONNECT's create-retry allowance, after
		// the contention backoff so the competing proposal can apply, never recomposed.
		if mqttIsMetadataContention(detail.rawErr) {
			if handled, ok, rt, serr := sharedMoved(); handled {
				return ok, rt, serr
			}
			if rerr := retryOK(); rerr != nil {
				return false, mqttAcceptNoRetry, rerr
			}
			sess.authorityContentionWait()
			authSeq, cerr := jsa.commitAuthorityTransition(t)
			if cerr == nil {
				sess.adoptCommittedMetadata(detail, authSeq+1)
				return true, mqttAcceptNoRetry, nil
			}
			detail.rawErr = cerr
			continue
		}
		al := jsa.loadOutboundAuthority(a.ID, a.Epoch)
		if h := mqttTestAcceptResolverReadHook.Get(); h != nil {
			h(a.ID)
		}
		switch {
		case al.status == mqttOutboundValid && al.rec != nil && al.rec.Life != nil && al.rec.Life.Accept.Nonce == nonce:
			// LANDED. The record is the batch's last member, right after the authority.
			sess.adoptCommittedMetadata(detail, al.seq+1)
			return true, mqttAcceptNoRetry, nil
		case al.status != mqttOutboundValid && al.status != mqttOutboundAbsent:
			return false, mqttAcceptNoRetry, fmt.Errorf("the acceptance of %q is unresolved: its authority reads %v", a.ID, al.status)
		}
		stale := (t.Prev == nil) != (al.status == mqttOutboundAbsent) || (t.Prev != nil && al.seq != t.PrevSeq)
		if stale {
			// The frozen batch expects an authority that no longer stands, so it can never land.
			// If its record CAS was what refused it, the record moved too.
			if ce := jsAPIError(detail.rawErr); ce != nil && mqttIsRecordCASRejection(ce) && sess.recordMovedFrom(jsa, detail) {
				return false, mqttAcceptNoRetry, errMQTTAcceptRecordMoved
			}
			return false, mqttAcceptRecompose, nil
		}
		// The authority stands as frozen. A shared member that moved is decided before the record:
		// a CAS rejection means the record moved only when nothing shared did.
		if handled, ok, rt, serr := sharedMoved(); handled {
			return ok, rt, serr
		}
		// THE QOS 1 CHECKPOINT MOVED: another writer's move, or this very attempt landing between the
		// authority read above and this one. The authority is read again: its nonce is this
		// attempt's, it landed and is adopted; otherwise the acceptance recomposes over a fresh read
		// rather than taking the session record for moved (qos1_checkpoint.go).
		if moved, cerr := jsa.acceptCheckpointMoved(t); cerr != nil {
			return false, mqttAcceptNoRetry, fmt.Errorf("the acceptance of %q is unresolved: %w", a.ID, cerr)
		} else if moved {
			al2 := jsa.loadOutboundAuthority(a.ID, a.Epoch)
			switch {
			case al2.status == mqttOutboundValid && al2.rec != nil && al2.rec.Life != nil && al2.rec.Life.Accept.Nonce == nonce:
				sess.adoptCommittedMetadata(detail, al2.seq+1)
				return true, mqttAcceptNoRetry, nil
			case al2.status != mqttOutboundValid && al2.status != mqttOutboundAbsent:
				return false, mqttAcceptNoRetry, fmt.Errorf("the acceptance of %q is unresolved: its authority reads %v", a.ID, al2.status)
			}
			return false, mqttAcceptRecompose, nil
		}
		if ce := jsAPIError(detail.rawErr); ce != nil && mqttIsRecordCASRejection(ce) {
			// The authority and the shared members stand as frozen and the batch was refused: the
			// record moved.
			return false, mqttAcceptNoRetry, errMQTTAcceptRecordMoved
		}
		// The authority stands as frozen and the outcome is unknown: re-send the SAME batch,
		// which lands or is refused, and decide again.
		if rerr := stepAllow(); rerr != nil {
			return false, mqttAcceptNoRetry, rerr
		}
		sess.authorityContentionWait()
		authSeq, cerr := jsa.commitAuthorityTransition(t)
		if cerr == nil {
			sess.adoptCommittedMetadata(detail, authSeq+1)
			return true, mqttAcceptNoRetry, nil
		}
		detail.rawErr = cerr
	}
}

// recordMovedFrom reports whether the session record is no longer at the base an acceptance was
// composed over. A read that fails reports no movement: it proves none, and the caller refuses.
func (sess *mqttSession) recordMovedFrom(jsa *mqttJSA, detail mqttSessSaveDetail) bool {
	smsg, err := jsa.loadSessionMsg(detail.domainTk, detail.cidHash)
	if err != nil {
		return !isErrorOtherThan(err, JSNoMessageFoundErr) && detail.baseSeq != 0
	}
	return smsg == nil || smsg.Sequence != detail.baseSeq
}

// acceptReadsMoved reports whether a rival for this client ID moved what a refused composition read,
// so that the CONNECT decides again from the restore; false makes the refusal final.
//
// NO REFUSAL IS FINAL UNTIL ITS READS ARE KNOWN TO HAVE STOOD TOGETHER. A CONNECT reads its record,
// then the authority, then what that authority names, and a rival that lands between two of them
// makes them contradict each other in ways a consistent store never does. THE OWNERSHIP IS READ
// AGAIN AFTER THE RECORD, never the record alone: a rival that created the session and tore it down
// leaves the record absent, as it was first read. Of the registry shard only this client's own
// entries count, active and retiring, since every other client's creation moves the shard. A read
// that fails proves no movement.
func (sess *mqttSession) acceptReadsMoved(jsa *mqttJSA, read mqttSessSaveDetail, id, epoch string,
	al mqttAuthorityLoad, reg mqttRegistryLoad) bool {

	readable := func(s mqttOutboundLoadStatus) bool { return s == mqttOutboundValid || s == mqttOutboundAbsent }
	if !readable(al.status) {
		return false
	}
	if sess.recordMovedFrom(jsa, read) {
		return true
	}
	now := jsa.loadOutboundAuthority(id, epoch)
	if !readable(now.status) {
		return false
	}
	if now.status != al.status || now.seq != al.seq {
		return true
	}
	if al.status != mqttOutboundAbsent || !readable(reg.status) {
		return false
	}
	h := getHash(id)
	shard := jsa.loadLifecycleRegistryShard(epoch, mqttLifecycleRegistryShardFor(h))
	if !readable(shard.status) {
		return false
	}
	wasActive, hadActive := reg.rec.Active[h]
	active, hasActive := shard.rec.Active[h]
	wasRetiring, hadRetiring := reg.rec.Retiring[h]
	retiring, hasRetiring := shard.rec.Retiring[h]
	return hadActive != hasActive || wasActive != active || hadRetiring != hasRetiring || wasRetiring != retiring
}

// errMQTTAcceptanceLost reports that this CONNECT's pending acceptance was superseded or
// abandoned before it could bind: the CONNECT refuses before CONNACK and never serves.
var errMQTTAcceptanceLost = errors.New("this connection's acceptance is no longer pending")

// bindAcceptance binds this CONNECT's pending acceptance before CONNACK (plan 5.1's bind
// resolver, authority-only: the bind moves no record).
func (sess *mqttSession) bindAcceptance(budget *mqttOwnershipBudget, nonce string, retryOK func() error) error {
	jsa := budget.deadlineView(sess.jsa)
	id := sess.id
	epoch := _EMPTY_
	if sess.asm != nil {
		epoch = sess.asm.sessStreamEpoch
	}
	// Foreground, as the acceptance is: no background authority write is admitted beside it.
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	var frozen *mqttAuthorityTransition
	// Charged by cause, as the acceptance is: a recomposition after the authority moved is
	// contention (the derived budget and the deadline); a re-send of the unchanged frozen bind,
	// whose outcome is unknown, charges retryOK.
	for attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++ {
		if attempt > 0 {
			if rerr := mqttOwnershipStepAllowed(budget, time.Now(), "bind re-attempt"); rerr != nil {
				return rerr
			}
		}
		al := jsa.loadOutboundAuthority(id, epoch)
		if al.status != mqttOutboundValid || al.rec == nil || al.rec.Life == nil {
			return fmt.Errorf("binding the acceptance of %q: its authority reads %v", id, al.status)
		}
		p := al.rec.Life.Pending
		if frozen != nil && (p == nil || p.Nonce != nonce) {
			// The pending acceptance is gone: the bind landed, or something else displaced it.
			// Only the bind's own outcome says which.
			if h, herr := mqttNewTransitionHandle(frozen); herr == nil {
				if v := jsa.resolveTransitionHandle(h); v == mqttTransitionLanded || v == mqttTransitionSuperseded {
					return nil
				}
			}
		}
		switch {
		case p == nil || p.Nonce != nonce:
			return errMQTTAcceptanceLost
		case frozen == nil || al.seq != frozen.PrevSeq:
			// No bind sent yet, or the authority moved past the frozen one's expectation (which
			// can therefore never land): compose against what stands.
			t, cerr := mqttComposeBind(al.rec, al.seq, mqttNewInflightNonce(), nonce)
			if cerr != nil {
				return cerr
			}
			frozen = t
		default:
			// The authority stands as the frozen bind expects and its outcome is unknown: the
			// same batch is re-sent, charged to the CONNECT's re-attempt allowance.
			if rerr := retryOK(); rerr != nil {
				return rerr
			}
		}
		mqttAcceptReadToSend(id, "bind")
		if _, err := jsa.commitAuthorityTransition(frozen); err == nil {
			return nil
		}
	}
	return fmt.Errorf("binding the acceptance of %q did not land within %d attempts", id, fg.budget(mqttForegroundAcquireAttempts))
}

// observeAcceptanceCommit fires the accepted-CONNECT store observation seam (sess_accept_fact.go)
// for an acceptance batch: the fact, the record, and the authority in the receipt's place, since
// the authority is what now records which acceptance won. Built only when there is an observer.
func (jsa *mqttJSA) observeAcceptanceCommit(phase mqttAcceptStorePhase, batchID string,
	t *mqttAuthorityTransition, seq uint64) error {

	h := jsa.acceptObs.Load()
	if h == nil || t.Record == nil {
		return nil
	}
	obs := mqttAcceptStoreObs{
		Phase: phase, RecSubj: t.Record.subj, RecDigest: mqttRecordDigest(t.Record.body),
		BatchID: batchID, Seq: seq,
	}
	if t.Auth != nil {
		body, _ := json.Marshal(t.Auth)
		obs.RecptSubj = mqttOutboundAuthoritySubject(getHash(t.Attempt.ID))
		obs.RecptDigest = mqttRecordDigest(body)
	}
	return (*h)(obs)
}

// kickRetirementAfterAcceptance is the prompt driver a landed acceptance owes the client's
// earlier generations.
//
// THE SUCCESSOR'S ACCEPT DRIVES EVERY GENERATION ITS CLIENT LEFT UNRETIRED (issue #209). The
// broker that ended a generation kicked its recovery root, but that drive lives in the ending
// broker's process: a broker that stops right after a teardown — a session that ends with the
// shutdown, as a clean session does — can end it with work outstanding and keeps nothing durable
// about it. The landed authority's lifecycle lists every noncurrent, unretired generation
// (Outstanding, including a Clean Start handoff's predecessor, whose closure this same batch
// wrote), so the broker that now serves the client kicks each one's root, newest first and in one
// admission, so the generation just discarded takes the kick set's slot ahead of older ones. A kick is an enqueue:
// a generation whose closure or root is gone reads Gone at the worker, and whatever the bounded
// drive leaves is the periodic pass's.
//
// A reopen or a displacement also discharges the pending releases of earlier generations in its
// own batch, and a generation whose recovery visit already found its release pending has no other
// prompt driver than the lifecycle drive kicked here.
func (sess *mqttSession) kickRetirementAfterAcceptance(t *mqttAuthorityTransition) {
	if sess.asm == nil || t == nil || t.Attempt == nil {
		return
	}
	if t.Auth != nil {
		sess.kickOutstandingRecovery(t.Auth.Life)
	}
	switch t.Attempt.Kind {
	case mqttTransitionAcceptReopen, mqttTransitionAcceptDisplace:
		sess.asm.kickLifecycleRetirement(sess.id)
	}
}

// kickUnlandedAcceptanceRecovery is the kick an acceptance owes when it returns without confirming
// that t landed: the generations its PRIOR authority listed outstanding, whose closures were all
// committed before t was composed. A create has no prior authority and kicks nothing.
func (sess *mqttSession) kickUnlandedAcceptanceRecovery(t *mqttAuthorityTransition) {
	if t != nil && t.Prev != nil {
		sess.kickOutstandingRecovery(t.Prev.Life)
	}
}

// kickOutstandingRecovery kicks the recovery root of every generation life lists outstanding,
// newest first and in ONE admission, so at the kick set's cap the generation just discarded takes
// the first free slot whatever a worker frees meanwhile.
func (sess *mqttSession) kickOutstandingRecovery(life *mqttLifecycleState) {
	if sess.asm == nil || life == nil {
		return
	}
	out := append([]mqttOutstandingGen(nil), life.Outstanding...)
	sort.Slice(out, func(i, j int) bool { return out[i].Ord > out[j].Ord })
	gens := make([]string, 0, len(out))
	for _, o := range out {
		gen, err := mqttGenToken(life.L, o.Ord)
		if err != nil {
			continue // an ordinal the validated authority could not carry: nothing to name
		}
		gens = append(gens, gen)
	}
	sess.asm.kickRecoveryRoots(sess.id, sess.asm.sessStreamEpoch, gens...)
}
