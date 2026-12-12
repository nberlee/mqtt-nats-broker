// Copyright 2020-2026 The NATS Authors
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

// Session expiry: the client-side expiry and lifetime helpers, remote expiry reconciliation,
// expiry scheduling and firing, the pending-discard worker, and the periodic expiry sweep.

package mqtt

import (
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"
)

// mqttSessionExpiry reads THIS connection's effective Session Expiry Interval —
// deliberately its own copy and not the session's, which a replacement
// connection may already have overwritten (see mqtt.sessionExpiry). 0 for a
// connection that never completed CONNECT, which also means "the session ends
// when this connection closes", so its Will is due immediately: the right
// default.
//
// No lock held on entry.
func (c *client) mqttSessionExpiry() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mqtt == nil {
		return 0
	}
	return c.mqtt.sessionExpiry
}

// mqttSessionIsCleanForExpiry reports whether a session with this Session Expiry
// Interval ends at connection close. It is the ONE definition of the derivation
// Spec5 [3.1.2.11.2] fixes: clean and the interval are one fact, not two, and a
// writer that moves one without the other leaves a record whose resume decision
// and whose expiry sweep disagree (issue #45).
func mqttSessionIsCleanForExpiry(expiry uint32) bool { return expiry == 0 }

// mqttLifetimeOverride reads the lifetime a v5 DISCONNECT on THIS connection
// instructed the session to end on, or nil when it carried no Session Expiry
// Interval property. See mqtt.lifetimeOverride: it is an obligation of an
// accepted connection, and deliberately not the same fact as sessionExpiry
// above, which also carries a CONNECT's merely REQUESTED terms.
//
// No lock held on entry.
func (c *client) mqttLifetimeOverride() *uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mqtt == nil {
		return nil
	}
	return c.mqtt.lifetimeOverride
}

// reconcileRemoteSessionExpiry reconciles this replica's local session-expiry
// timer from the authoritative persisted record after the session-record watch
// observed a remote session persist for a client this replica does not own
// locally. It runs on a spawned, admitted worker (never inline in the delivery
// callback) because loadSessionMsg is a blocking JSA request.
//
// st is the *sessionReconcileState the callback incremented for idHash; it is
// passed in (not re-fetched) so the inFlight decrement targets exactly that entry.
// observedSeq is the PubAck sequence the callback saw. All timer decisions are made
// atomically under as.mu: a newer observation (watermark) or a live local session
// (ownership) makes this worker leave the timer untouched, because expireSessionFired's
// in-memory path does not re-validate the deadline and could otherwise clear a
// newer generation early. Spec5 [3.1.2.11.2].
//
// No lock held on entry.
func (as *mqttAccountSessionManager) reconcileRemoteSessionExpiry(s *Server, idHash string, observedSeq uint64, st *sessionReconcileState) {
	// Lifecycle-tied prune: decrement the exact state the callback incremented, then
	// prune through the ONE helper. Deleting on `inFlight == 0` alone — which this
	// path used to do — is what let a no-local worker erase a RESIDENT session's
	// undecided eviction trigger, since the two kinds share one entry. Runs on every
	// exit path, so a worker parked before mu keeps its own entry alive and can never
	// resume into a pruned-away watermark. See pruneReconcileEntryLocked.
	defer func() {
		as.mu.Lock()
		if st.inFlight > 0 {
			st.inFlight--
		}
		as.pruneReconcileEntryLocked(idHash, st)
		as.mu.Unlock()
	}()

	// Sample this client's slot-write count BEFORE the read: a write after this point is one
	// this worker's read cannot be shown to be newer than (issue #231).
	as.mu.Lock()
	writes := st.slotWrites
	as.mu.Unlock()

	// Re-read the authoritative record. Missing/undecodable leaves nothing to
	// reconcile (mirrors loadExpiringSessionRecord's warning behavior).
	smsg, err := as.jsa.loadSessionMsg(as.domainTk, idHash)
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			s.Warnf("MQTT remote session-expiry reconciliation: unable to load session record: %v", err)
		}
		return
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		s.Warnf("MQTT remote session-expiry reconciliation: unable to decode session record at sequence %v: %v", smsg.Sequence, err)
		return
	}
	// Defensive: never arm from a snapshot older than the write we observed. In
	// practice loadSessionMsg returns the subject's last message, whose sequence is
	// >= observedSeq unless the record was deleted (handled above as not-found), so
	// this is a guard rather than a live path.
	if smsg.Sequence < observedSeq {
		return
	}

	// Test seam: park after the load, before the decision lock, so worker-ordering
	// tests can race a newer worker or a local reconnect/re-disconnect ahead.
	as.mu.RLock()
	pause := as.testReconcilePause
	as.mu.RUnlock()
	if pause != nil {
		pause(idHash)
	}

	as.mu.Lock()
	defer as.mu.Unlock()
	// Shutdown: do not install new timers.
	if as.pendingExpiries == nil {
		return
	}
	// Worker-ordering guard: a newer observation for this client supersedes us. Equal
	// is fine — a duplicate observation applies the same decision idempotently.
	if observedSeq < st.latest {
		return
	}
	// Ownership guard: a local session appeared after the callback handed work off (a
	// reconnect, possibly followed by a local re-disconnect that already armed the
	// correct later timer). Its lifecycle owns the timer; leave it untouched. A refusing
	// CONNECT settles what this return leaves (settleConnectExpiryOwedLocked).
	if _, ok := as.sessByHash[idHash]; ok {
		return
	}
	// Slot guard (issue #231): the watermark orders reconcile workers against each other, but
	// a watch delivery can be delayed or lost, so a LOCAL writer can act on a newer record
	// than this worker read: a fire that read it and installed a timer (the count moved), or a
	// fire that is reading it right now (its entry is untouched until it decides, so the count
	// cannot see it; its timer has been dispatched). In either case this worker's read is not
	// known to be the newest, and applying it could replace or cancel the right deadline.
	// Hand the decision to a fresh read instead: an immediate fire under a fresh token, which
	// reads the record now and decides under that token; an in-flight reader yields on its
	// own. A sweep that observed a newer record than this read (as.sweepSeen) is the same
	// conflict seen from the walk: it left the slot alone, so it armed nothing for that record.
	// Every branch below writes the slot, so stopping a still-pending timer here costs nothing.
	if st.slotWrites != writes || as.sweepSeen[idHash] > smsg.Sequence || as.expiryDispatchedLocked(idHash) {
		as.scheduleSessionExpiryLocked(s, idHash, 0)
		return
	}
	// Decide from the authoritative record.
	if ps.DisconnectedAt == 0 || ps.ExpiryInterval == 0 || ps.ExpiryInterval == mqttSessionNeverExpire {
		// Connected, zero-expiry, or never-expire: nothing should expire this
		// session; drop any local timer armed from a superseded record.
		as.cancelSessionExpiryLocked(idHash)
		return
	}
	if remaining := time.Until(mqttSessionExpiryDeadline(ps.DisconnectedAt, ps.ExpiryInterval)); remaining > 0 {
		as.scheduleSessionExpiryLocked(s, idHash, remaining)
		return
	}
	// Already due: arm a 0-delay timer that fires on its own goroutine into the
	// record-based cleanup path (its own connecting guard + sequence-targeted
	// delete). Do not call expireSessionFromRecord inline — it would re-enter mu and
	// issue JSA requests under the lock.
	as.scheduleSessionExpiryLocked(s, idHash, 0)
}

// mqttSessionExpiryDeadline is the first instant at which a finite Session Expiry Interval is
// PROVEN to have elapsed since the disconnect: the stamp is whole Unix seconds, so the
// disconnect itself lies somewhere in [stamp, stamp+1), and stamp+interval would end a session
// up to a second before its interval has passed. One second later than that is never early,
// and at most a second late measured from the sampled stamp. Spec5 [3.1.2.11.2]. Every
// decision and every timer that dates a session's expiry from its stamp asks this; none adds
// the interval to the stamp itself.
func mqttSessionExpiryDeadline(disconnectedAt int64, interval uint32) time.Time {
	return time.Unix(disconnectedAt+int64(interval)+1, 0)
}

// mqttSessionOverdue reports whether a disconnected session's finite interval has elapsed at
// now. A connected session (no stamp), a zero interval (ended at the close by its own route)
// and a session that never expires are never overdue here.
func mqttSessionOverdue(disconnectedAt int64, interval uint32, now time.Time) bool {
	return disconnectedAt > 0 && interval > 0 && interval != mqttSessionNeverExpire &&
		!now.Before(mqttSessionExpiryDeadline(disconnectedAt, interval))
}

// mqttTestExpiryNotDueHookV observes expireSessionFired returning on a deadline that has not
// passed, by client ID hash. Nil in production.
var mqttTestExpiryNotDueHookV atomic.Pointer[func(idHash string)]

// mqttTestExpiryFireResolvedHookV observes a fired expiry that has resolved its resident
// session and captured its tracker, before it acquires a lease or claims the client-ID gate:
// the window in which a resume can run underneath it. Nil in production.
var mqttTestExpiryFireResolvedHookV atomic.Pointer[func(idHash string)]

// mqttTestExpiryFireEntryHookV observes a fired expiry starting, with its token. Nil in
// production.
var mqttTestExpiryFireEntryHookV atomic.Pointer[func(idHash string, fired uint64)]

// mqttTestExpiryFireExitHookV observes a fired expiry returning, whatever it decided, with the
// token it fired under (zero for a direct caller). Nil in production.
var mqttTestExpiryFireExitHookV atomic.Pointer[func(idHash string, fired uint64)]

// scheduleSessionExpiry arms a timer to clean up a disconnected client's session
// once its MQTT 5.0 Session Expiry Interval elapses. The timer is keyed by the
// client ID hash (the same token used in the session-persist stream) so both a
// local reconnect and an observed remote record write can cancel it via
// cancelSessionExpiry / cancelSessionExpiryLocked. Spec5 [3.1.2.11.2].
//
// Deadlines survive a restart via the persisted disconnect time and
// sweepSessionExpiries. A surviving replica also re-arms the timer when it
// observes the persisted disconnect: the session-record watch reconciles the
// deadline for a session it does not own locally, so the session no longer
// lingers until a reconnect or the periodic sweep if the owning broker dies.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) scheduleSessionExpiry(s *Server, idHash string, delay time.Duration) {
	as.mu.Lock()
	defer as.mu.Unlock()
	as.scheduleSessionExpiryLocked(s, idHash, delay)
}

// scheduleSessionExpiryLocked is scheduleSessionExpiry for callers already holding
// as.mu (e.g. the remote-expiry reconciliation worker, which must decide and arm
// atomically under the lock). Spec5 [3.1.2.11.2].
func (as *mqttAccountSessionManager) scheduleSessionExpiryLocked(s *Server, idHash string, delay time.Duration) {
	// nil map => account manager is shutting down; do not schedule.
	if as.pendingExpiries == nil {
		return
	}
	// Defensive: replace any existing timer for this client ID hash.
	if old, ok := as.pendingExpiries[idHash]; ok {
		old.timer.Stop()
	}
	as.armFreshExpiryLocked(s, idHash, delay, 0)
}

// armFreshExpiryLocked installs a new entry under a freshly minted token, carrying loadRetry
// (non-zero only when it replaces an entry that was backing off a failed record load: a sweep
// pull-forward, or a refused CONNECT's release, issue #234). The caller has stopped or removed
// whatever was installed.
//
// as.mu must be held, and as.pendingExpiries must be non-nil.
func (as *mqttAccountSessionManager) armFreshExpiryLocked(s *Server, idHash string, delay, loadRetry time.Duration) {
	// The callback captures ITS OWN INSTALL TOKEN, so expireSessionFired can prove the fire
	// it is servicing is the one still installed. Without that, a callback that already
	// fired and then lost as.mu to a cancel-and-re-arm would consume the REPLACEMENT's
	// entry and act on whatever session is current by then — a stale expiry aliased
	// onto a fresh incarnation (issue #40 unit 1).
	//
	// A token rather than the *time.Timer the closure would otherwise have to read:
	// AfterFunc can fire before its own assignment completes, so capturing the timer
	// variable is a data race on the install itself.
	token := as.nextExpiryToken()
	as.installExpiryLocked(idHash, mqttPendingExpiry{
		timer:     time.AfterFunc(delay, func() { as.expireSessionFired(s, idHash, token) }),
		token:     token,
		loadRetry: loadRetry,
	})
}

// installExpiryLocked and dropExpiryLocked are the ONLY writes of a pendingExpiries entry
// (shutdown's whole-map teardown aside), so every write is counted for a reconcile worker that
// may be deciding from an older read of the same client's record (issue #231). A source census
// pins that no other code assigns or deletes an entry.
//
// as.mu must be held.
func (as *mqttAccountSessionManager) installExpiryLocked(idHash string, t mqttPendingExpiry) {
	as.pendingExpiries[idHash] = t
	as.noteExpirySlotWriteLocked(idHash)
}

func (as *mqttAccountSessionManager) dropExpiryLocked(idHash string) {
	delete(as.pendingExpiries, idHash)
	delete(as.sweepSeen, idHash)
	as.noteExpirySlotWriteLocked(idHash)
}

func (as *mqttAccountSessionManager) noteExpirySlotWriteLocked(idHash string) {
	if st := as.reconcileWM[idHash]; st != nil {
		st.slotWrites++
	}
}

// expiryDispatchedLocked reports whether an entry is installed whose callback has already been
// dispatched: a fire that is reading (or about to read) the record and has not decided yet.
// Stop is the timer's own answer, so no separately sampled instant can go stale. A still-pending
// timer is STOPPED by the probe, so only a caller about to replace or drop the entry may ask.
//
// as.mu must be held.
func (as *mqttAccountSessionManager) expiryDispatchedLocked(idHash string) bool {
	t, ok := as.pendingExpiries[idHash]
	return ok && !t.timer.Stop()
}

// mqttPendingExpiry is one armed session-expiry timer plus the INSTALL TOKEN its
// callback captured. The token is what lets a fired callback prove the entry it
// finds under its client ID hash is its own: the map is keyed by hash, and a
// reconnect-and-redisconnect replaces the entry, so presence alone would let a
// stale callback consume the replacement's and expire a session it never named
// (issue #40 unit 1).
type mqttPendingExpiry struct {
	timer *time.Timer
	token uint64
	// loadRetry is the backoff of a fire whose record load failed for a reason other than
	// "not found": zero until the first failure, then mqttExpiryFireRetry, doubling per
	// consecutive failure up to the sweep interval (issue #231). A persistently unreadable
	// store therefore costs one load per affected client per sweep interval, not one a second.
	loadRetry time.Duration
}

// nextExpiryToken mints an install token. Monotonic per account manager and never
// reused, so no two installs can be confused for one another.
//
// as.mu must be held.
func (as *mqttAccountSessionManager) nextExpiryToken() uint64 {
	as.expiryTokens++
	return as.expiryTokens
}

// cancelSessionExpiry stops and removes a pending session-expiry timer for the
// given client ID hash, if any. Called when a new connection resumes the session
// before the interval elapses. Returns true if one was cancelled. Idempotent.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) cancelSessionExpiry(idHash string) bool {
	as.mu.Lock()
	defer as.mu.Unlock()
	return as.cancelSessionExpiryLocked(idHash)
}

// cancelSessionExpiryLocked is cancelSessionExpiry for callers already holding
// as.mu (e.g. the session-persist callback, which cancels on an observed remote
// record write — the record moved, whoever moved it).
func (as *mqttAccountSessionManager) cancelSessionExpiryLocked(idHash string) bool {
	t, ok := as.pendingExpiries[idHash]
	if !ok {
		return false
	}
	t.timer.Stop()
	as.dropExpiryLocked(idHash)
	return true
}

// expireSessionFired removes and clears a session whose Session Expiry Interval has
// elapsed, unless it was cancelled (reconnect/takeover) or the account manager is
// shutting down, through the same removeSession + clear path as a clean disconnect;
// a session not in the in-memory maps is re-verified against the persisted record
// first. Spec5 [3.1.2.11.2]. It carries the install token of the timer that fired so
// the identity check can prove it is still the installed one (issue #40 unit 1). A zero
// token is a direct caller and skips the check.
func (as *mqttAccountSessionManager) expireSessionFired(s *Server, idHash string, fired uint64) {
	if h := mqttTestExpiryFireEntryHookV.Load(); h != nil {
		(*h)(idHash, fired)
	}
	if h := mqttTestExpiryFireExitHookV.Load(); h != nil {
		defer (*h)(idHash, fired)
	}
	as.mu.Lock()
	// nil map => account manager shutdown; the entry (if any) is being torn down.
	if as.pendingExpiries == nil {
		as.mu.Unlock()
		return
	}
	t, ok := as.pendingExpiries[idHash]
	if !ok {
		// Cancelled between the timer firing and acquiring the lock.
		as.mu.Unlock()
		return
	}
	// IDENTITY, not just presence: the map is keyed by client ID hash and a
	// reconnect-and-redisconnect replaces the entry, so an already-fired callback
	// that lost this lock would otherwise consume the REPLACEMENT's entry (issue #40
	// unit 1). A zero token is a direct caller and keeps the presence-only behaviour.
	if fired != 0 && t.token != fired {
		as.mu.Unlock()
		return
	}
	// The backoff this entry carries from earlier failed fires (record loads, unclaimable
	// discards), read while the entry is still this fire's.
	priorRetry := t.loadRetry
	sess, inMem := as.sessByHash[idHash]
	if !inMem {
		// The record route keeps the entry installed across its read too, and decides under
		// this token (issue #231): a cancel or a newer install during the read reaches it, so
		// a read that paused across a resume, a newer close or a fresher reader never replaces
		// their deadline with its own. The MATCHED token is forwarded, so a direct caller
		// simulating a fire (token zero) settles the entry exactly as a real fire does.
		as.mu.Unlock()
		as.expireSessionFromRecord(s, idHash, t.token)
		return
	}
	// THE ENTRY STAYS INSTALLED until this fire claims the client-ID gate (issue #222).
	// Every cancel of this deadline (a resuming CONNECT's, under ITS gate; an eviction's; a
	// reconciliation's) and every replacement (a newer close's) acts on that entry, so as
	// long as it is installed a cancel reaches this callback too. Consuming it here, before
	// the claim, is what let a callback descheduled across a resume decide against terms it
	// was never armed for: the resume's cancel found nothing, and the fire then expired a
	// session the client had just resumed. claimGateForExpiry consumes it, in the same
	// critical section that claims the gate, and only while it is still this fire's.
	as.mu.Unlock()

	// ADMITTED as a Will worker for the whole fire, as the eviction is: both of its removals may
	// take the resident's parked action, and shutdown must not pass Phase 3 while one holds it
	// undischarged. A fire refused admission touches nothing, so the action stays parked on the
	// resident for shutdown's own discharge (dischargeParkedWillsAtShutdown, issue #238).
	if !s.admitWillWorker() {
		return
	}
	defer s.willWorkerWG.Done()

	// ACQUIRE BEFORE THE GATE (issue #40 unit 1). The lease proves this fire is acting
	// for the incarnation it resolved, and taking it first is what keeps a fire
	// against a RETIRING incarnation from holding the client-ID gate while a
	// retirement waits: a refused acquisition re-arms and returns without ever
	// touching the gate. The tracker's acquire never parks, for the same reason.
	//
	// The tracker pointer is READ UNDER sess.mu: setIncarnationLocked replaces it
	// there, so sampling it unlocked is a data race with a concurrent re-mint — and
	// would defeat the very boundary this acquisition is.
	sess.mu.Lock()
	tr := sess.leases
	sess.mu.Unlock()
	if h := mqttTestExpiryFireResolvedHookV.Load(); h != nil {
		(*h)(idHash)
	}
	selfLease, ok := tr.acquire()
	if !ok {
		// The incarnation is retiring or retired: this expiry is not its business now.
		// Retry later, and ONLY while this fire's own entry is still installed: a
		// re-mint's CONNECT cancelled it, and a newer close replaced it with its own
		// token, so neither can be overwritten by a retry of a deadline nobody owes.
		as.deferExpiryFire(s, idHash, fired)
		return
	}
	// DEFERRED IMMEDIATELY, before any exit below can be taken: an owner that leaks
	// its lease leaves the incarnation permanently undrainable, so every later
	// retirement of this session would refuse. Promotion makes this idempotent, so
	// the retirement path below is unaffected.
	defer selfLease.release()
	if as.claimGateForExpiry(s, sess, idHash, fired) != mqttExpiryClaimed {
		return
	}
	// If the persisted record was bumped past our sequence, our in-memory copy is
	// stale: a resume (and possibly a re-disconnect) happened on another server and
	// its best-effort cancel to this server may have been lost. Do NOT act on our
	// stale state — drop the local copy and let the record-based path decide from
	// the authoritative record: it skips a still-connected or not-yet-due session
	// (re-arming as needed) and cleans up a due one using the record's own sequence
	// and consumers. A record that is not newer (or absent from a failed
	// best-effort disconnect save) leaves our in-memory view authoritative, so the
	// fired timer still cleans up and finite expiry is never silently skipped.
	// Spec5 [3.1.2.11.2].
	//
	// A higher record sequence is NOT evidence of a remote owner while this session's
	// own write is unresolved: an ambiguous write that actually LANDED with its
	// response lost leaves sess.seq stale and the record's sequence higher, so this
	// condition would be true for our own write and would evict the object — with its
	// pendingWrite, its retained continuations and its staged void-register verdicts —
	// before clear() could refuse. Sequence is not identity (see sess_uncertain.go,
	// which classifies by DIGEST); so while unresolved, fall through to the clear()
	// attempt, which refuses with the sentinel and parks the discard, and let
	// resolution decide ours-versus-foreign with the test that can actually tell them
	// apart. A foreign verdict evicts and drops the obligation; an "ours" verdict
	// adopts the landed sequence and discharges the discard against it.
	//
	// ONE uninterrupted record transaction covers the load, the sess.seq read and the
	// decision. A mutex sample alone is check-then-act — the fence is what serializes
	// record writers — and arming uncertainty requires a save, which requires this
	// fence, so nothing can change the decision's inputs underneath it. The seq read
	// belongs INSIDE for the same reason: a save landing between an outside sample and
	// the fence advances the real sequence and yields a false "superseded". See
	// sess_recordtx.go.
	tok := sess.beginRecordTx()
	var loadedSeq uint64
	if smsg, err := as.jsa.loadSessionMsg(as.domainTk, idHash); err == nil {
		loadedSeq = smsg.Sequence
	}
	sess.mu.Lock()
	seq := sess.seq
	uncertain := sess.seqUncertain
	sess.mu.Unlock()
	superseded := !uncertain && loadedSeq > seq
	// Test seam, fired with the fence still HELD and the load already done, carrying the
	// sequences the decision was made from: that pair is what states "one uninterrupted
	// transaction" as an assertion instead of a race.
	if h := mqttTestExpireDecisionHookV.Load(); h != nil {
		(*h)(sess, loadedSeq, seq, superseded)
	}
	if superseded {
		// Our copy is stale: drop it and hand off to the record-based path, which guards
		// against a concurrent CONNECT itself (its connecting check and a sequence-CAS'd
		// delete). The handoff is ONE fresh immediate timer, installed in the same critical
		// section that removes the resident and releases the gate (issue #231): its callback
		// finds the hash non-resident and reads under a token of its own, like any timer, and
		// it cannot meet its predecessor's gate. This fire consumed its own entry at the claim,
		// so an inline read here would be the one record read with nothing installed to prove
		// it still owns the deadline.
		//
		// The record transaction stays open through the removal: the decision read the
		// write as certain, and an off-readLoop save that lost its response could otherwise
		// make it uncertain between the decision and the removal.
		//
		// A PARKED DISCONNECT goes with the resident (issue #238). Its Will is the closing
		// connection's and nothing else holds it: the record route decides from the record,
		// and the eviction that would have taken the action finds no resident once this
		// removal lands. So it is taken in the same as.mu section that deresidents the
		// session, exactly as the eviction takes it (as.mu -> sess.mu), which makes the two
		// mutually exclusive, and its Will is discharged once every lock, the record token
		// and the gate are released. Only the Will: its expiry and discard belong to the
		// record route, which reads the authoritative record and may be looking at a
		// successor's session.
		as.mu.Lock()
		as.removeSession(sess, false)
		sess.mu.Lock()
		action := sess.takeDeferredDisconnectLocked()
		sess.mu.Unlock()
		var handoff uint64
		if as.pendingExpiries != nil {
			as.scheduleSessionExpiryLocked(s, idHash, 0)
			handoff = as.pendingExpiries[idHash].token
		}
		as.releaseSessGateLocked(sess.id)
		as.mu.Unlock()
		if terr := sess.endRecordTx(tok); terr != nil {
			s.Errorf("MQTT: %v", terr)
		}
		as.handoffVoidVerdictsOnGateRelease(sess)
		if h := mqttTestExpiryHandoffHookV.Load(); h != nil && handoff != 0 {
			(*h)(idHash, handoff)
		}
		if action != nil {
			// The same probe the eviction's tail fires, under the same contract: no lock,
			// no record token and no ownership gate held.
			if h := mqttTestWillPhaseProbeV.Load(); h != nil {
				(*h)(sess, as)
			}
			s.dischargeDeferredWill(as, sess, action)
		}
		return
	}
	// Released WITHOUT ending the generation — nothing was mutated — and before clear(),
	// which opens a transaction of its own because it ends the generation. An ambiguity
	// armed in that gap lands on clear()'s entry or in-fence refusal, so both branches
	// converge on the sentinel and the recovery below.
	if terr := sess.endRecordTx(tok); terr != nil {
		s.Errorf("MQTT: %v", terr)
	}

	// THE DEADLINE IS RE-READ HERE, and the placement is the point: past the
	// superseded handoff above, this object's own copy IS the authority, so refusing
	// on it cannot swallow a record-driven decision. A callback that passed its token
	// check can still be delayed while the client reconnects and disconnects again on
	// this broker: the reconnect resumes this same object and saves, so sess.seq
	// adopts the new sequence and nothing above distinguishes the newer incarnation of
	// the deadline from the one this fire was armed for. Expiring it then would
	// destroy a session whose lifetime has not elapsed, its subscriptions and queued
	// QoS state with it. The token identity narrows that window; the re-read closes it
	// (issue #40 unit 1).
	//
	// And it asks the ONE definition of due. A session that never expires, one whose
	// interval is zero (its close discards it, not a timer) and one with no disconnect
	// stamp are never due here. The last is not hypothetical: a close parked on an
	// unresolved write detaches the client and keeps the stamp in the parked action, not
	// on the session, and a sweep can have installed a timer from an older record after
	// the resume's cancel. Reading that session as due would evict the object the parked
	// action's resolver needs (issue #222).
	sess.mu.Lock()
	disconnectedAt, interval := sess.disconnectedAt, sess.expiryInterval
	sess.mu.Unlock()
	if !mqttSessionOverdue(disconnectedAt, interval, time.Now()) {
		if h := mqttTestExpiryNotDueHookV.Load(); h != nil {
			(*h)(idHash)
		}
		as.settleNotDueResident(s, sess, idHash, disconnectedAt, interval)
		return
	}

	// Authoritative cleanup: hold the session lock through clear() so a concurrent
	// CONNECT cannot restore the (possibly stale) persisted record and race the
	// teardown. Delete the session state (consumers, record), matching the
	// clean-disconnect path in mqttHandleClosedClient.
	//
	// A parked action rides the resident through this PROVISIONAL removal: a drain timeout puts
	// the resident back, and so does a refused discard parked in its place, and the action stays
	// with it. Every other exit is final, and there the action is taken and its Will discharged
	// once the gate is released (issue #238).
	var owed *mqttDeferredDisconnect
	defer func() {
		if owed != nil {
			if h := mqttTestWillPhaseProbeV.Load(); h != nil {
				(*h)(sess, as)
			}
			s.dischargeDeferredWill(as, sess, owed)
		}
	}()
	defer as.unlockSession(sess)
	final := true
	defer func() {
		if final {
			sess.mu.Lock()
			owed = sess.takeDeferredDisconnectLocked()
			sess.mu.Unlock()
		}
	}()
	as.removeSession(sess, true)
	// This fire's own lease is PROMOTED by the retirement below, so the drain does
	// not wait on the caller performing it; the deferred release above then becomes
	// an idempotent no-op (issue #40 unit 1).
	if err := sess.clearInner(true, selfLease, nil, nil); err != nil {
		if errors.Is(err, errMQTTClearRefusedBeforeClaim) {
			// No teardown claim could be established (the store did not answer): nothing was
			// deleted and the object is intact, so it is restored with its parked action. The
			// cause is the store, not a drain, and it may persist, so the re-arm backs off as a
			// failed record load does, capped at the sweep interval, and only the first failure
			// in a run warns (issue #238).
			final = false
			as.addSession(sess, true)
			next := mqttNextExpiryLoadRetry(priorRetry)
			as.mu.Lock()
			// nil map => the account manager is shutting down: nothing is re-armed.
			if as.pendingExpiries != nil {
				if old, ok := as.pendingExpiries[idHash]; ok {
					old.timer.Stop()
				}
				as.armFreshExpiryLocked(s, idHash, next, next)
			}
			as.mu.Unlock()
			if priorRetry == 0 {
				s.Warnf("MQTT session expiry for %q deferred: its teardown claim could not be established: %v", sess.id, err)
			} else {
				s.Debugf("MQTT session expiry for %q still deferred (retry in %v): %v", sess.id, next, err)
			}
			return
		}
		if errors.Is(err, errMQTTClearDrainTimeout) {
			// An admitted route or a queued effect of this incarnation is still
			// outstanding, so nothing was deleted and the object is admissible again
			// (the tracker was reopened). Restore residency and re-arm: the deadline
			// is still owed and a later fire retries the whole discard.
			final = false
			as.addSession(sess, true)
			as.scheduleSessionExpiry(s, idHash, mqttExpiryFireRetry.Get())
			s.Warnf("MQTT session expiry for %q deferred until its incarnation drains", sess.id)
			return
		}
		// The refusal deleted nothing, and the evicted object would take the unresolved
		// write's pendingWrite, its retained continuations and its staged void-register
		// verdicts with it — all of them lost outright, since only this object can classify
		// that write. This path has NO early uncertainty check, so the write is often
		// already unresolved when the timer fires rather than going ambiguous under us;
		// either way the sentinel says nothing was deleted, which is what makes the discard
		// recoverable. Park it with the deadline the client actually earned and restore
		// residency; the deferred as.unlockSession above then releases the gate and runs the
		// void-verdict handoff for a session that is resident again. Keyed on the SENTINEL
		// alone. See reparkRefusedDiscard.
		// TERMINAL on a superseded teardown, in its own branch ahead of the recovery:
		// the base this expiry claimed is not current, so the record it was going to
		// expire is not the one it can speak for and there is nothing left to expire. A
		// normal outcome, so it is not warned about — and not re-parked, which would
		// re-arm an expiry deadline against a record this broker may no longer write.
		if errors.Is(err, errMQTTClearSuperseded) {
			s.Debugf("MQTT session expiry for %q stopped: %v", sess.id, err)
			return
		}
		sess.mu.Lock()
		disconnectedAt := sess.disconnectedAt
		sess.mu.Unlock()
		if errors.Is(err, errMQTTClearRefusedUnresolved) && s.reparkRefusedDiscard(as, sess, disconnectedAt) {
			final = false
			s.Warnf("MQTT session expiry for %q found the record state unresolved; the discard stays parked until it is classified", sess.id)
			return
		}
		s.Warnf("MQTT session expiry cleanup for %q failed: %v", sess.id, err)
	}
}

// pendingDiscardFinisher builds the finisher for a clean-session discard whose drain
// ceiling fired (issue #40 unit 1). It is invoked by the eagerly-admitted worker once the
// captured close cycle has drained.
//
// It RETRIES the client-ID gate until it claims the obligation or sees another
// claimant consume it. A failed acquisition does not mean a CONNECT will finish this:
// the close path that parked the obligation holds the SAME gate across its own
// clearInner, so the common case is meeting the gate held by the parker. Returning
// there would strand a discard [MQTT-3.1.2-6] requires and no sweep reaches — the
// expiry sweep skips expiry-zero records. The loop holds no lock between attempts. Its quitCh
// exit is for a server stopped without the lifecycle; during shutdown quitCh closes only after
// Phase 3 has waited for this worker's WaitGroup, so there the loop ends when lockSession
// succeeds once Phase 1 has drained the clients, or when the obligation is gone.
func (s *Server) pendingDiscardFinisher(asm *mqttAccountSessionManager,
	sess *mqttSession, captured *mqttIncarnationTracker) func() {

	return func() {
		for {
			if !captured.isRetirementPending() {
				return
			}
			switch asm.lockPendingDiscard(sess, captured) {
			case mqttPendingDiscardLockClaimed:
				s.finishPendingDiscard(asm, sess, captured)
				asm.unlockSession(sess)
				return
			case mqttPendingDiscardLockGone:
				// The object is no longer the client ID's resident: as finishPendingDiscard does,
				// its retirement is resolved, and the gate it would claim is a replacement's.
				if _, ok := captured.takeRetirementPending(); ok {
					captured.resolveRetired()
				}
				return
			case mqttPendingDiscardLockSuperseded:
				// Re-minted onto another tracker, or bound: not this finisher's to touch.
				return
			}
			select {
			case <-time.After(mqttPendingDiscardRetryItvl.Get()):
			case <-s.quitCh:
				return
			}
		}
	}
}

// mqttPendingDiscardRetryItvl is how long the pending-discard finisher waits before
// re-attempting the client-ID gate. Short, because the common case is the parking
// caller's own gate hold, which ends within one bounded teardown.
var mqttPendingDiscardRetryItvl = newMQTTKnob(25 * time.Millisecond)

// finishPendingDiscard claims a parked retirement-pending discard and completes it.
//
// THE CLAIM IS IDENTITY-CHECKED, and the identity is the PAIR {session object, its
// tracker} rather than the client ID. A client-ID claim is not enough: while this
// finisher waited, an uncertainty resolver could evict this object as foreign and a
// CONNECT could install a REPLACEMENT session under the same ID — and completing the
// discard against the stale object would then remove the replacement's map entries
// and leave its live connection bound to a session nothing can resolve. So both
// manager indexes must still name THIS object and the object must still carry the
// tracker whose obligation this is; otherwise the discard is terminally superseded
// and there is nothing left to complete. The final eviction is
// removeSessionIfCurrent for the same reason.
//
// Caller holds the client-ID gate.
func (s *Server) finishPendingDiscard(asm *mqttAccountSessionManager, sess *mqttSession,
	captured *mqttIncarnationTracker) mqttPendingDiscardOutcome {

	sess.mu.Lock()
	current := sess.leases
	sess.mu.Unlock()
	if current != captured {
		return mqttPendingDiscardSuperseded
	}
	asm.mu.Lock()
	resident := asm.sessions[sess.id] == sess && asm.sessByHash[sess.idHash] == sess
	asm.mu.Unlock()
	if !resident {
		// Superseded: this object is no longer the client ID's session, so its
		// discard is not ours to make and nothing here was ours to delete.
		if _, ok := captured.takeRetirementPending(); ok {
			s.Debugf("MQTT: the parked discard of session %q is superseded: the object "+
				"is no longer resident", sess.id)
			// THE EVICTED OBJECT'S RETIREMENT IS DECIDED, and nothing else will decide it
			// (issue #107 8a). It was evicted — a foreign record found by the uncertainty resolution
			// before this CONNECT's join could run — and will never reach destroy, whose defer
			// is the only other resolution, so a handler parked on the tracker's decision would
			// wait forever. Resolving here declares no owner drained: every path into this
			// function arrives only after the tracker's drained signal (the retirement worker
			// waits on it; the CONNECT join calls this only after it joined).
			captured.resolveRetired()
		}
		return mqttPendingDiscardSuperseded
	}
	if _, ok := captured.takeRetirementPending(); !ok {
		// Another claimant took it; whatever it decided is that claimant's outcome,
		// and this one has nothing left to do.
		return mqttPendingDiscardSuperseded
	}
	p, err := sess.prepareClear()
	if err != nil {
		// The uncertainty refusal: the discard is still owed but cannot run on an
		// unclassified write. Hand the obligation to the EXISTING uncertainty
		// machinery — reparkRefusedDiscard restores residency and parks a
		// discard-only deferred action whose resolution re-drives clear(); the
		// tracker stays CLOSING, so a resume attempt keeps refusing until then.
		if !s.reparkRefusedDiscard(asm, sess, time.Now().Unix()) {
			s.Errorf("MQTT: pending discard of session %q could not be re-parked: %v", sess.id, err)
		}
		// STILL OWED, and the object is still the resident one carrying the
		// obligation and the unclassified write. A caller that went on to restore
		// over it would orphan both.
		return mqttPendingDiscardReparked
	}
	sess.mu.Lock()
	permit, perr := sess.retireIncarnationLocked()
	sess.mu.Unlock()
	if perr != nil {
		p.abort()
		s.Errorf("MQTT: pending discard of session %q: %v", sess.id, perr)
		return mqttPendingDiscardReparked
	}
	if derr := p.destroy(permit, true); derr != nil && !errors.Is(derr, errMQTTClearSuperseded) {
		s.Warnf("MQTT: pending discard of session %q: %v", sess.id, derr)
	}
	asm.removeSessionIfCurrent(sess)
	return mqttPendingDiscardCompleted
}

// mqttPendingDiscardOutcome is what a claim of a parked retirement-pending discard
// resolved to. The distinction matters to a JOINING CONNECT: a REPARKED outcome means
// the object is still resident and still carries both the obligation and the
// unclassified write that refused it, so restoring over it would orphan them — and
// for a session whose disconnect required a discard, could report Session Present and
// resume state the client asked to have destroyed.
type mqttPendingDiscardOutcome int

const (
	// mqttPendingDiscardCompleted: the discard ran; the session is gone.
	mqttPendingDiscardCompleted mqttPendingDiscardOutcome = iota
	// mqttPendingDiscardSuperseded: this object is no longer the client ID's
	// session, or another claimant owns the obligation. Nothing was ours to delete.
	mqttPendingDiscardSuperseded
	// mqttPendingDiscardReparked: still owed, and the object must be left alone.
	mqttPendingDiscardReparked
)

// mqttTestExpireDecisionHookV fires inside expireSessionFired's record transaction, immediately
// after the superseded decision is computed and while the fence is still held. See
// expireSessionFired.
var mqttTestExpireDecisionHookV atomic.Pointer[func(sess *mqttSession, loadedSeq, seq uint64, superseded bool)]

// mqttRecordExpiryVerdict is what a record read says about a session's expiry.
type mqttRecordExpiryVerdict int

const (
	// mqttRecordExpiryNothing: no record (not found), an undecodable one, a connected
	// client, or a session that does not expire by timer. Nothing to arm, nothing to do.
	mqttRecordExpiryNothing mqttRecordExpiryVerdict = iota
	// mqttRecordExpiryUnread: the load failed for another reason; the record is unknown.
	mqttRecordExpiryUnread
	// mqttRecordExpiryNotYet: the record's deadline is in the future.
	mqttRecordExpiryNotYet
	// mqttRecordExpiryDue: the record's deadline has passed.
	mqttRecordExpiryDue
)

// mqttTestSweepRecordReadHookV observes the expiry sweep between decoding a record and arming
// from it: the window in which the snapshot can go stale. Nil in production.
var mqttTestSweepRecordReadHookV atomic.Pointer[func(idHash string)]

// mqttTestExpiryRecordLoadHookV, when it returns an error for an idHash, stands in for the record
// load's own failure. Nil in production.
var mqttTestExpiryRecordLoadHookV atomic.Pointer[func(idHash string) error]

// mqttTestExpiryRecordReadHookV observes the record route between its read and its decision: the
// window in which a newer writer can act. Nil in production.
var mqttTestExpiryRecordReadHookV atomic.Pointer[func(idHash string)]

// mqttTestExpiryRetryArmedHookV observes the delay a same-token retry was actually armed with.
// Called with as.mu held. Nil in production.
var mqttTestExpiryRetryArmedHookV atomic.Pointer[func(idHash string, delay time.Duration)]

// mqttTestExpiryHandoffHookV observes the token of the timer a superseded resident fire handed
// the record decision to. Nil in production.
var mqttTestExpiryHandoffHookV atomic.Pointer[func(idHash string, token uint64)]

// loadExpiringSessionRecord loads and decodes the persisted record for idHash and reports what
// it says about the session's expiry, with the record's ABSOLUTE deadline when it is not yet
// due: a reader that is delayed after this read computes its delay at the install, so the delay
// does not add itself to the session's lifetime. It arms nothing; the caller decides under its
// token (issue #231). A resume anywhere rewrites the record with DisconnectedAt=0, so a stale
// timer reading it finds nothing due: the record is authoritative.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) loadExpiringSessionRecord(s *Server, idHash string) (ps *mqttPersistedSession, seq uint64, verdict mqttRecordExpiryVerdict, deadline time.Time, loadErr error) {
	var smsg *StoredMsg
	var err error
	if h := mqttTestExpiryRecordLoadHookV.Load(); h != nil {
		err = (*h)(idHash)
	}
	if err == nil {
		smsg, err = as.jsa.loadSessionMsg(as.domainTk, idHash)
	}
	if err != nil {
		// Not found => the session was cleared or resumed-then-cleaned; done. JetStream is the
		// data layer: its answer that there is no record is taken as the truth.
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			return nil, 0, mqttRecordExpiryUnread, time.Time{}, err
		}
		return nil, 0, mqttRecordExpiryNothing, time.Time{}, nil
	}
	ps = &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		s.Warnf("MQTT session expiry: unable to decode session record at sequence %v: %v", smsg.Sequence, err)
		return nil, 0, mqttRecordExpiryNothing, time.Time{}, nil
	}
	// A connected client (or a session that no longer expires) leaves nothing to do.
	if ps.DisconnectedAt == 0 || ps.ExpiryInterval == 0 || ps.ExpiryInterval == mqttSessionNeverExpire {
		return ps, smsg.Sequence, mqttRecordExpiryNothing, time.Time{}, nil
	}
	// Not due yet (e.g. the record was refreshed by a newer disconnect after this timer was
	// armed): the caller re-arms for the remainder instead of dropping the cleanup.
	if deadline = mqttSessionExpiryDeadline(ps.DisconnectedAt, ps.ExpiryInterval); time.Now().Before(deadline) {
		return ps, smsg.Sequence, mqttRecordExpiryNotYet, deadline, nil
	}
	return ps, smsg.Sequence, mqttRecordExpiryDue, time.Time{}, nil
}

// mqttNextExpiryLoadRetry is the backoff after one more failed record load: the fire retry
// first, then doubling, capped at the sweep interval.
func mqttNextExpiryLoadRetry(cur time.Duration) time.Duration {
	ceiling := mqttSessionExpirySweepInterval()
	next := mqttExpiryFireRetry.Get()
	if cur > 0 {
		next = 2 * cur
	}
	if ceiling > 0 && next > ceiling {
		next = ceiling
	}
	return next
}

// mqttTestExpiryFireHookV, when it returns false for an idHash, parks that session's expiry
// before it reads or tears anything down. nil in production.
var mqttTestExpiryFireHookV atomic.Pointer[func(idHash string) bool]

// expireSessionFromRecord handles an expiry timer firing for a session not in the in-memory
// maps. The persisted record is authoritative: a reconnect anywhere rewrites it with a zero
// disconnect time, so re-reading it right before acting keeps a stale timer harmless.
//
// fired is the token of the entry this fire still holds INSTALLED across the read (issue
// #231). The decision is one as.mu critical section that proves the entry is still this fire's
// and consumes it together with whatever the record calls for, so a cancel or a newer install
// during the read is never overwritten by this read. Zero is a direct caller with no entry of
// its own: it consumes nothing and a not-yet-due record replaces whatever is installed.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) expireSessionFromRecord(s *Server, idHash string, fired uint64) {
	if h := mqttTestExpiryFireHookV.Load(); h != nil && !(*h)(idHash) {
		as.settleRecordExpiry(s, idHash, fired, nil, ^uint64(0), mqttRecordExpiryNothing, time.Time{}, nil)
		return
	}
	ps, seq, verdict, deadline, loadErr := as.loadExpiringSessionRecord(s, idHash)
	if h := mqttTestExpiryRecordReadHookV.Load(); h != nil {
		(*h)(idHash)
	}
	if !as.settleRecordExpiry(s, idHash, fired, ps, seq, verdict, deadline, loadErr) {
		return
	}

	// A claimed teardown is FINISHED, never re-claimed. Unlike clear() — whose CAS
	// against a stale in-memory sequence is itself the guard — this path reads the
	// record fresh, so its claim WOULD succeed and would overwrite a peer's marker
	// with our nonce, leaving the peer unable to recognize its own release. See
	// sess_teardown.go.
	// Same rule as the CONNECT restore: nothing may build a name or a purge filter
	// from an unvalidated stored generation. See mqttSessGenFromRecord.
	recGen, gerr := mqttSessGenFromRecord(ps.Gen)
	if gerr != nil {
		s.Warnf("MQTT session expiry: refusing to act on %q: %v", ps.ID, gerr)
		return
	}
	ps.Gen = recGen
	// Same rule again, and for the sharper reason: this path CLAIMS the record and
	// deletes it. A shared QoS 2 membership with no affine generation is a record
	// the broker cannot interpret, and expiring it would destroy the state an
	// assignment owed to a started delivery is arbitrated from.
	// See mqttValidateRecordAffinePair.
	if aerr := mqttValidateRecordAffinePair(ps, idHash); aerr != nil {
		s.Warnf("MQTT session expiry: refusing to act on %q: %v", ps.ID, aerr)
		return
	}
	// And a shared group consumer in Cons, for the same reason as the affine pair above but
	// one step sharper: this path builds a transient session from ps and hands it to
	// clear(), which walks Cons. A record whose shape this broker does not write is not one
	// it may claim, rewrite or delete. See mqttSharedConsInRecord.
	if sid, found := mqttSharedConsInRecord(ps); found {
		s.Warnf("MQTT session expiry: refusing to act on %q: %v", ps.ID, mqttSharedConsRecordErr(ps.ID, sid))
		return
	}

	if ps.Teardown != nil {
		if err := as.finishAdoptedTeardown(ps, idHash, seq, s.getOpts()); err != nil {
			// TERMINAL on a superseded adoption, and explicitly so: a newer record holds
			// the subject, which means this expiry has nothing to expire. The historical
			// nil return already behaved this way; what changes is only that the outcome
			// is now named, so it must not fall into the warning arm below.
			if errors.Is(err, errMQTTTeardownAdoptionSuperseded) {
				s.Debugf("MQTT session expiry: the claimed teardown of %q was superseded; nothing was left to finish", ps.ID)
				return
			}
			s.Warnf("MQTT session expiry: finishing the claimed teardown of %q failed: %v", ps.ID, err)
		}
		return
	}

	// Build a transient session from the record — enough state for clear() to
	// delete the consumers and the record itself — and clean up.
	sess := mqttSessionCreate(&as.jsa, ps.ID, idHash, ps.Gen, seq, ps.WID, ps.PWID, s.getOpts())
	sess.asm = as
	sess.domainTk = as.domainTk
	sess.clean = ps.Clean
	sess.subs = ps.Subs
	sess.sharedSubs = ps.SharedSubs
	sess.cons = ps.Cons
	// The restored lists came OUT of the record, so they are already durable there; only
	// a later change reopens the gap.
	sess.voidedRegNonces = mqttNonceSet(ps.VoidedRegs)
	sess.acqReleases = mqttAcqReleaseSet(ps.AcqReleases)
	sess.voidedRegsRev, sess.voidedRegsSavedRev, sess.voidedRegsHandoffRev = 0, 0, 0
	sess.restoreDrainsFromRecord(ps)
	sess.pubRelConsumer = ps.PubRel
	sess.q2AffConsumer = ps.Q2Aff
	sess.q2AffGen = ps.Q2AffGen
	// clear()'s late-uncertainty refusal is UNREACHABLE here, so no recovery is written
	// for it: seqUncertain is armed only by a failed save on this very object
	// (saveWithDetail), and this object is transient — mqttSessionCreate starts no
	// goroutine, it is registered nowhere, and nothing writes through it before the
	// clear() below. If that proof were ever wrong the refusal is still fail-closed:
	// the session is not destroyed on a sequence nobody classified, only left for the
	// next sweep.
	if err := sess.clear(true); err != nil {
		// TERMINAL on a superseded teardown: a newer record holds the subject, so this
		// record-driven expiry has nothing left to expire. Its own branch — a warning
		// here would report a failure on an outcome that is ordinary cross-replica
		// arbitration.
		if errors.Is(err, errMQTTClearSuperseded) {
			s.Debugf("MQTT session expiry for %q stopped: %v", ps.ID, err)
			return
		}
		s.Warnf("MQTT session expiry cleanup for %q failed: %v", ps.ID, err)
	}
}

// sweepSessionExpiries re-arms expiry timers from the persisted session records,
// so deadlines survive a restart; overdue sessions get an immediate timer.
// expireSessionFired re-verifies each record before deleting anything, so racing a
// reconnect or another server's sweep is safe. Runs from a go routine at account
// session manager creation (the first MQTT connect for the account after a
// restart) and then periodically. Spec5 [3.1.2.11.2].
//
// This is fallback and startup recovery, not the normal cross-replica handoff:
// when a broker dies with the cluster still running, the session-record watch's
// remote-expiry reconciliation re-arms surviving replicas near the original
// deadline. The sweep still catches sessions no replica observed (e.g. a persist
// that landed before an account manager existed on any survivor).
//
// No lock held on entry.
func (as *mqttAccountSessionManager) sweepSessionExpiries(s *Server) {
	if h := mqttTestSessExpirySweepPassHookV.Load(); h != nil {
		defer (*h)(as)
	}
	var swept int
	if err := as.walkSessionRecords(func(smsg *StoredMsg) error {
		ps := &mqttPersistedSession{}
		if err := json.Unmarshal(smsg.Data, ps); err != nil {
			s.Warnf("MQTT session expiry sweep: unable to decode session record at sequence %v, skipping: %v", smsg.Sequence, err)
			return nil
		}
		// Only sessions with a finite interval can expire.
		if ps.ExpiryInterval == 0 || ps.ExpiryInterval == mqttSessionNeverExpire {
			return nil
		}
		idHash := getHash(ps.ID)
		observed := smsg.Sequence
		// A record this broker has said it cannot interpret is not one it may
		// REWRITE. The stamp below is a full record write, and arming a timer on it
		// schedules a claim and a delete of the same record — issue #62's rule is that a
		// refused record is never claimed, published, cancelled or deleted. Skip it
		// whole: nothing reclaims it until the streams are recreated.
		// See mqttValidateRecordAffinePair.
		if aerr := mqttValidateRecordAffinePair(ps, idHash); aerr != nil {
			s.Warnf("MQTT session expiry sweep: refusing to act on the record of %q: %v", ps.ID, aerr)
			return nil
		}
		// Same rule, same reason as the affine pair: the stamp below is a full record
		// write, and writing an unsupported shape NORMALIZES it — the record would come
		// back looking like something this broker authored. See mqttSharedConsInRecord.
		if sid, found := mqttSharedConsInRecord(ps); found {
			s.Warnf("MQTT session expiry sweep: refusing to act on the record of %q: %v",
				ps.ID, mqttSharedConsRecordErr(ps.ID, sid))
			return nil
		}
		if ps.DisconnectedAt == 0 {
			// The record claims a connected client. If we own the record and
			// have no session for it in memory, the owner (us) went down while
			// the client was connected and its disconnect was never recorded:
			// stamp it as of now so the finite interval eventually applies.
			// The CAS write defers to any concurrent reconnect; an in-memory
			// session (bound or freshly disconnected) manages its own state.
			// The ownership gate applies only in a cluster (where every node
			// sweeps, and server names are explicit): standalone, a generated
			// node name changes across restarts and would never match.
			if s.JetStreamIsClustered() && ps.Origin != s.NodeName() {
				return nil
			}
			as.mu.RLock()
			_, inMem := as.sessByHash[idHash]
			as.mu.RUnlock()
			if inMem {
				return nil
			}
			ps.DisconnectedAt = time.Now().Unix()
			// A raw record write, so it carries a lineage like any other. ps was
			// decoded from the loaded record, so its CURRENT WID is this write's
			// parent — set PWID from it BEFORE minting the new one, or the write
			// parents itself. See sess_fork_lineage.go.
			ps.PWID, ps.WID = ps.WID, mqttNewRecordWID()
			stamped, err := mqttStoreSessionRecordCAS(&as.jsa, as.domainTk, ps, idHash, smsg.Sequence)
			if err != nil {
				return nil
			}
			// The terms below are the stamp's, so the sequence this pass observed is the one
			// the stamp landed at, not the unstamped record's.
			observed = stamped
		}
		if h := mqttTestSweepRecordReadHookV.Load(); h != nil {
			(*h)(idHash)
		}
		// Arm an absent slot from this snapshot. An OCCUPIED slot is left alone unless this
		// record is overdue, the hash is NOT resident here, and the installed timer is still
		// pending: then it is pulled forward to an immediate fire under a fresh token (issue
		// #231). Whoever installed it may have read an older record than this one (this
		// sweep's own earlier visit, a reader that read before a peer shortened the deadline).
		// For a non-resident hash an immediate fire is safe: the record route re-reads, and
		// every exit of its decision settles or retries under its token. A resident's timer is
		// not touched: its own terms are authoritative while its record has not moved, and a
		// record that moved past it is the ownership reconciliation's to evict, which cancels
		// the timer and leaves the slot to a later pass. A timer whose callback is already
		// dispatched (Stop reports false) is a reader in flight, left to decide under its own
		// token. The residency test precedes Stop, so a resident's timer is never stopped
		// here. The pull-forward carries the displaced entry's load backoff, so repeated
		// overdue visits do not restart it.
		as.mu.Lock()
		if as.pendingExpiries != nil {
			now := time.Now()
			if old, exists := as.pendingExpiries[idHash]; !exists {
				remaining := mqttSessionExpiryDeadline(ps.DisconnectedAt, ps.ExpiryInterval).Sub(now)
				if remaining < 0 {
					remaining = 0
				}
				as.armFreshExpiryLocked(s, idHash, remaining, 0)
				swept++
			} else if _, resident := as.sessByHash[idHash]; !resident &&
				mqttSessionOverdue(ps.DisconnectedAt, ps.ExpiryInterval, now) && old.timer.Stop() {
				as.armFreshExpiryLocked(s, idHash, 0, old.loadRetry)
				swept++
			} else if observed > as.sweepSeen[idHash] {
				// Left alone: a reader already dispatched under it may have read an older
				// record, so its settlement re-reads rather than consume on that read.
				if as.sweepSeen == nil {
					as.sweepSeen = make(map[string]uint64)
				}
				as.sweepSeen[idHash] = observed
			}
		}
		as.mu.Unlock()
		return nil
	}); err != nil {
		// The stream or the server is going away, or a read failed: done until the next tick.
		s.Debugf("MQTT session expiry sweep ended: %v", err)
	}
	if swept > 0 {
		s.Debugf("MQTT session expiry sweep re-armed %v timer(s)", swept)
	}
}

// armPendingDiscardWorker arms a retirement-pending discard and starts the ONE
// tracked worker that will complete it (issue #40 unit 1).
//
// Admission is EAGER — taken here, in the goroutine that arms the obligation, before
// this returns — so the worker is inside the server's shutdown lifecycle by
// construction. A release then only closes the tracker's drained channel; it never
// schedules work, which is what removes the window where shutdown had already waited
// for its workers and a late release started a teardown behind it.
//
// Admission refusal is FAIL-CLOSED rather than hopeful: it cannot be recovered from
// the record, because a clean session's record carries expiry interval zero and the
// expiry sweep skips exactly those. The refusal arm therefore completes the discard
// SYNCHRONOUSLY on this goroutine once the tracker drains, bounded by the same
// ceiling. In production the refusal is unreachable — this path runs on the read loop
// and shutdown waits for the client WaitGroup before closing worker admission — and
// the arm exists so that ordering is not the only thing standing between a required
// discard and being dropped.
func (s *Server) armPendingDiscardWorker(t *mqttIncarnationTracker, finisher func()) {
	drained, armed := t.armRetirementPending(finisher)
	if !armed {
		return
	}
	if !s.admitWillWorker() {
		ceiling := time.NewTimer(mqttIncarnationDrainTimeout.Get())
		defer ceiling.Stop()
		select {
		case <-drained:
			finisher()
		case <-ceiling.C:
			s.Errorf("MQTT: a clean-session discard could not be completed before " +
				"shutdown: its incarnation did not drain")
		}
		return
	}
	go func() {
		defer s.willWorkerWG.Done()
		<-drained
		finisher()
	}()
}

// mqttExpiryClaim is what a fired expiry's attempt on the client-ID gate resolved to.
type mqttExpiryClaim int

const (
	// mqttExpiryClaimed: the gate is held by this fire and its entry consumed.
	mqttExpiryClaimed mqttExpiryClaim = iota
	// mqttExpiryCancelled: the entry is gone or carries another token. The deadline is
	// someone else's now, or nobody's.
	mqttExpiryCancelled
	// mqttExpiryDeferred: the entry is still this fire's but the gate is held or the object
	// is no longer the resident one; the same entry was re-armed for a retry.
	mqttExpiryDeferred
	// mqttExpiryMoot: the entry is still this fire's, the gate is free and a client is
	// bound; the entry was dropped.
	mqttExpiryMoot
)

// claimGateForExpiry decides, in ONE as.mu critical section, whether a fired expiry still
// owns its deadline and, if so, claims the client-ID gate and consumes its entry together
// (issue #222). Splitting those is the defect this closes: an entry consumed before the
// claim can no longer be cancelled, so a resume that ran in between left the fire free to
// decide against the resumed session's terms.
//
//   - CANCELLED when the entry is gone or replaced. A resuming CONNECT cancels under its own
//     gate, so its cancel either precedes this section or waits for the gate this fire is
//     about to hold; a newer close replaces the entry with its own token.
//   - DEFERRED when the gate is held (the close's own teardown holds it across its Will, a
//     CONNECT holds it while deciding) or the object is no longer resident: the same entry,
//     same token, is re-armed for a retry here, so the deadline is not dropped to the
//     periodic sweep, and a later cancel still reaches the retry.
//   - MOOT when the gate is free and a client is bound. The CONNECT that bound it ran its
//     cancel under the gate, so this entry was installed afterwards by a writer that holds
//     no gate (the sweep's arm-if-absent from an older record snapshot); the connection's
//     own close arms the next deadline. Retrying would spin once a second for the
//     connection's whole life, so the entry is dropped.
//
// A zero token is a direct caller and matches whatever entry is installed.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) claimGateForExpiry(s *Server, sess *mqttSession,
	idHash string, fired uint64) mqttExpiryClaim {

	as.mu.Lock()
	defer as.mu.Unlock()
	if as.pendingExpiries == nil {
		return mqttExpiryCancelled
	}
	t, ok := as.pendingExpiries[idHash]
	if !ok || (fired != 0 && t.token != fired) {
		return mqttExpiryCancelled
	}
	if as.sessByHash[idHash] != sess {
		as.rearmExpiryRetryLocked(s, idHash, t, mqttExpiryFireRetry.Get())
		return mqttExpiryDeferred
	}
	if _, held := as.sessLocked[sess.id]; held {
		as.rearmExpiryRetryLocked(s, idHash, t, mqttExpiryFireRetry.Get())
		return mqttExpiryDeferred
	}
	sess.mu.Lock()
	bound := sess.c != nil
	sess.mu.Unlock()
	t.timer.Stop()
	as.dropExpiryLocked(idHash)
	if bound {
		return mqttExpiryMoot
	}
	as.sessLocked[sess.id] = struct{}{}
	return mqttExpiryClaimed
}

// settleNotDueResident ends a claimed fire that found the resident not yet due: it arms the
// resident's OWN deadline and releases the client-ID gate, in one as.mu critical section
// (issue #231).
//
// The claim consumed this fire's entry, and the fire need not have been armed for the
// resident's terms at all: a sweep from an older snapshot, an immediate re-read that found
// residency back (a CONNECT restored the session and refused before bind), or a record read
// re-armed at the deadline it read while the resident was restored from a newer record. Without
// this the resident's real deadline waited for the periodic sweep. The gate is still held, so
// the terms read under it are current: no close, resume or teardown of this client can run
// until the release below, and a CONNECT waiting on that gate cancels this entry like any other.
//
//   - Only an ABSENT slot is armed. An entry that appeared since the claim (a sweep's
//     arm-if-absent, a reconciliation) was installed by a writer under its own condition and
//     is never stopped or replaced here; one that is late is the stale-timer residual in
//     docs/CONFORMANCE.md, one that is early lands back on this exit.
//   - Only a deadline that exists is armed: a disconnect stamp and a finite, non-zero
//     interval. A parked close keeps its stamp in the parked action (issue #222), a zero
//     interval ends at its close, and a session that never expires owes no timer.
//   - The delay is computed at the install, from the conservative deadline the fire re-reads.
//   - A shutdown that tore the entry map down since the claim installs nothing
//     (scheduleSessionExpiryLocked refuses it); the gate is released either way.
//
// No lock held on entry; the caller holds the client-ID gate.
func (as *mqttAccountSessionManager) settleNotDueResident(s *Server, sess *mqttSession, idHash string,
	disconnectedAt int64, interval uint32) {

	as.mu.Lock()
	if disconnectedAt > 0 && interval > 0 && interval != mqttSessionNeverExpire {
		if _, occupied := as.pendingExpiries[idHash]; !occupied {
			as.scheduleSessionExpiryLocked(s, idHash, time.Until(mqttSessionExpiryDeadline(disconnectedAt, interval)))
		}
	}
	as.releaseSessGateLocked(sess.id)
	as.mu.Unlock()
	as.handoffVoidVerdictsOnGateRelease(sess)
}

// deferExpiryFire re-arms a fired expiry for a retry, but only while its own entry is still
// installed: a cancel or a replacement since the fire means the deadline is no longer this
// fire's to keep (issue #222).
//
// No lock held on entry.
func (as *mqttAccountSessionManager) deferExpiryFire(s *Server, idHash string, fired uint64) {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.pendingExpiries == nil {
		return
	}
	t, ok := as.pendingExpiries[idHash]
	if !ok || (fired != 0 && t.token != fired) {
		return
	}
	as.rearmExpiryRetryLocked(s, idHash, t, mqttExpiryFireRetry.Get())
}

// rearmExpiryRetryLocked re-arms an installed entry for a retry under its OWN token, so a
// cancel or a replacement keeps reaching it exactly as it reached the original timer. The
// retry is the callback's last scheduling act, so at most one callback is live per token.
//
// The delay is the CALLER'S, by the retry's reason (issue #231): a failed record load backs off
// by the entry's loadRetry; a held gate, a refused lease or a residency that returned retries
// after mqttExpiryFireRetry, whatever backoff the token accumulated while its record was
// unreadable.
//
// as.mu must be held, and t must be the installed entry for idHash.
func (as *mqttAccountSessionManager) rearmExpiryRetryLocked(s *Server, idHash string, t mqttPendingExpiry, delay time.Duration) {
	t.timer.Stop()
	token := t.token
	t.timer = time.AfterFunc(delay, func() { as.expireSessionFired(s, idHash, token) })
	if h := mqttTestExpiryRetryArmedHookV.Load(); h != nil {
		(*h)(idHash, delay)
	}
	as.installExpiryLocked(idHash, t)
}

// settleRecordExpiry is the record route's decision, in ONE as.mu critical section (issue
// #231). It reports whether the caller may go on to expire the record.
//
//   - A fire whose entry is gone or carries another token installs nothing: a cancel (a
//     resume's, a reconciliation's) or a newer install (a close, a discharge, a fresher read)
//     came after this fire, and this read must not replace it. An empty slot proves nothing
//     about this read's age, which is why the test is the token and not absence.
//   - A fire that finds the session RESIDENT again (a resident expiry's refused clear restored
//     it, or a CONNECT restored it and refused before bind, while this read ran) does not
//     decide from the record: a transient object built from it knows nothing of the
//     resident's unresolved write, and the resident may have been restored from a newer
//     record. The same token is re-armed after mqttExpiryFireRetry, and its next fire takes
//     the resident route, which decides from the resident's own terms.
//   - A failed load re-arms the same token with a backoff: the entry may have displaced a
//     correct timer (a sweep pull-forward, a reconciliation handoff), and consuming it on a
//     store hiccup would drop that deadline to the sweep.
//   - A read older than a record a sweep observed while it left this entry alone (as.sweepSeen)
//     re-reads at once under the same token: the sweep did not arm that record's deadline
//     because the slot was this fire's, so consuming it on the older read would leave the
//     slot empty until the next sweep.
//   - Otherwise the entry is consumed, together with what the record calls for: a not-yet-due
//     record arms its remainder, computed now; a due one proceeds unless the client's gate is
//     held here, in which case it yields, marking a CONNECT holder (settleConnectExpiryOwedLocked);
//     a yield to any other holder is the refused-restore residual in docs/CONFORMANCE.md.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) settleRecordExpiry(s *Server, idHash string, fired uint64,
	ps *mqttPersistedSession, readSeq uint64, verdict mqttRecordExpiryVerdict, deadline time.Time, loadErr error) bool {

	warn := loadErr != nil
	proceed := func() bool {
		as.mu.Lock()
		defer as.mu.Unlock()
		if as.pendingExpiries == nil {
			return false
		}
		if fired != 0 {
			t, ok := as.pendingExpiries[idHash]
			if !ok || t.token != fired {
				return false
			}
			if _, resident := as.sessByHash[idHash]; resident {
				// The resident's own terms decide, not this read: it may have been restored
				// from a newer record, with a shorter or a longer deadline. Retry promptly
				// under the same token, so the resident route claims the gate, verifies the
				// record and either expires a due resident or arms its own deadline (see
				// settleNotDueResident).
				as.rearmExpiryRetryLocked(s, idHash, t, mqttExpiryFireRetry.Get())
				return false
			}
			if seen := as.sweepSeen[idHash]; seen > readSeq {
				// A sweep saw a newer record while this read was in flight, and left the
				// entry to it: re-read now under the same token rather than decide on the
				// older read. The observation is spent, so a record deleted since is settled
				// by the re-read, not looped on.
				delete(as.sweepSeen, idHash)
				as.rearmExpiryRetryLocked(s, idHash, t, 0)
				return false
			}
			if verdict == mqttRecordExpiryUnread {
				warn = t.loadRetry == 0
				t.loadRetry = mqttNextExpiryLoadRetry(t.loadRetry)
				as.rearmExpiryRetryLocked(s, idHash, t, t.loadRetry)
				return false
			}
			t.timer.Stop()
			as.dropExpiryLocked(idHash)
		}
		switch verdict {
		case mqttRecordExpiryNotYet:
			as.scheduleSessionExpiryLocked(s, idHash, time.Until(deadline))
		case mqttRecordExpiryDue:
			// Yield to whoever holds this client ID's gate on this server; a CONNECT holder is
			// marked so its refusal hands the record on (issue #234). A SAMPLE, not a claim
			// (issue #233): a CONNECT that takes the gate right after it is arbitrated as a peer's
			// CONNECT is. For an unmarked record the expiry makes a new teardown claim, conditioned
			// on the record sequence read here, and a superseded claim exits before deleting
			// anything; a marked record is adopted (finishAdoptedTeardown), whose finishers converge
			// on the record. Holding the gate would order nothing either does not.
			_, connecting := as.sessLocked[ps.ID]
			if connecting {
				as.markConnectExpiryOwedLocked(ps.ID)
			}
			return !connecting
		}
		return false
	}()
	if warn {
		s.Warnf("MQTT session expiry: unable to load session record: %v", loadErr)
	}
	return proceed
}

// markConnectExpiryOwedLocked marks the CONNECT holding cid's gate as owed an expiry decision;
// without such a hold there is no key and the mark is dropped (issue #234). as.mu must be held.
func (as *mqttAccountSessionManager) markConnectExpiryOwedLocked(cid string) {
	if _, held := as.connectExpiryOwed[cid]; held {
		as.connectExpiryOwed[cid] = true
	}
}

// settleConnectExpiryOwedLocked ends a CONNECT's hold on cid's gate, in the critical section
// that releases it (issue #234). While the CONNECT held the gate, the paths that arm a record's
// deadline deferred to it (a worker's residency return, a delivery's eviction branch, a due
// record's yield); a CONNECT that was owed that decision and leaves no session resident owes
// the record one fresh read. The read REPLACES any installed entry under a new token, keeping
// its backoff, so a reader of the older record cannot consume the slot. A resident session's
// record stays with its own lifecycle, eviction and sweep; an unowed hold (no session, no
// yield) starts nothing, so a refusal on an unreadable store leaves no reads behind.
//
// as.mu must be held.
func (as *mqttAccountSessionManager) settleConnectExpiryOwedLocked(s *Server, cid string) {
	owed := as.connectExpiryOwed[cid]
	delete(as.connectExpiryOwed, cid)
	if !owed || as.pendingExpiries == nil {
		return
	}
	idHash := getHash(cid)
	if _, resident := as.sessByHash[idHash]; resident {
		return
	}
	var loadRetry time.Duration
	if old, ok := as.pendingExpiries[idHash]; ok {
		old.timer.Stop()
		loadRetry = old.loadRetry
	}
	as.armFreshExpiryLocked(s, idHash, 0, loadRetry)
}

type mqttPendingDiscardLock int

const (
	mqttPendingDiscardLockBusy mqttPendingDiscardLock = iota
	mqttPendingDiscardLockClaimed
	mqttPendingDiscardLockSuperseded
	mqttPendingDiscardLockGone
)

// lockPendingDiscard claims the client-ID gate for a pending discard only while sess is still
// the client ID's resident, unbound, and still on the tracker that owes it, all checked in the
// critical section that claims the gate: a finisher that outlived its object never holds the
// gate a replacement session needs. A held gate is busy (checked first: the parking close holds it
// across the window in which the object is deresidented); then a non-resident object is gone, a
// re-minted or bound one superseded.
func (as *mqttAccountSessionManager) lockPendingDiscard(sess *mqttSession,
	captured *mqttIncarnationTracker) mqttPendingDiscardLock {

	as.mu.Lock()
	defer as.mu.Unlock()
	// A HELD GATE FIRST: the clean close that parked this discard holds the gate while it has
	// deresidented the object and until it restores residency, and a CONNECT installing a
	// replacement holds it too; either way the answer is to wait, and to read residency only
	// once the gate is free.
	if _, held := as.sessLocked[sess.id]; held {
		return mqttPendingDiscardLockBusy
	}
	if as.sessions[sess.id] != sess || as.sessByHash[sess.idHash] != sess {
		return mqttPendingDiscardLockGone
	}
	sess.mu.Lock()
	current, bound := sess.leases == captured, sess.c != nil
	sess.mu.Unlock()
	if !current || bound {
		return mqttPendingDiscardLockSuperseded
	}
	as.sessLocked[sess.id] = struct{}{}
	return mqttPendingDiscardLockClaimed
}
