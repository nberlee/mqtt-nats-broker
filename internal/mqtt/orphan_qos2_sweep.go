// Reaping orphaned QoS 2 state, and finishing the teardowns that strand it.
//
// Three durable structures outlive the session that created them when a broker
// dies in the wrong window, and nothing else ever revisits them:
//
//   - an inbound QoS 2 hold record on $MQTT_qos2in whose session record is gone,
//     together with the sibling release claim that arbitrates it;
//   - an outbound in-flight register whose session incarnation is gone; and
//   - an orphaned $MQTT_PUBREL_* consumer on $MQTT_out.
//
// None of them loses a message BY ACCUMULATING. A stale `discarded` marker among them
// no longer fences a LATER exchange's
// hold either: the marker records the fence its writer was entitled to destroy, so a
// PUBREL whose hold sits above it reaps the marker and proceeds (issue #66). This file's own
// retirement of a marker (hold first, then the marker) is likewise bounded to the exact
// record it observed. What follows converges the accumulation; the one direction it still
// does not cover is a live remote generation whose record this pass never sees (issue #40).
// All three accumulate. This file converges them, and it converges the fourth
// thing that would otherwise pin the other three in place: a teardown marker whose
// broker died after claiming the record. sess_teardown.go promises such a marker is
// finished by the next CONNECT that can interpret the record or by the orphan sweep —
// and for a reserved-namespace record, which every CONNECT refuses, this pass is the
// ONLY finisher (a record with no valid generation is finished by neither: the
// adoption below validates before it deletes) — and a marked record
// deliberately reads as a REFERENCE to everything it names, so without the adoption
// pass below a never-returning client's QoS 2 state could never become eligible.
//
// # What "AUTHORITATIVE" means in this file, and what it does not
//
// Read this before any other use of the word below. Every "authoritative" claim here —
// the reference set, the record walk, the quarantine's grace, each revalidation — means
// authoritative over TWO things: the persisted session records, and this broker's own
// resident sessions. That is the whole of the evidence available to a sweeper.
//
// It does NOT observe a session that is live on ANOTHER broker whose persisted record is
// absent. A resume preserves the incarnation generation, so such a session keeps using
// the very (hash, generation) names this file condemns, and a teardown elsewhere can be
// what removed its record. Absence from the reference set is therefore not proof that a
// generation is dead; it is proof that this broker cannot see an owner.
//
// That gap is **issue #40**'s false-absence inference, closed by putting a retirement licence in
// place of every inference from absence; its scope was widened for it by
// issue #36's audit (https://github.com/nberlee/mqtt-nats-broker/issues/131). It is not restated at each site below:
// the word "authoritative" throughout this file carries exactly the bound stated here, and
// the consequences per resource class belong to the findings that own those classes —
// issue #38 and issue #40 — not to this comment.
//
// # What makes a deletion legal here
//
// Ownership is the (client-ID hash, generation) pair carried in the subject or the
// durable name, never the hash alone — the hash is reused by every later session of
// the same client ID. A resource is an orphan only when its generation is
// AUTHORITATIVELY absent (in the bounded sense above) from a COMPLETE session-record
// walk: a failed lookup, a partial scan, an undecodable record or an unvalidatable
// generation all abort the destructive pass rather than being read as absence
// (invariant 1). Candidates are
// listed BEFORE that walk, so a resource created between the two is never
// classified from a snapshot that predates it, and local in-memory sessions count
// as references so the create-before-save window is covered on this broker.
//
// The PUBREL consumer class is the exception, and it is licensed by a positive fact
// instead: its name's RETIRED ownership record, written only in the batch that
// authorizes its deletion and never reversed. That record is also how the class is
// discovered, so it takes no reference walk, no grace and no $MQTT_out listing. See
// deleteOrphanPubRelConsumers.
//
// # Nothing here subtracts two timestamps
//
// There is no clock to compare against. A JetStream store time is assigned by
// whichever server led that stream's Raft group at that instant; four streams are
// four groups, and a single stream spans several clocks across a leadership change.
// Subtracting one from another says nothing about elapsed time. Comparing either
// against this process's time.Now() is worse, and for the reason the release claim's
// self-reported At was rejected: the broker is an external client on its own host.
//
// So the grace is not an age. It is a STABLE-OBSERVATION requirement, measured on
// the one clock this process can trust — its own monotonic one. A candidate becomes
// eligible only when it has been seen, unchanged and authoritatively orphaned,
// across a span of local monotonic time at least as long as the grace, and never on
// the pass that first saw it. Stored timestamps are diagnostic; only IDENTITY is
// arithmetic here (a stream sequence, a teardown nonce), and any change to it restarts
// the wait. See mqttSweepQuarantine.
//
// The costs are honest: a broker restarting more often than the grace never reaps,
// and convergence takes several passes. Both err towards leaving state alone.
//
// # Two grace policies, because they protect different things
//
// mqttOrphanSweepGrace (five minutes) covers construction windows: a resource
// created just before the record save that references it. mqttQoS2ReleaseOrphanGrace
// (one hour) covers release claims, which arbitrate against a process that may be
// paused after loading a payload and before delivering it. Coupling the second to
// the first would retire an arbitration record on a construction-window timescale.
// Both are MINIMUM observation spans, not deadlines: cleanup may land on any later
// pass, and any change to a record restarts its wait.
//
// # Ordering: the hold dies before its fence
//
// The single most load-bearing rule here is that an aged release claim is deleted
// only AFTER its hold record is confirmed gone (invariant 10). A `discarded` marker
// is reaped by no discard — it is the only durable proof that a late releaser must lose —
// and destroying the hold first is the sole thing that licenses THIS path retiring it. (A
// releaser reaps one only where its hold proves the marker never fenced its exchange: issue #66.
// That is a different licence from this one and does not weaken the ordering below.) A releaser that preloaded the payload and resumes afterwards creates
// a fresh `releasing` claim against an empty subject, then performs its mandatory
// authoritative re-read (verifyQoS2HoldForRelease) and gets mqttQoS2VerifyGone, so
// it answers the client and delivers nothing. Reverse the two steps and that same
// re-read returns mqttQoS2VerifyHeld and the message is fanned out a second time
// from a session that no longer exists.
//
// # What this file deliberately does not do
//
// It adds no MaxAge to any stream: JetStream age eviction cannot perform the
// ordering or the cross-stream proofs above, so protocol state stays explicitly
// reconciled.

package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// mqttOrphanSweepRuns counts completed orphan-sweep entries. Test-only: it is the
// only way to observe that the STARTUP call site fired, since a fresh account
// manager begins sweeping before a test can reach into it.
var mqttOrphanSweepRuns atomic.Int64

// errMQTTSessRecordUninterpretable marks a reference-walk failure caused by a
// RECORD rather than by the transport. The distinction is operator-facing: a record
// this broker cannot interpret is permanent and its recovery is recreating the
// broker-owned streams, whereas a scan that failed on a timeout, a leader change or
// a shutdown resolves itself on a later pass. Prescribing the destructive recovery
// for the second class would be actively harmful.
var errMQTTSessRecordUninterpretable = errors.New("session record cannot be interpreted")

var (
	// mqttQoS2ReleaseOrphanGrace is how old an inbound QoS 2 RELEASE CLAIM must be
	// before the sweep may retire it. Deliberately far longer than
	// mqttOrphanSweepGrace and than the 300 ms discard wait, and long enough to span
	// several default sweep intervals: a claim arbitrates against a releaser that may
	// be paused between loading a payload and delivering it, which is not the same
	// timescale as a consumer that was created moments before its record save. A var
	// so tests can shorten it.
	mqttQoS2ReleaseOrphanGrace = time.Hour

	// Discovery budgets for the inbound walk, per tick. The message-get API returns
	// the complete record, so scanning a hold transfers its PUBLISH payload even
	// though ownership is entirely in the subject; without a byte bound a single pass
	// over a large leaked history could move gigabytes. Both are checked AFTER the
	// record is accounted, so the byte cap may be exceeded by at most one
	// max_payload-sized hold. Vars so tests can shrink them.
	mqttQoS2SweepRecordBudget = 512
	mqttQoS2SweepByteBudget   = int64(64 << 20)

	// mqttInflightSweepMutationBudget bounds the in-flight registers and unsent markers one
	// tick deletes. It bounds MUTATIONS only: the session-reference scan that authorizes a
	// deletion is never capped (invariant 13).
	mqttInflightSweepMutationBudget = 256

	// mqttPubRelSweepAllowance bounds how many RETIRED PUBREL names ONE pass hands to the
	// PUBREL arm. Each costs a session-record read and a consumer lookup (and a delete when
	// the consumer is there) whatever the outcome — a long-retired name's lookup is
	// NotFound, and those names are permanent — so the allowance is the arm's per-pass
	// bound on round trips. The in-flight walk STOPS at it rather than discarding the
	// overflow, so its sequence cursor resumes at the first name not yet handed on and the
	// bound is a rotation, not a truncation: every RETIRED name is revisited once per
	// rotation of that walk.
	mqttPubRelSweepAllowance = 128
)

// sweepOrphanedQoS2State reconciles abandoned teardowns and the durable QoS 2 state
// whose owning session generation is authoritatively absent.
//
// Best effort at the top level: a failure logs and retries on the next tick. Within
// a pass an indeterminate prerequisite stops the destructive phase it protects, and
// never merely the one record that could not be resolved.
//
// Runs from the account session manager's sweep goroutine, beside
// sweepSessionExpiries and sweepOrphanedConsumers.
func (as *mqttAccountSessionManager) sweepOrphanedQoS2State(s *Server) {
	// Counts every COMPLETED pass, including the one the account manager runs at
	// startup. Deferred rather than incremented on entry: an observer waiting on this
	// needs to know the pass has finished touching state, not that it began. Atomic
	// and package-level because it is observed across account managers, whose sweep
	// goroutines run concurrently with any test watching them.
	defer mqttOrphanSweepRuns.Add(1)

	// (1) Finish abandoned teardowns FIRST, on their own session snapshot, which is
	// then discarded. A marked record preserves references precisely so recovery does
	// not race ahead of teardown, so classifying orphans against a pre-adoption view
	// would protect resources the adoption has just deleted.
	as.adoptAbandonedTeardowns(s)

	// (2) Candidates BEFORE references (invariant 3). A candidate the later walk does
	// not reference was already unreferenced when it was listed; the reverse order
	// would classify a resource created after the walk.
	inbound, ierr := as.collectInboundQoS2Candidates(s)
	inflight, markers, pubRels, flerr := as.collectInflightCandidates(s)

	// (3) One authoritative, COMPLETE reference set. Anything indeterminate here
	// aborts every destructive phase below, because all of them act on absence.
	refs, refused, rerr := as.buildSessionRefs()
	if rerr != nil {
		// A record-shaped failure is PERMANENT — nothing rewrites such a record and
		// expiry refuses it too, so every later pass aborts here — and it has an
		// operator action, so it warns and names it. A transport failure resolves on
		// the next pass and must NOT carry that guidance: telling an operator to
		// recreate the streams because a scan timed out would be worse than silence.
		if errors.Is(rerr, errMQTTSessRecordUninterpretable) {
			s.Warnf("MQTT orphaned QoS 2 sweep ABORTED and nothing was reclaimed: %v; "+
				"this will not clear on its own — stop this account's brokers and recreate the "+
				"broker-owned JetStream state (the $MQTT_* streams)", rerr)
		} else {
			s.Debugf("MQTT orphaned QoS 2 sweep ended: %v", rerr)
		}
		return
	}

	if ierr != nil {
		s.Debugf("MQTT orphaned QoS 2 sweep: inbound scan ended: %v", ierr)
	} else {
		as.reconcileInboundQoS2(s, inbound, refs)
	}

	// Outbound in-flight registers and their unsent markers, under one mutation budget.
	inflightBudget := mqttInflightSweepMutationBudget
	if flerr != nil {
		s.Debugf("MQTT orphaned QoS 2 sweep: in-flight register scan ended: %v", flerr)
	} else {
		as.reconcileOrphanInflight(s, as.orphanGrace(), as.quarantine(), inflight, refs, &inflightBudget)
		as.reconcileOrphanMarkers(s, markers, &inflightBudget)
	}

	// A refused record is PERMANENT (every path that would remove it refuses it too), so the
	// warning names the operator action. The references it names stay protected.
	if refused != nil {
		s.Warnf("MQTT orphaned QoS 2 sweep: a session record is not one this broker serves, and only "+
			"what it references is honored: %v; this will not clear on its own — stop this account's "+
			"brokers and recreate the broker-owned JetStream state (the $MQTT_* streams). Every "+
			"other session's state is unaffected and keeps being reclaimed", refused)
	}

	// PUBREL durables under a RETIRED name, discovered by the in-flight walk above from
	// the name's ownership record — never from a $MQTT_out listing, whose cost grew with
	// every consumer on the stream. A delayed CREATE can resurrect a consumer under a spent
	// name, and nothing else revisits one; it holds its interest-retained PUBRELs forever.
	//
	// It does not read the reference set: the RETIRED record is its licence. It runs after the
	// reference walk only because a failed walk ends the pass, which is the conservative direction.
	if flerr == nil {
		as.deleteOrphanPubRelConsumers(s, pubRels)
	}
}

// ---------------------------------------------------------------------------
// Age
// ---------------------------------------------------------------------------

// The three knobs, resolved per pass so a test can scope them to one account
// manager rather than racing the sweep goroutine through a package-level variable.
func (as *mqttAccountSessionManager) orphanGrace() time.Duration {
	as.mu.RLock()
	defer as.mu.RUnlock()
	if as.testOrphanGrace != nil {
		return *as.testOrphanGrace
	}
	return mqttOrphanSweepGrace.Get()
}

func (as *mqttAccountSessionManager) qos2ReleaseGrace() time.Duration {
	as.mu.RLock()
	defer as.mu.RUnlock()
	if as.testQoS2ReleaseGrace != nil {
		return *as.testQoS2ReleaseGrace
	}
	return mqttQoS2ReleaseOrphanGrace
}

func (as *mqttAccountSessionManager) qos2SweepByteLimit() int64 {
	as.mu.RLock()
	defer as.mu.RUnlock()
	if as.testQoS2SweepByteLimit != nil {
		return *as.testQoS2SweepByteLimit
	}
	return mqttQoS2SweepByteBudget
}

func (as *mqttAccountSessionManager) pubRelAllowance() int {
	as.mu.RLock()
	defer as.mu.RUnlock()
	if as.testPubRelAllowance != nil {
		return *as.testPubRelAllowance
	}
	return mqttPubRelSweepAllowance
}

func (as *mqttAccountSessionManager) qos2SweepRecordLimit() int {
	as.mu.RLock()
	defer as.mu.RUnlock()
	if as.testQoS2SweepRecordLimit != nil {
		return *as.testQoS2SweepRecordLimit
	}
	return mqttQoS2SweepRecordBudget
}

// mqttSweepQuarantine answers "has this exact resource been continuously orphaned
// long enough to act on?" without ever subtracting two wall-clock timestamps.
//
// THERE IS NO SINGLE CLOCK TO SUBTRACT AGAINST. A JetStream store time is assigned
// by whichever server led that stream's Raft group at that moment, and a consumer's
// Created by whichever led the consumer's. Four streams are four Raft groups, and
// even one stream spans several clocks across a leadership change — so a fast
// leader's timestamp minus a slow leader's says nothing about elapsed time, and the
// difference can exceed the grace while no time has passed at all. Comparing either
// against this process's time.Now() is worse still, for the reason the release
// claim's self-reported `At` was rejected: the broker is an external client on its
// own host.
//
// What this process CAN measure honestly is a duration on its own monotonic clock.
// So the grace stops being an age and becomes a STABLE-OBSERVATION requirement: the
// resource must be seen, unchanged and authoritatively orphaned, across a span of
// local monotonic time at least as long as the grace. A JetStream timestamp is never
// arithmetic here; only the record's IDENTITY is (a stream sequence or a teardown
// nonce), and any change to it restarts the wait.
//
// This is strictly stronger than an age test. It says the resource has actually been
// observed to be an orphan for that long, rather than that it was created that long
// ago by somebody else's clock. The costs are honest and bounded: a broker that
// restarts more often than the grace never reaps (its observations start over, which
// is the safe direction), and convergence takes at least two passes instead of one.
type mqttSweepQuarantine struct {
	mu      sync.Mutex
	entries map[string]*mqttQuarantineEntry
	max     int
	stale   time.Duration
}

type mqttQuarantineEntry struct {
	fingerprint string    // identity of the exact record; a change restarts the wait
	since       time.Time // first observation, monotonic
	lastSeen    time.Time // for bounding the map, monotonic
}

const (
	mqttSweepQuarantineMax = 8192
	// How long an unrevisited entry may hold its slot. Generous on purpose: a bounded
	// walk cycles the whole stream well inside this, so anything older is a resource
	// that disappeared without the sweep observing it.
	mqttSweepQuarantineStale = 24 * time.Hour
)

func newMQTTSweepQuarantine() *mqttSweepQuarantine {
	return &mqttSweepQuarantine{
		entries: make(map[string]*mqttQuarantineEntry),
		max:     mqttSweepQuarantineMax,
		stale:   mqttSweepQuarantineStale,
	}
}

// observedOrphanFor records that key is orphaned right now, carrying this exact
// fingerprint, and reports whether that has been continuously true for grace.
//
// A first sighting, or a sighting with a different fingerprint, records the identity
// and authorizes NOTHING — even at a zero grace. One observation can never be
// enough: eligibility requires a later, independent authoritative check, so a
// candidate glimpsed once mid-construction cannot be acted on by the pass that
// glimpsed it.
// When the table is full it REFUSES new keys rather than evicting to make room.
// Evicting is what a cache does, and it is exactly wrong here: a deterministic scan
// revisits keys in the same order, so each newly admitted key would evict the one
// due to be revisited next, every call would look like a first sighting, and NOTHING
// in a backlog larger than the cap could ever accumulate two observations. Refusing
// instead keeps a stable resident cohort that ages, qualifies, is acted on, and is
// forgotten — which frees its slot for the next cohort. Progress is slower on a huge
// backlog, but it is progress rather than a livelock.
func (q *mqttSweepQuarantine) observedOrphanFor(key, fingerprint string, grace time.Duration) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	if e := q.entries[key]; e != nil {
		if e.fingerprint == fingerprint {
			e.lastSeen = now
			return now.Sub(e.since) >= grace
		}
		// The identity changed: replace in place, no capacity question to answer.
		q.entries[key] = &mqttQuarantineEntry{fingerprint: fingerprint, since: now, lastSeen: now}
		return false
	}
	if len(q.entries) >= q.max {
		q.pruneStaleLocked(now)
		if len(q.entries) >= q.max {
			return false // no slot; this key waits for the resident cohort to clear
		}
	}
	q.entries[key] = &mqttQuarantineEntry{fingerprint: fingerprint, since: now, lastSeen: now}
	return false
}

// pruneStaleLocked drops entries nothing has revisited in a very long time. Without
// it a cohort of resources that vanished without the sweep noticing would hold its
// slots forever and the table could never admit anyone else. The threshold is far
// beyond any legitimate revisit interval — a bounded walk cycles the whole stream
// long before this — so a pruned entry is one whose resource is gone or unreachable.
func (q *mqttSweepQuarantine) pruneStaleLocked(now time.Time) {
	for k, e := range q.entries {
		if now.Sub(e.lastSeen) > q.stale {
			delete(q.entries, k)
		}
	}
}

// forget restarts key's wait. Called the moment a resource is observed to be
// REFERENCED again: a session that came back must not inherit the quarantine time
// accumulated while it looked absent.
func (q *mqttSweepQuarantine) forget(key string) {
	q.mu.Lock()
	delete(q.entries, key)
	q.mu.Unlock()
}

// quarantine returns this account manager's observation table, creating it on first
// use.
func (as *mqttAccountSessionManager) quarantine() *mqttSweepQuarantine {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.sweepQuarantine == nil {
		as.sweepQuarantine = newMQTTSweepQuarantine()
	}
	return as.sweepQuarantine
}

// Quarantine keys. Each names one resource; the fingerprint that accompanies it
// names the exact record or consumer currently occupying it.
func mqttQuarantineHoldKey(subject string) string     { return "hold|" + subject }
func mqttQuarantineClaimKey(subject string) string    { return "claim|" + subject }
func mqttQuarantineTeardownKey(idHash string) string  { return "teardown|" + idHash }
func mqttQuarantineInflightKey(subject string) string { return "inflight|" + subject }

func mqttQuarantineSeqFP(seq uint64) string { return strconv.FormatUint(seq, 10) }

// ---------------------------------------------------------------------------
// Teardown marker adoption
// ---------------------------------------------------------------------------

// adoptAbandonedTeardowns finishes teardowns whose broker committed the marker and
// then died. Without it a marked record is a permanent reference to every resource
// it names, so that session's QoS 2 state could never become orphan-eligible.
//
// Eligibility is a stable observation, not an age: no stored timestamp participates,
// neither the record's JetStream store time nor Teardown.StartedAt. The fingerprint
// is the record's sequence plus the teardown nonce, so a resave or a peer's teardown
// restarts the wait — which is what "unchanged" has to mean for a marker.
//
// A young marker, a malformed record, a failed re-read or a failed adoption all
// leave the record exactly as it was, and it continues to protect everything it
// names. Concurrent adoption — by the original broker waking up, by another
// sweeper, or by a CONNECT — converges on the RECORD under the existing teardown release
// (the inbound hold walk included: a second run that meets the first adopter's
// `discarded` marker purges to the fence THAT marker recorded, so a later exchange is
// spared rather than destroyed — issue #66 arm A2, which also states what a subject the first
// run never reached does instead. The in-flight purge in the same teardown stays
// bounded since issue #38 by the enumeration watermark of the pass that removes it)
// reconciliation: both delete the same retired, generation-scoped names, one wins
// the record delete, and the loser's classifying re-read reports released or
// superseded.
func (as *mqttAccountSessionManager) adoptAbandonedTeardowns(s *Server) {
	grace, q := as.orphanGrace(), as.quarantine()
	opts := s.getOpts()
	if err := as.walkSessionRecords(func(smsg *StoredMsg) error {
		idHash, perr := mqttSessIDHashFromSubject(smsg.Subject, as.domainTk)
		if perr != nil {
			// Not ours to interpret, and not ours to adopt.
			return nil
		}
		ps := &mqttPersistedSession{}
		if uerr := json.Unmarshal(smsg.Data, ps); uerr != nil {
			return nil
		}
		if ps.Teardown == nil || ps.Teardown.Nonce == _EMPTY_ {
			return nil
		}
		// Every deletion target is validated for the SAME reason the generation is, and it is
		// easy to miss because the generation check looks like it covers the record.
		// mqttTeardownTargetFromRecord copies ps.PubRel.Durable VERBATIM and the adoption
		// deletes that consumer — so a record naming a durable that is not this
		// session's would delete another session's $MQTT_out consumer, taking its
		// interest-retained copies with it. A record is not a trusted input here any
		// more than it is in buildSessionRefs, which applies exactly these checks.
		if verr := mqttValidateTeardownTargets(ps, idHash); verr != nil {
			s.Warnf("MQTT teardown adoption: refusing to adopt the teardown on %q: %v", smsg.Subject, verr)
			return nil
		}
		// The marker must have been seen, unchanged, for the whole grace. A resave
		// moves the record's sequence and a peer's teardown changes the nonce; either
		// restarts the wait, which is exactly what "unchanged" has to mean here.
		fp := mqttQuarantineSeqFP(smsg.Sequence) + "|" + ps.Teardown.Nonce
		if !q.observedOrphanFor(mqttQuarantineTeardownKey(idHash), fp, grace) {
			return nil
		}

		// Re-read: the snapshot is older than the record, and an adoption must act on
		// the marker it verified. A resave (or a peer's completed teardown) moves or
		// removes it, and finishAdoptedTeardown releases at an exact sequence.
		cur, curSeq, rerr := as.loadFenceSession(idHash)
		if rerr != nil || cur == nil || cur.Teardown == nil ||
			cur.Teardown.Nonce != ps.Teardown.Nonce || curSeq != smsg.Sequence {
			return nil
		}
		if err := as.finishAdoptedTeardown(cur, idHash, curSeq, opts); err != nil {
			if !errors.Is(err, errMQTTTeardownAdoptionSuperseded) {
				// Everything this record names stays referenced until a later pass.
				s.Warnf("MQTT teardown adoption: unable to finish the abandoned teardown of session %q: %v", idHash, err)
				return nil
			}
			// TERMINAL, and a success for this sweep: a newer record holds the subject,
			// so the teardown this pass quarantined was not abandoned after all —
			// somebody finished it. Given its own branch because the quarantine entry
			// must still be FORGOTTEN: left standing it would keep re-observing a marker
			// that no longer exists, and every later pass would re-derive the same
			// verdict. The warning arm would skip exactly that.
			s.Debugf("MQTT teardown adoption: the teardown of session %q was superseded; nothing was left to finish", idHash)
			q.forget(mqttQuarantineTeardownKey(idHash))
			return nil
		}
		s.Debugf("MQTT teardown adoption: finished the abandoned teardown of session %q", idHash)
		q.forget(mqttQuarantineTeardownKey(idHash))
		return nil
	}); err != nil {
		s.Debugf("MQTT teardown adoption sweep ended: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Retirement condemnation
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// The authoritative session-reference snapshot
// ---------------------------------------------------------------------------

// mqttSessRefs is every session identity a live record or a local in-memory session
// claims. Absence from it is the ONLY thing that makes a resource an orphan, so it
// is built completely or not at all.
type mqttSessRefs struct {
	inbound map[string]struct{} // (idHash, incarnation generation)
}

func mqttSessRefKey(idHash, gen string) string { return idHash + "\x00" + gen }

func (r *mqttSessRefs) hasInbound(idHash, gen string) bool {
	_, ok := r.inbound[mqttSessRefKey(idHash, gen)]
	return ok
}

// buildSessionRefs walks every session record in the account and returns the
// identities they reference, plus the equivalent references from local in-memory
// sessions.
//
// Local sessions are included because their in-memory state may be NEWER than their
// persisted record: a save can be in flight, and a resource created just before it
// would otherwise look unreferenced. That covers the create-before-save window on
// this broker; the age grace covers it on every other one.
//
// Failures come in TWO classes, and the difference is which references the record
// can still be trusted for.
//
// FATAL, returned as an error: an unattributable subject, an undecodable record, a
// client ID that does not hash back to its subject token, or a generation that
// cannot be validated. Each of those makes EVERY class underivable — the inbound
// and PUBREL references are built from `Gen` and the id hash — so any of them could
// hide a live reference in any class, and a hidden reference is a deleted live
// resource.
//
// REFUSED, returned as the non-fatal second value (the first such record, nil when every
// record is one this broker serves): a record carrying state of the removed shared QoS 2
// experiment (errMQTTSessRecordRetiredSharedQoS2), or shared memberships whose acquisition
// references do not validate. Its `Gen` and id hash are sound, so the references it
// contributes are complete, and they are honored: that only protects resources from
// deletion and authorizes nothing. Failing the walk instead would disable every class
// account-wide, forever, on one record that nothing ever removes, because expiry refuses
// it too.
//
// A record carrying a teardown marker still counts: its preserved content exists so
// recovery and orphan reconciliation do not race ahead of the teardown.
func (as *mqttAccountSessionManager) buildSessionRefs() (refs *mqttSessRefs, refused, err error) {
	refs = &mqttSessRefs{
		inbound: make(map[string]struct{}),
	}

	as.mu.RLock()
	sesss := make([]*mqttSession, 0, len(as.sessions))
	for _, sess := range as.sessions {
		sesss = append(sesss, sess)
	}
	as.mu.RUnlock()
	for _, sess := range sesss {
		sess.mu.Lock()
		idHash, gen := sess.idHash, sess.gen
		sess.mu.Unlock()
		if idHash == _EMPTY_ {
			continue
		}
		if gen != _EMPTY_ {
			refs.inbound[mqttSessRefKey(idHash, gen)] = struct{}{}
		}
	}

	werr := as.walkSessionRecords(func(smsg *StoredMsg) error {
		idHash, perr := mqttSessIDHashFromSubject(smsg.Subject, as.domainTk)
		if perr != nil {
			return fmt.Errorf("%w: session record on %q cannot be attributed: %w",
				errMQTTSessRecordUninterpretable, smsg.Subject, perr)
		}
		ps := &mqttPersistedSession{}
		uerr := json.Unmarshal(smsg.Data, ps)
		var notServed error
		if errors.Is(uerr, errMQTTSessRecordRetiredSharedQoS2) {
			notServed = uerr
			ps, uerr = mqttRetiredSessionReferences(smsg.Data)
		}
		if uerr != nil {
			return fmt.Errorf("%w: session record on %q at sequence %d is undecodable: %w",
				errMQTTSessRecordUninterpretable, smsg.Subject, smsg.Sequence, uerr)
		}
		if getHash(ps.ID) != idHash {
			return fmt.Errorf("%w: session record on %q names a client ID that does not hash back to it",
				errMQTTSessRecordUninterpretable, smsg.Subject)
		}
		if _, gerr := mqttSessGenFromRecord(ps.Gen); gerr != nil {
			return fmt.Errorf("%w: session record on %q: %w",
				errMQTTSessRecordUninterpretable, smsg.Subject, gerr)
		}
		refs.inbound[mqttSessRefKey(idHash, ps.Gen)] = struct{}{}
		if notServed == nil {
			notServed = mqttValidateRecordSharedMemberships(ps)
		}
		if notServed != nil && refused == nil {
			refused = fmt.Errorf("session record on %q: %w", smsg.Subject, notServed)
		}
		return nil
	})
	if werr != nil {
		// A record the visitor refused is returned as it was refused; anything else is the
		// walk failing before it reached the end.
		if errors.Is(werr, errMQTTSessRecordUninterpretable) {
			return nil, nil, werr
		}
		return nil, nil, fmt.Errorf("session record walk failed before reaching the end: %w", werr)
	}
	return refs, refused, nil
}

// mqttValidateRecordSharedMemberships checks the acquisition references of a record's shared
// memberships. The CONNECT restore and the expiry paths apply the same rule, so no path serves
// or removes a record another one refuses.
func mqttValidateRecordSharedMemberships(ps *mqttPersistedSession) error {
	for key, m := range ps.SharedSubs {
		if err := mqttValidateSharedMembership(key, m); err != nil {
			return fmt.Errorf("record carries an unsupported shared membership: %w", err)
		}
	}
	return nil
}

// mqttValidateSessionRecord is the single definition of "a session record this
// sweep can interpret". Every path that reads a record shares it.
//
// Sharing is the point. The reference walk fails closed on a record it cannot
// interpret, but the post-snapshot RE-READS are what actually authorize a mutation —
// and each had grown its own hand-rolled subset of the checks, so the authoritative
// step was weaker than the snapshot it was re-verifying. A record whose ID does not
// hash back to its subject would then take the "valid record for a different generation"
// path and be read as PROOF OF ABSENCE. Uninterpretable must mean indeterminate everywhere.
func mqttValidateSessionRecord(ps *mqttPersistedSession, idHash string) error {
	if getHash(ps.ID) != idHash {
		return fmt.Errorf("record names a client ID that does not hash back to %q", idHash)
	}
	if _, gerr := mqttSessGenFromRecord(ps.Gen); gerr != nil {
		return gerr
	}
	return mqttValidateRecordSharedMemberships(ps)
}

// mqttValidateTeardownTargets checks that every durable a teardown adoption would
// DELETE actually belongs to the session whose record names it.
//
// mqttTeardownTargetFromRecord copies `Cons`, `Drains` and `PubRel` durable names
// verbatim, and deleteTeardownTargets deletes all of them. A record naming another live session's
// durable — malformed, tampered, or written by a future broker — would therefore have that consumer
// deleted, and on the interest-retained streams its undelivered messages go with it.
//
// Every name here is bound to its session: a plain session durable is
// "<idHash>_<nuid>", and the PUBREL durable is fully derived from (idHash, generation).
// The shared group durables are NOT checked here and do
// not need to be — a teardown deletes none of them by name: the generation's ACQUISITIONS
// are released from its sealed acquisition ledger, and the group record's arbitrated
// count decides whether an incarnation's consumer goes.
func mqttValidateTeardownTargets(ps *mqttPersistedSession, idHash string) error {
	if verr := mqttValidateSessionRecord(ps, idHash); verr != nil {
		return verr
	}
	durPrefix := idHash + "_"
	for sid, cc := range ps.Cons {
		if cc == nil {
			continue
		}
		if !strings.HasPrefix(cc.Durable, durPrefix) {
			return fmt.Errorf("record names consumer %q for subscription %q, which is not this session's", cc.Durable, sid)
		}
	}
	for sid, pd := range ps.Drains {
		if pd == nil || pd.Cons == nil {
			continue
		}
		if !strings.HasPrefix(pd.Cons.Durable, durPrefix) {
			return fmt.Errorf("record names drain consumer %q for subscription %q, which is not this session's", pd.Cons.Durable, sid)
		}
	}
	if ps.PubRel != nil {
		if _, _, want := mqttPubRelNames(idHash, ps.Gen); ps.PubRel.Durable != want {
			return fmt.Errorf("record names PUBREL consumer %q (want %q)", ps.PubRel.Durable, want)
		}
	}
	return nil
}

// mqttSessIDHashFromSubject extracts the client-ID hash token from a session
// subject, requiring the exact shape this account writes.
//
// Derived from the SUBJECT rather than from record content, which is not a trusted
// input: a record can be written by a future broker or hand-edited, and a hash taken
// from its body would let one session's record claim another's identity.
func mqttSessIDHashFromSubject(subject, domainTk string) (string, error) {
	prefix := mqttSessStreamSubjectPrefix + domainTk
	if !strings.HasPrefix(subject, prefix) {
		return _EMPTY_, fmt.Errorf("subject does not belong to this account/domain")
	}
	hash := subject[len(prefix):]
	if !mqttValidIDHashToken(hash) {
		return _EMPTY_, fmt.Errorf("subject carries a malformed client-ID hash token %q", hash)
	}
	return hash, nil
}

// mqttValidIDHashToken reports whether s is a well-formed client-ID hash: exactly
// sysHashLen characters from getHashSize's base-62 alphabet. Same reasoning as
// mqttValidSessGen — a token of the right length from a foreign alphabet is not one
// of ours, and a name built from it would address something we do not own.
func mqttValidIDHashToken(s string) bool {
	if len(s) != sysHashLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z') {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Inbound QoS 2: subject parsing
// ---------------------------------------------------------------------------

// mqttQoS2InName is a parsed $MQTT_qos2in subject. Both record kinds share one
// identity — the (idHash, generation, packet identifier) triple — so a claim always
// knows its hold and vice versa, and neither has to be reconstructed by string
// surgery at a call site.
type mqttQoS2InName struct {
	isClaim bool
	idHash  string
	gen     string
	hold    string
	claim   string
}

// mqttQoS2InCandidate is one hold identity the walk discovered, with the SEQUENCES of
// whichever of its two records the walk happened to see.
//
// Sequences, not times: they are the quarantine fingerprint. Recording them here lets
// a candidate that cannot act yet be skipped without paying a direct lookup — and in
// particular without dragging a live PUBLISH payload across the JS API to learn it.
// Everything that authorizes a mutation is re-read directly.
type mqttQoS2InCandidate struct {
	name      *mqttQoS2InName
	holdSeen  bool
	holdSeq   uint64
	claimSeen bool
	claimSeq  uint64
}

// notYetQuarantined records this pass's observation of whichever records the walk
// saw, and reports whether one of them already rules every disposition out.
//
// An unsatisfied CLAIM rules out all of them: every branch that removes a claim
// needs it settled, every branch that destroys a claimed hold needs it settled, and
// the unclaimed-hold branch cannot apply while a claim is sitting there. An
// unsatisfied HOLD rules out every branch that would destroy it, and no branch
// removes a claim while its hold survives.
//
// Calling this IS the observation, so it must happen on every pass for the wait to
// accumulate. It runs before the direct lookups purely so a candidate that cannot
// act yet does not drag its PUBLISH payload across the JS API to learn that.
func (c *mqttQoS2InCandidate) notYetQuarantined(q *mqttSweepQuarantine, holdGrace, claimGrace time.Duration) bool {
	// Deliberately not short-circuited: both records this pass saw must be observed,
	// or the second one's wait would only start on the pass after the first one's
	// finished — which serializes the pair's quarantine for no benefit.
	blocked := c.claimSeen &&
		!q.observedOrphanFor(mqttQuarantineClaimKey(c.name.claim), mqttQuarantineSeqFP(c.claimSeq), claimGrace)
	if c.holdSeen && !q.observedOrphanFor(mqttQuarantineHoldKey(c.name.hold), mqttQuarantineSeqFP(c.holdSeq), holdGrace) {
		blocked = true
	}
	return blocked
}

// mqttParseQoS2InSubject parses a subject on $MQTT_qos2in strictly, in the exact
// shapes this broker writes and no others.
//
// Strictness is not tidiness. A subject that cannot be attributed to a specific
// (idHash, generation) is retained rather than swept, so a lenient parse that
// guessed would be guessing about which session owns a payload. The packet
// identifier is required to be CANONICAL decimal (no leading zeros, 1..65535)
// because mqttQoS2HoldSubject formats it with strconv.FormatUint: "01" is a subject
// this broker can never have written, so it is foreign, not ours-with-odd-spelling.
func mqttParseQoS2InSubject(subject string) (*mqttQoS2InName, error) {
	if !strings.HasPrefix(subject, mqttQoS2IncomingMsgsStreamSubjectPrefix) {
		return nil, fmt.Errorf("subject is not on the inbound QoS 2 prefix")
	}
	rest := subject[len(mqttQoS2IncomingMsgsStreamSubjectPrefix):]
	tokens := strings.Split(rest, ".")
	n := &mqttQoS2InName{}
	switch {
	case len(tokens) == 3:
	case len(tokens) == 4 && tokens[3] == mqttQoS2ClaimSubjectToken:
		n.isClaim = true
	default:
		return nil, fmt.Errorf("subject has %d tokens past the prefix (want 3, or 4 ending in %q)",
			len(tokens), mqttQoS2ClaimSubjectToken)
	}
	if !mqttValidIDHashToken(tokens[0]) {
		return nil, fmt.Errorf("malformed client-ID hash token %q", tokens[0])
	}
	if !mqttValidSessGen(tokens[1]) {
		return nil, fmt.Errorf("malformed incarnation generation token %q", tokens[1])
	}
	pi, err := strconv.ParseUint(tokens[2], 10, 16)
	if err != nil || pi == 0 || strconv.FormatUint(pi, 10) != tokens[2] {
		return nil, fmt.Errorf("malformed packet identifier token %q", tokens[2])
	}
	n.idHash, n.gen = tokens[0], tokens[1]
	n.hold = mqttQoS2HoldSubject(n.idHash, n.gen, uint16(pi))
	n.claim = mqttQoS2ClaimSubjectFor(n.hold)
	return n, nil
}

// ---------------------------------------------------------------------------
// Inbound QoS 2: bounded candidate discovery
// ---------------------------------------------------------------------------

// collectInboundQoS2Candidates walks $MQTT.qos2.in.> once and returns the distinct
// HOLD identities it saw, hold records and release claims alike.
//
// One walk rather than two filters: the two record kinds are told apart by
// mqttQoS2IsClaimSubject, which is the idiom arbitrateQoS2ReleaseClaims already
// uses, and a single pass observes both in one stream order instead of pairing
// across two independently-timed scans.
//
// The walk is DISCOVERY ONLY. It is bounded, so it is expected to be partial, and a
// partial batch can never prove a counterpart absent — every disposition below
// re-reads both records directly. STREAM.INFO's subject-detail map would avoid the
// payload transfer but cannot be used: jsa.streamSubjects is unpaged and truncates
// past JSMaxSubjectDetails, and a truncated map read as complete is exactly the
// partial-view-as-absence mistake.
func (as *mqttAccountSessionManager) collectInboundQoS2Candidates(s *Server) ([]*mqttQoS2InCandidate, error) {
	si, err := as.jsa.lookupStream(mqttQoS2IncomingMsgsStreamName)
	if err != nil {
		if isErrorOtherThan(err, JSStreamNotFoundErr) {
			return nil, err
		}
		return nil, nil
	}
	if si == nil || si.State.Msgs == 0 || si.State.LastSeq < si.State.FirstSeq {
		return nil, nil
	}
	start := as.qos2SweepStart(si.State.FirstSeq, si.State.LastSeq)
	recordLimit, byteLimit := as.qos2SweepRecordLimit(), as.qos2SweepByteLimit()

	filter := mqttQoS2IncomingMsgsStreamSubjectPrefix + ">"
	seen := make(map[string]*mqttQoS2InCandidate)
	out := make([]*mqttQoS2InCandidate, 0, 16)
	records, bytes := 0, int64(0)
	last := start

	// [start, LastSeq] then [FirstSeq, start): one wrap, stopping before the start
	// point so a full pass covers the stream exactly once.
	spans := [][2]uint64{{start, si.State.LastSeq}}
	if start > si.State.FirstSeq {
		spans = append(spans, [2]uint64{si.State.FirstSeq, start - 1})
	}
	exhausted := false
	for _, span := range spans {
		if exhausted {
			break
		}
		for seq := span[0]; seq <= span[1]; {
			smsg, err := as.jsa.loadNextMsgFromSeq(mqttQoS2IncomingMsgsStreamName, filter, seq)
			if err != nil {
				if isErrorOtherThan(err, JSNoMessageFoundErr) {
					return nil, err
				}
				break // no more records in this span
			}
			if smsg.Sequence > span[1] {
				break
			}
			seq = smsg.Sequence + 1
			last = smsg.Sequence

			records++
			bytes += int64(len(smsg.Subject) + len(smsg.Header) + len(smsg.Data))

			if name, perr := mqttParseQoS2InSubject(smsg.Subject); perr != nil {
				// Retained, never swept and never widened into a wildcard: an
				// unattributable subject has no provable owner.
				s.Warnf("MQTT orphaned QoS 2 sweep: retaining an unattributable record on %q at sequence %d: %v",
					smsg.Subject, smsg.Sequence, perr)
			} else {
				cand := seen[name.hold]
				if cand == nil {
					cand = &mqttQoS2InCandidate{name: name}
					seen[name.hold] = cand
					out = append(out, cand)
				}
				if name.isClaim {
					cand.claimSeen, cand.claimSeq = true, smsg.Sequence
				} else {
					cand.holdSeen, cand.holdSeq = true, smsg.Sequence
				}
			}

			if records >= recordLimit || bytes >= byteLimit {
				exhausted = true
				break
			}
		}
	}

	// Resume where this pass stopped. Losing this cursor costs coverage latency and
	// nothing else, which is why it is plain scheduling state.
	next := last + 1
	if next > si.State.LastSeq {
		next = si.State.FirstSeq
	}
	as.mu.Lock()
	as.qos2SweepCursor = next
	as.mu.Unlock()

	s.Debugf("MQTT orphaned QoS 2 sweep: inbound scan visited %d record(s), %d byte(s), %d candidate hold subject(s)",
		records, bytes, len(out))
	return out, nil
}

// qos2SweepStart returns this pass's starting sequence, seeding the cursor on first
// use and re-seeding it only when the stream can no longer contain it.
//
// The seed is pseudo-random so a broker that restarts more often than it completes a
// full walk does not rescan the same prefix forever; from there the cursor advances
// SEQUENTIALLY, so coverage inside one process is linear rather than a coupon
// collector's. Retention advancing FirstSeq normalizes the cursor forward rather
// than reseeding — that is ordinary progress, not an unusable cursor.
func (as *mqttAccountSessionManager) qos2SweepStart(firstSeq, lastSeq uint64) uint64 {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.qos2SweepSeeded && as.qos2SweepCursor >= firstSeq && as.qos2SweepCursor <= lastSeq {
		return as.qos2SweepCursor
	}
	if as.qos2SweepSeeded && as.qos2SweepCursor < firstSeq {
		// Retention moved past us. Keep walking forward from the new floor.
		as.qos2SweepCursor = firstSeq
		return firstSeq
	}
	span := lastSeq - firstSeq + 1
	var start uint64
	if seed := as.testQoS2SweepSeed; seed != nil {
		start = seed(firstSeq, lastSeq)
		if start < firstSeq || start > lastSeq {
			start = firstSeq
		}
	} else {
		start = firstSeq + uint64(rand.Int63n(int64(min(span, 1<<62))))
	}
	as.qos2SweepCursor, as.qos2SweepSeeded = start, true
	return start
}

// ---------------------------------------------------------------------------
// Inbound QoS 2: reconciliation
// ---------------------------------------------------------------------------

// reconcileInboundQoS2 resolves each candidate hold identity whose incarnation is
// authoritatively absent.
//
// The candidate list is discovery; every decision below is made from a DIRECT
// lookup of both the hold subject and its sibling claim, because the bounded walk
// may have seen one without the other. Live generations are filtered out first, so
// an account whose holds mostly belong to live sessions costs no extra lookups at
// all.
func (as *mqttAccountSessionManager) reconcileInboundQoS2(s *Server, candidates []*mqttQoS2InCandidate, refs *mqttSessRefs) {
	holdGrace, claimGrace := as.orphanGrace(), as.qos2ReleaseGrace()
	q := as.quarantine()
	var purged, claimed, reaped, deferred int
	for _, cand := range candidates {
		n := cand.name
		if refs.hasInbound(n.idHash, n.gen) {
			// A live incarnation owns this subject. Drop any wait accumulated while it
			// looked absent: a session that came back must not inherit it.
			q.forget(mqttQuarantineHoldKey(n.hold))
			q.forget(mqttQuarantineClaimKey(n.claim))
			continue
		}
		if cand.notYetQuarantined(q, holdGrace, claimGrace) {
			// Provably ineligible from what the walk already fetched: do not pay a
			// lookup — and in particular do not pull a live payload — to re-learn it.
			continue
		}
		switch as.reconcileOneInboundQoS2(s, n, q, holdGrace, claimGrace) {
		case mqttQoS2SweepPurged:
			purged++
		case mqttQoS2SweepClaimed:
			claimed++
		case mqttQoS2SweepReaped:
			reaped++
		case mqttQoS2SweepDeferred:
			deferred++
		}
	}
	if purged+claimed+reaped+deferred > 0 {
		s.Debugf("MQTT orphaned QoS 2 sweep: inbound reconciliation fenced %d, purged %d, reaped %d claim(s), deferred %d",
			claimed, purged, reaped, deferred)
	}
}

type mqttQoS2SweepOutcome int

const (
	mqttQoS2SweepNothing mqttQoS2SweepOutcome = iota
	mqttQoS2SweepClaimed                      // a discard marker now fences the hold
	mqttQoS2SweepPurged                       // the hold record is gone
	mqttQoS2SweepReaped                       // the claim record is gone
	mqttQoS2SweepDeferred
)

// reconcileOneInboundQoS2 applies the disposition table to one hold identity.
//
// The orderings that matter, in the order they matter:
//
//  1. A hold is never destroyed without a claim standing on its sibling subject.
//     For an unclaimed hold that means creating the `discarded` marker first
//     (discardQoS2Hold does exactly this, and it is the same arbitration a session
//     teardown runs). For an already-claimed one the existing claim IS the fence.
//  2. A claim is never deleted while its hold survives. Deleting it first would let
//     a paused releaser win a fresh claim and then read its hold as still Held.
//  3. Every CLAIM delete targets the EXACT sequence just observed, so a delayed pass
//     cannot remove a later exchange's claim on a reused packet identifier. The HOLD
//     removal is deliberately different: purgeQoS2Hold purges by SUBJECT, because it
//     must remove whatever occupies it including a record it cannot read. It is still
//     bounded to the sequence this pass loaded and re-confirmed, so a delayed pass
//     spares a later exchange's hold rather than destroying it (issue #66). What that
//     bound does NOT close is the case where a live remote generation's record is
//     absent from this pass's view altogether (issue #40).
func (as *mqttAccountSessionManager) reconcileOneInboundQoS2(s *Server, n *mqttQoS2InName,
	q *mqttSweepQuarantine, holdGrace, claimGrace time.Duration) mqttQoS2SweepOutcome {
	rec, holdSeq, herr := as.loadQoS2Record(n.hold)
	if herr != nil {
		return mqttQoS2SweepDeferred // indeterminate: never "absent"
	}
	claim, claimMsg, cerr := as.loadQoS2RelClaim(n.claim)
	if cerr != nil {
		return mqttQoS2SweepDeferred
	}

	switch {
	case rec == nil && claimMsg == nil:
		// Nothing left on either subject. Release the slots so a large backlog's
		// resident cohort clears and later candidates can be admitted.
		q.forget(mqttQuarantineHoldKey(n.hold))
		q.forget(mqttQuarantineClaimKey(n.claim))
		return mqttQoS2SweepNothing

	case claimMsg == nil:
		// A hold with no claim. Arbitrate for it exactly as a discard does: the marker
		// is created BEFORE the purge, which is what makes this a competitor rather
		// than a destroyer, and it is left behind for a later, age-qualified pass.
		if !q.observedOrphanFor(mqttQuarantineHoldKey(n.hold), mqttQuarantineSeqFP(holdSeq), holdGrace) {
			return mqttQoS2SweepNothing
		}
		// THE RETIREMENT PROOF (issue #40 site 3). Writing the `discarded` marker is
		// destructive in itself — it is the fence a later releaser must lose to — and
		// the purge behind it destroys the payload. Absence establishes that no record
		// and no LOCAL resident names this generation; it cannot distinguish that from
		// a session live on another broker whose record is absent, which still uses
		// this very subject. So the generation must read noncurrent in its authority,
		// and otherwise the hold is RETAINED, whatever its age: a grace never arbitrated
		// ownership. See orphan_retire_proof.go.
		if as.retirementProvenFor(n.idHash, n.gen) != mqttRetireProven {
			return mqttQoS2SweepDeferred
		}
		// An expired deadline: a claim that races in as `releasing` is left alone for
		// the next tick rather than blocking the sweep goroutine on a poll loop.
		//
		// The purge bound is holdSeq, the sequence of the record this pass loaded and
		// re-confirmed through observedOrphanFor — the only sequence this pass has any
		// evidence about. It is also the fence the fresh marker records, so a later
		// exchange above it can prove the marker is not about it.
		if err := as.discardQoS2Hold(s, n.hold, holdSeq, time.Now()); err != nil {
			s.Warnf("MQTT orphaned QoS 2 sweep: unable to fence the orphaned hold on %q: %v", n.hold, err)
			return mqttQoS2SweepDeferred
		}
		return mqttQoS2SweepClaimed

	default:
		// SOME record occupies the claim subject — `discarded`, `releasing`, or one
		// that cannot be read at all. All three retire the same way, and the reason
		// they can share a path is that all three are equally effective FENCES: the
		// claim write is a create-only CAS, which fails while any record is there,
		// readable or not. So the fence stays in place while the payload is destroyed,
		// and is removed only once the hold is provably gone.
		//
		// An unreadable record must NOT be deleted first and replaced with a fresh
		// marker. That empties the subject while the hold still exists, and a releaser
		// that preloaded the payload can win a claim in the gap, re-read its hold as
		// still Held, and fan out a message from a session that no longer exists —
		// exactly what invariant 10 exists to prevent. It is retired on the
		// RELEASE-claim grace, not the shorter construction grace a discard would
		// apply to it.
		//
		// For `releasing` this does not pretend a paused process can never resume. It
		// preserves the ordering that already governs one: a releaser which has not yet
		// passed its authoritative re-read delivers nothing, and one already beyond it
		// is inside the documented post-claim residual.
		if !q.observedOrphanFor(mqttQuarantineClaimKey(n.claim), mqttQuarantineSeqFP(claimMsg.Sequence), claimGrace) {
			return mqttQoS2SweepNothing
		}
		if claim == nil {
			s.Warnf("MQTT orphaned QoS 2 sweep: retiring an aged unusable QoS 2 release claim (%s)",
				mqttQoS2CorruptDetail(n.claim, claimMsg, "malformed claim record, or no usable claim identity"))
		}
		if rec != nil {
			if !q.observedOrphanFor(mqttQuarantineHoldKey(n.hold), mqttQuarantineSeqFP(holdSeq), holdGrace) {
				return mqttQoS2SweepNothing
			}
			// THE RETIREMENT PROOF, and the split that keeps this from being a blanket
			// retain (issue #40 site 3). What needs a licence is destroying a NONTERMINAL
			// hold — a payload some session may still be entitled to release. A
			// terminal tombstone is not that: the exchange it belongs to already
			// delivered onward and committed, so removing it destroys nothing, and the
			// branch that answers from it (T, in mqttProcessPubRel) answers from its
			// ABSENCE identically once it is gone.
			//
			// The tombstone's removal is therefore allowed without proof, but only in
			// the order below: an EXACT-SEQUENCE CONFIRMED delete first, then an
			// authoritative read proving the subject empty.
			//
			// BOTH steps earn their place, and the reason is clustered JetStream. A
			// no-wait delete returns once the operation is queued or proposed, so the
			// read that follows can precede its Raft application: the pair is still
			// FAIL-SAFE either way — an unapplied delete makes the read see the record
			// and defers the whole disposition — but with an unconfirmed delete this
			// pass makes no progress in one pass and reports no error at the site that
			// caused it. The confirmation is what turns "retry next pass" into "this
			// failed, here". The absence read is separately load-bearing: it is what
			// licenses removing the claim behind the payload.
			if rec.state == mqttQoS2Done {
				if st, derr := as.releaseQoS2Record(holdSeq); st != mqttQoS2Released {
					s.Warnf("MQTT orphaned QoS 2 sweep: unable to remove the terminal QoS 2 tombstone on %q: %v", n.hold, derr)
					return mqttQoS2SweepDeferred
				}
				if after, _, aerr := as.loadQoS2Record(n.hold); aerr != nil || after != nil {
					return mqttQoS2SweepDeferred
				}
			} else {
				if as.retirementProvenFor(n.idHash, n.gen) != mqttRetireProven {
					return mqttQoS2SweepDeferred
				}
				// Bounded to the exact sequence this pass proved aged and orphaned, NOT to any
				// fence an adopted claim carries: this arm's entitlement is independently
				// established (reference walk, grace, re-confirmed sequence), and clamping it to a
				// stale low fence would make it purge nothing and defer forever.
				if err := as.purgeQoS2Hold(n.hold, holdSeq); err != nil {
					s.Warnf("MQTT orphaned QoS 2 sweep: unable to purge the orphaned hold on %q: %v", n.hold, err)
					return mqttQoS2SweepDeferred
				}
				// purgeQoS2Hold is already a confirmed purge; re-reading is defensive
				// depth, because this is the step that licenses removing the fence.
				if after, _, aerr := as.loadQoS2Record(n.hold); aerr != nil || after != nil {
					return mqttQoS2SweepDeferred
				}
			}
		}
		// Only now, and only if nothing replaced the claim we reasoned about.
		if !as.qos2ClaimUnchanged(n.claim, claim, claimMsg.Sequence) {
			return mqttQoS2SweepDeferred
		}
		if st, rerr := as.releaseQoS2Record(claimMsg.Sequence); st != mqttQoS2Released {
			s.Warnf("MQTT orphaned QoS 2 sweep: unable to retire the %s release claim on %q: %v",
				mqttQoS2RelClaimLabel(claim), n.claim, rerr)
			return mqttQoS2SweepDeferred
		}
		s.Debugf("MQTT orphaned QoS 2 sweep: retired the %s release claim on %q",
			mqttQoS2RelClaimLabel(claim), n.claim)
		q.forget(mqttQuarantineHoldKey(n.hold))
		q.forget(mqttQuarantineClaimKey(n.claim))
		return mqttQoS2SweepReaped
	}
}

// ---------------------------------------------------------------------------
// Outbound in-flight registers
// ---------------------------------------------------------------------------

// mqttInflightCandidate is one in-flight register the walk discovered, with the
// SEQUENCE of the record it saw — the quarantine fingerprint, for the same reason the
// inbound candidates carry theirs.
type mqttInflightCandidate struct {
	name *mqttInflightName
	seq  uint64
	// decodeErr is why the register's body is not a shape this broker writes, nil when it is.
	// It stops nothing here — an orphan is judged by its SUBJECT — but it still has to be
	// REPORTED: nothing else revisits such a register while its generation is referenced, so
	// silence would hide it from the operator who has to act on it.
	decodeErr error
}

// mqttInflightMarkerCandidate is one UNSENT MARKER the discovery walk saw: the register
// it is the sibling of, its exact sequence and its body — a CAPTURE, in the boundary's
// sense, because the sibling is read only afterwards (reconcileOrphanMarkers).
type mqttInflightMarkerCandidate struct {
	name *mqttInflightName
	seq  uint64
	load mqttMarkerLoad
}

// collectInflightCandidates walks $MQTT.inflight.> once and returns every register it
// could attribute to an (idHash, generation) pair, every unsent marker, and every PUBREL
// consumer name whose ownership record is RETIRED.
//
// Bounded by the same per-tick record budget as the inbound walk, and with the same
// wrapping cursor, for the same reason: an account with a large leaked history must
// not move it all in one pass. There is no byte budget because a register is a small
// fixed-shape record — unlike a hold, which carries a PUBLISH payload.
//
// It also stops once it has admitted the pass's PUBREL allowance. Each admitted name
// costs the PUBREL arm a round trip whatever its outcome, so the allowance is that arm's
// per-pass bound; and the cursor must never pass a RETIRED name the arm was not handed,
// or a static run of them longer than the allowance would have its tail skipped on every
// rotation.
func (as *mqttAccountSessionManager) collectInflightCandidates(s *Server) ([]*mqttInflightCandidate, []*mqttInflightMarkerCandidate, []*mqttPubRelCandidate, error) {
	si, err := as.jsa.lookupStream(mqttSessStreamName)
	if err != nil {
		if isErrorOtherThan(err, JSStreamNotFoundErr) {
			return nil, nil, nil, err
		}
		return nil, nil, nil, nil
	}
	if si == nil || si.State.Msgs == 0 || si.State.LastSeq < si.State.FirstSeq {
		return nil, nil, nil, nil
	}
	start := as.inflightSweepStart(si.State.FirstSeq, si.State.LastSeq)
	recordLimit := as.qos2SweepRecordLimit()
	pubRelLimit := as.pubRelAllowance()

	filter := mqttInflightStreamSubjectPrefix + ">"
	out := make([]*mqttInflightCandidate, 0, 16)
	var markers []*mqttInflightMarkerCandidate
	var pubRels []*mqttPubRelCandidate
	records := 0
	// Unattributable registers are counted and reported once per pass, with the first one
	// as a sample: a store holding a retired subject shape would otherwise write one line
	// per record on every pass.
	unattributable := 0
	var firstUnattributable string
	var firstUnattributableSeq uint64
	var firstUnattributableErr error
	last := start

	// [start, LastSeq] then [FirstSeq, start): one wrap, so a full pass covers the
	// stream exactly once.
	spans := [][2]uint64{{start, si.State.LastSeq}}
	if start > si.State.FirstSeq {
		spans = append(spans, [2]uint64{si.State.FirstSeq, start - 1})
	}
	exhausted := false
	for _, span := range spans {
		if exhausted {
			break
		}
		for seq := span[0]; seq <= span[1]; {
			smsg, err := as.jsa.loadNextMsgFromSeq(mqttSessStreamName, filter, seq)
			if err != nil {
				if isErrorOtherThan(err, JSNoMessageFoundErr) {
					return nil, nil, nil, err
				}
				break
			}
			if smsg.Sequence > span[1] {
				break
			}
			seq = smsg.Sequence + 1
			last = smsg.Sequence
			records++

			if mqttIsOutboundRecordSubject(smsg.Subject) {
				// issue #107's ARBITRATION RECORDS, which share this stream with the registers
				// because a JetStream atomic batch is per stream and the authority must
				// commit with the exchange mutation it authorizes. They are a different
				// record class with their own permanence: the authority, the permanent
				// generation closures and the permanent transition outcomes are never
				// deleted during the account's recovery epoch, and nothing in this sweep
				// may decide otherwise.
				//
				// Skipped rather than retained-and-logged: warning about each one as an
				// unattributable register would be false, and they are never swept.
				//
				// They ARE charged to the record budget, and the earlier version of this
				// skip that refunded them was wrong: the budget is what bounds the pass,
				// and a class that costs nothing to walk makes a stream full of permanent
				// outcomes an unbounded one. The cost is that a client with many outcomes
				// reaches its registers over more passes, which is the bounded behaviour
				// the sweep is built on.
				//
				// One class among them IS read for this sweep: a PUBREL name's RETIRED
				// ownership, which is the PUBREL arm's whole licence and so its discovery.
				if cand := as.pubRelCandidateFromOwnership(s, smsg); cand != nil {
					pubRels = append(pubRels, cand)
				}
				if records >= recordLimit || len(pubRels) >= pubRelLimit {
					exhausted = true
					break
				}
				continue
			}
			if regName, merr := mqttParseInflightMarkerSubject(smsg.Subject); merr == nil {
				// An UNSENT MARKER, which shares this prefix with the registers and is a
				// different record class (inflight_marker.go). Parsed as one, never logged as
				// an unattributable register; its body is decoded here because the bytes are
				// in hand, and the read counts as the marker's CAPTURE.
				m, derr := mqttDecodeInflightMarker(smsg.Data)
				markers = append(markers, &mqttInflightMarkerCandidate{
					name: regName, seq: smsg.Sequence,
					load: mqttMarkerLoad{kind: mqttInflightResponsePresent, seq: smsg.Sequence, marker: m, decodeErr: derr},
				})
			} else if name, perr := mqttParseInflightSubject(smsg.Subject); perr != nil {
				// Retained, never swept: an unattributable subject has no provable owner,
				// so nothing here may decide it is an orphan.
				if unattributable == 0 {
					firstUnattributable, firstUnattributableSeq, firstUnattributableErr = smsg.Subject, smsg.Sequence, perr
				}
				unattributable++
				s.Debugf("MQTT orphaned QoS 2 sweep: retaining an unattributable in-flight register on %q at sequence %d: %v",
					smsg.Subject, smsg.Sequence, perr)
			} else {
				// Decoded here, where the bytes are already in hand, for the verdict alone: a
				// failure is carried on the candidate rather than dropping it, because the orphan
				// arm judges by the SUBJECT ("readability is irrelevant here: an unreadable orphan
				// is still an orphan").
				_, derr := mqttDecodeInflightRecord(smsg.Data)
				out = append(out, &mqttInflightCandidate{
					name: name, seq: smsg.Sequence, decodeErr: derr,
				})
			}

			if records >= recordLimit {
				exhausted = true
				break
			}
		}
	}

	next := last + 1
	if next > si.State.LastSeq {
		next = si.State.FirstSeq
	}
	as.mu.Lock()
	as.inflightSweepCursor = next
	as.mu.Unlock()

	if unattributable > 0 {
		s.Warnf("MQTT orphaned QoS 2 sweep: retaining %d unattributable in-flight register(s) this pass, the first on %q at sequence %d: %v",
			unattributable, firstUnattributable, firstUnattributableSeq, firstUnattributableErr)
	}
	s.Debugf("MQTT orphaned QoS 2 sweep: in-flight register scan visited %d record(s), %d candidate(s), %d unsent marker(s), %d retired PUBREL name(s)",
		records, len(out), len(markers), len(pubRels))
	return out, markers, pubRels, nil
}

// reconcileOrphanMarkers is the sweep's arm of operation "reap" for unsent markers
// (N-9.3): for each marker the walk CAPTURED — sequence and body — the sibling register is
// read authoritatively and both go to the boundary, which decides rows 24-28. A marker
// whose sibling is absent, or names another exchange, is deleted at exactly the captured
// sequence; one beside its own live pair, an unreadable sibling or an unresolved read is
// preserved, and said so.
//
// A marker of a LIVE incarnation is treated the same way — a marker alone reserves nothing
// (N-9.6), so the only guard it needs is the sibling read — but only after the same
// quarantine grace a register gets, so a pair mid-construction is never met by a stale
// capture. The retirement proof is not required: it protects a REGISTER whose owner may be
// live elsewhere, and a marker whose sibling is present is preserved by the table itself.
//
// Shares the mutation budget with the register arm, so neither class starves the other.
func (as *mqttAccountSessionManager) reconcileOrphanMarkers(s *Server, candidates []*mqttInflightMarkerCandidate, budget *int) {
	if len(candidates) == 0 {
		return
	}
	grace := as.orphanGrace()
	q := as.quarantine()
	var deleted, preserved int
	for _, cand := range candidates {
		n := cand.name
		key := mqttQuarantineInflightKey(n.subject + "." + mqttInflightMarkerSuffix)
		if !q.observedOrphanFor(key, mqttQuarantineSeqFP(cand.seq), grace) {
			continue
		}
		if *budget <= 0 {
			return
		}
		mk := cand.load.observe(mqttMarkerCaptured, _EMPTY_)
		sibling := as.siblingObservation(n.subject, cand.load.nonceOf())
		switch as.executeReap(as.jsa.c, mqttMarkerCallerSweep, n.subject, sibling, mk, false) {
		case mqttMarkerDeleteMarker:
			*budget--
			deleted++
			q.forget(key)
		case mqttMarkerPreserveMarker:
			preserved++
			if sibling.kind != mqttRegisterSameExchange {
				// Kept for a reason that is not "its own pair is live": the operator may
				// need to know a marker accumulates beside a sibling nothing can read.
				s.Warnf("MQTT orphaned QoS 2 sweep: preserving the unsent marker beside %q at sequence %d: its sibling is %s",
					n.subject, cand.seq, mqttRegisterKindName(sibling.kind))
			}
			q.forget(key)
		}
	}
	if deleted+preserved > 0 {
		s.Debugf("MQTT orphaned QoS 2 sweep: reaped %d unsent marker(s), preserved %d", deleted, preserved)
	}
}

func mqttRegisterKindName(k mqttRegisterKind) string {
	switch k {
	case mqttRegisterAbsent:
		return "absent"
	case mqttRegisterSameExchange:
		return "its own exchange"
	case mqttRegisterDifferentExchange:
		return "another exchange"
	case mqttRegisterUnreadable:
		return "present but unreadable"
	case mqttRegisterIndeterminate:
		return "unreadable at this moment"
	}
	return "unobserved"
}

// inflightSweepStart returns this pass's starting sequence for the walk of the in-flight space, seeded
// and advanced exactly as the inbound cursor is (qos2SweepStart), and scheduling
// state only: every candidate is authoritatively revalidated before deletion.
func (as *mqttAccountSessionManager) inflightSweepStart(firstSeq, lastSeq uint64) uint64 {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.inflightSweepSeeded && as.inflightSweepCursor >= firstSeq && as.inflightSweepCursor <= lastSeq {
		return as.inflightSweepCursor
	}
	if as.inflightSweepSeeded && as.inflightSweepCursor < firstSeq {
		as.inflightSweepCursor = firstSeq
		return firstSeq
	}
	span := lastSeq - firstSeq + 1
	var start uint64
	if seed := as.testQoS2SweepSeed; seed != nil {
		start = seed(firstSeq, lastSeq)
		if start < firstSeq || start > lastSeq {
			start = firstSeq
		}
	} else {
		start = firstSeq + uint64(rand.Int63n(int64(min(span, 1<<62))))
	}
	as.inflightSweepCursor, as.inflightSweepSeeded = start, true
	return start
}

// reconcileOrphanInflight deletes in-flight registers whose owning session
// incarnation is authoritatively absent.
//
// This class has no ordering for the SWEEP to preserve: it competes with no claim record
// and no marker, so there is no local fence to keep in place.
//
// That is not the same as "a register has no second party", which this comment used to
// say and which the code contradicts: recovery reads registers as durable authority (a
// register's ownership is its exchange's entitlement since issue #107 7b, and nothing rewrites it to
// claim it). A register is a takeover fence for whoever is resuming. The actor doing that is exactly what the header
// says this sweep cannot observe when its record is absent.
//
// What does NOT follow, and what this comment previously asserted: that the owning
// incarnation provably does not exist, that the register is inert, or that nobody will
// consult that identifier space again. Absence here means absent from the complete
// session walk and this broker's residents, in the bounded sense the file header defines
// — which does not observe a session live on another broker whose record was removed, a
// resume having preserved its generation. issue #38 AUDITED what deleting a register in that
// state costs, and the answer splits: the deletion here is already conditioned on a
// re-read at the exact candidate sequence, so it cannot destroy a REPLACEMENT — and issue #38
// refuted adding an identity comparison on top, because within one stream incarnation no
// mismatching record can occupy the sequence being deleted, so the comparison could not be
// mutation-proved. What remains is contention with a genuinely LIVE owner of the same
// register, which naming cannot arbitrate: that is issue #40's predicate, and this sweep's
// share of it is recorded there rather than assumed away here.
//
// What it does share with every other class: absence is established by the complete
// session walk rather than inferred from a partial one, and eligibility is a STABLE
// OBSERVATION on this process's monotonic clock rather than any stored timestamp.
//
// The construction grace applies (not the longer release-claim one): a register is
// written moments before the delivery it names, so the window it has to survive is the
// ordinary create-before-save one.
//
// The grace and the quarantine the sightings accumulate in are the CALLER's: the sweep
// passes the manager's own (orphanGrace, quarantine). They are parameters so that a caller
// can own its sightings outright — a pass driven with its own table cannot be handed a
// sighting by the manager's background sweep, which is what made "the first pass never
// deletes" depend on when that sweep last ran (issue #73).
func (as *mqttAccountSessionManager) reconcileOrphanInflight(s *Server, grace time.Duration, q *mqttSweepQuarantine,
	candidates []*mqttInflightCandidate, refs *mqttSessRefs, budget *int) {
	var deleted int
	for _, cand := range candidates {
		n := cand.name
		if refs.hasInbound(n.idHash, n.gen) {
			// A live incarnation owns this identifier. Drop any wait accumulated while
			// it looked absent: a session that came back must not inherit it.
			q.forget(mqttQuarantineInflightKey(n.subject))
			if cand.decodeErr != nil {
				// Retained and SAID SO: nothing else will revisit this register while its
				// generation is referenced, and the operator is the only one who can act.
				s.Warnf("MQTT orphaned QoS 2 sweep: retaining the in-flight register on %q at sequence %d: "+
					"its body is not a shape this broker writes, so nothing may act on it: %v",
					n.subject, cand.seq, cand.decodeErr)
			}
			continue
		}
		if !q.observedOrphanFor(mqttQuarantineInflightKey(n.subject), mqttQuarantineSeqFP(cand.seq), grace) {
			continue
		}
		// THE RETIREMENT PROOF (issue #40 site 3). This arm is reached because no record and
		// no local resident names the register's generation — which does not distinguish
		// a session that ended from one live on ANOTHER broker whose record is absent,
		// and such a session still holds this identifier and its Receive Maximum slot.
		// Deleting the register there restores it, on a crash, as an ordinary live
		// delivery for an exchange that has moved on. So the generation must read
		// noncurrent in its authority, and the register is otherwise RETAINED. See orphan_retire_proof.go.
		if as.retirementProvenFor(n.idHash, n.gen) != mqttRetireProven {
			continue
		}
		if *budget <= 0 {
			return
		}
		// Revalidated at the moment of the mutation: the snapshot is older than the
		// record, and a register rewritten since (a later exchange on the same
		// identifier, of a generation that has since come back) must not be deleted on
		// the strength of a stale read. The exact sequence is what makes that safe (R4).
		cur, smsg, lerr := as.loadInflightRecord(n.subject)
		if lerr != nil || smsg == nil || smsg.Sequence != cand.seq {
			continue
		}
		_ = cur // readability is irrelevant here: an unreadable orphan is still an orphan
		*budget--
		as.deleteInflightRegister(cand.seq)
		q.forget(mqttQuarantineInflightKey(n.subject))
		deleted++
	}
	if deleted > 0 {
		s.Debugf("MQTT orphaned QoS 2 sweep: deleted %d orphaned in-flight register(s)", deleted)
	}
}

// mqttQoS2RelClaimLabel names a claim for a log line, including the one that could
// not be decoded — a nil claim is a state this path handles, not an impossibility.
func mqttQoS2RelClaimLabel(c *mqttQoS2RelClaim) string {
	if c == nil {
		return "unreadable"
	}
	return c.State
}

// qos2ClaimUnchanged re-reads a claim and reports whether it is still the exact
// record the caller decided about: same sequence, same readability, same state and
// same generation.
//
// The caller's view is always older than the record. A replacement claim on a
// reused packet identifier, or a CAS that landed in between, must defer the pair
// rather than have its record deleted on the strength of a stale read.
func (as *mqttAccountSessionManager) qos2ClaimUnchanged(claimSubject string, want *mqttQoS2RelClaim, wantSeq uint64) bool {
	cur, smsg, err := as.loadQoS2RelClaim(claimSubject)
	if err != nil || smsg == nil || smsg.Sequence != wantSeq {
		return false
	}
	if want == nil || cur == nil {
		return want == nil && cur == nil
	}
	return cur.State == want.State && cur.Gen == want.Gen
}

// ---------------------------------------------------------------------------
// PUBREL durables
// ---------------------------------------------------------------------------

// mqttPubRelCandidate is one PUBREL consumer name whose ownership record the in-flight
// walk read as RETIRED: the name is spent, so a consumer standing under it is an orphan by
// the ownership record's own contract, and the record is this arm's licence.
type mqttPubRelCandidate struct {
	durable string
	idHash  string
	gen     string
	seq     uint64 // the ownership record's sequence, for diagnostics
}

// pubRelCandidateFromOwnership returns the PUBREL candidate an in-flight record names, or
// nil. Only a RETIRED `own.out` record of this epoch, filed under exactly its own name's
// subject and naming a PUBREL durable, is one. A body that fails any of those checks is
// REFUSED and reported, never acted on and never migrated: it is a shape no supported
// writer emits, so nothing about it can be a licence.
func (as *mqttAccountSessionManager) pubRelCandidateFromOwnership(s *Server, smsg *StoredMsg) *mqttPubRelCandidate {
	if !strings.HasPrefix(smsg.Subject, mqttOutboundRecordSubjectPrefix()+mqttNameOwnClassTk+"."+string(mqttOwnedStreamOut)+".") {
		return nil // not a $MQTT_out name's ownership
	}
	// The manager's epoch, never the body's: a record of another epoch is not this one's
	// licence.
	o, derr := mqttDecodeNameOwnershipAnyClient(smsg.Data, as.sessStreamEpoch)
	if derr != nil {
		s.Warnf("MQTT orphaned QoS 2 sweep: refusing the name-ownership record on %q at sequence %d: %v",
			smsg.Subject, smsg.Sequence, derr)
		return nil
	}
	// The subject carries only a hash of the name, so a body is about the name it is filed
	// under only if that name hashes back to exactly this subject. Anything else would let
	// one name's RETIRED record license another's delete.
	if o.Stream != mqttOwnedStreamOut || smsg.Subject != mqttNameOwnershipSubject(o.Stream, o.Name) {
		s.Warnf("MQTT orphaned QoS 2 sweep: refusing the name-ownership record on %q at sequence %d: "+
			"it names %q on %q, which is not filed there", smsg.Subject, smsg.Sequence, o.Name, o.Stream)
		return nil
	}
	idHash, gen, perr := mqttParsePubRelDurable(o.Name)
	if perr != nil {
		s.Warnf("MQTT orphaned QoS 2 sweep: refusing the name-ownership record on %q at sequence %d: %q: %v",
			smsg.Subject, smsg.Sequence, o.Name, perr)
		return nil
	}
	if o.State != mqttNameOwnRetired {
		return nil // LIVE: an obligation may still depend on the name
	}
	return &mqttPubRelCandidate{durable: o.Name, idHash: idHash, gen: gen, seq: smsg.Sequence}
}

// deleteOrphanPubRelConsumers deletes the consumers standing under RETIRED PUBREL names.
//
// THE RETIRED OWNERSHIP RECORD IS THE LICENCE, and it alone (issue #107 §5.1 point 5, Codex
// consults 12 and 14 finding 2). RETIRED is reached SOLELY through opAuthorizeDeletion's
// atomic batch, which in the same commit authorizes the resource's deletion, which requires
// every hold released and a route's disposal decision; and it is irreversible for the
// epoch, so the name is spent and never reused and a delete cannot reach a successor. The
// record was read by the walk that discovered the name and is not re-read here: no
// supported transition revokes it.
//
// That is also why this arm has no quarantine, no reference gate and no instance
// fingerprint. Those protect a CONSTRUCTION window — a consumer provisioned before the
// record that names it — and a spent name has none: it can never go LIVE again, admission
// is refused against it, and nothing may adopt a consumer standing under it. A consumer a
// delayed CREATE resurrects under it is therefore eligible for deletion the first time a pass
// reaches the name, and a later one on a later rotation. The delete itself is paced (issue
// #212): a pass that finds no slot leaves it standing for a later rotation.
//
// LIVE-owned and ownerless PUBREL consumers are never candidates: LIVE means an obligation
// may still depend on the name (issue #40 lets a previous owner keep serving), and a MISSING
// record is withheld, never read as permission.
func (as *mqttAccountSessionManager) deleteOrphanPubRelConsumers(s *Server, candidates []*mqttPubRelCandidate) {
	for _, cand := range candidates {
		// (1) The session record, as a conservative VETO. RETIRED already rules out a
		// legitimate use, but a record that still names this generation or this durable is
		// one this pass declines to argue with; an unreadable or malformed one is not
		// evidence that nothing names it.
		ps, _, serr := as.loadFenceSession(cand.idHash)
		if serr != nil {
			continue
		}
		if ps != nil {
			if verr := mqttValidateSessionRecord(ps, cand.idHash); verr != nil {
				continue
			}
			if ps.Gen == cand.gen {
				continue
			}
			if ps.PubRel != nil && ps.PubRel.Durable == cand.durable {
				continue
			}
		}

		// (2) Is a consumer standing under the name, and is it ours to judge? NotFound is the
		// usual case for a long-retired name and means there is nothing to do; any other
		// failure retries on the next rotation. A consumer whose config does not match its
		// own name cannot be attributed to the delivery path the name describes.
		ci, lerr := as.jsa.lookupConsumer(mqttOutStreamName, cand.durable)
		if lerr != nil || ci == nil || ci.Config == nil {
			continue
		}
		if verr := mqttValidatePubRelNames(ci.Config, cand.idHash, cand.gen); verr != nil {
			s.Warnf("MQTT orphaned QoS 2 sweep: retaining PUBREL consumer %q: %v", cand.durable, verr)
			continue
		}

		// (3) Only now.
		// PACED (issue #212): a refused delete is skipped; the rotation revisits the candidate.
		if _, derr := as.jsa.deleteConsumer(mqttOutStreamName, cand.durable, false, mqttDeletePaced); isDeletePaced(derr) {
			s.Debugf("MQTT orphaned QoS 2 sweep: left PUBREL consumer %q for a later rotation: "+
				"background consumer deletes are paced", cand.durable)
			continue
		} else if isErrorOtherThan(derr, JSConsumerNotFoundErr) {
			s.Warnf("MQTT orphaned QoS 2 sweep: unable to delete orphaned PUBREL consumer %q: %v", cand.durable, derr)
			continue
		}
		s.Debugf("MQTT orphaned QoS 2 sweep: deleted the PUBREL consumer standing under retired name %q", cand.durable)
	}
}

// mqttParsePubRelDurable splits a PUBREL consumer durable back into the identity it
// was built from ("$MQTT_PUBREL_<idHash>_<generation>"), requiring the exact shape
// mqttPubRelNames produces. The separator is "_", which neither a hash nor a
// generation can contain, so the split is unambiguous. Anything else is not ours
// to judge.
func mqttParsePubRelDurable(durable string) (idHash, gen string, err error) {
	rest, ok := strings.CutPrefix(durable, mqttPubRelConsumerDurablePrefix)
	if !ok {
		return _EMPTY_, _EMPTY_, fmt.Errorf("durable does not carry the PUBREL consumer prefix")
	}
	if len(rest) != sysHashLen+1+mqttSessGenLen || rest[sysHashLen] != '_' {
		return _EMPTY_, _EMPTY_, fmt.Errorf("durable does not have the PUBREL consumer shape")
	}
	idHash, gen = rest[:sysHashLen], rest[sysHashLen+1:]
	if !mqttValidIDHashToken(idHash) {
		return _EMPTY_, _EMPTY_, fmt.Errorf("durable carries a malformed client-ID hash token %q", idHash)
	}
	if !mqttValidSessGen(gen) {
		return _EMPTY_, _EMPTY_, fmt.Errorf("durable carries a malformed incarnation generation token %q", gen)
	}
	return idHash, gen, nil
}
