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
	"sort"
	"strings"
	"time"
)

// The custody ledger (issue #107 cutover, row 5).
//
// An ordinary QoS 1/2 exchange holds a Receive Maximum charge and its packet identifier from
// the moment its admission is reserved until the EXCHANGE durably ends — not until some map
// entry that schedules it is removed. The scheduling maps (pendingPublish, pendingPubRel) are
// removed by metadata dispositions, abandonments and tombstones that prove neither
// completion nor non-transmission, and a charge they released let a second PUBLISH go out at
// Receive Maximum 1 while the client still held the first (Spec5 [4.9]).
//
// So the charge has one owner, this ledger, and exactly two ways to lose it:
//
//   - an ADMISSION reservation (one admitInflightPublish call) is removed only once its ladder
//     has returned and every attempt it submitted is positively settled — Landed, whose
//     exchange entry already carries the charge, or NeverLanded by the create-only abort;
//   - an EXCHANGE entry is removed only by an exact read of that exchange at an ENDED phase,
//     which is absorbing, or by the generation being discarded.
//
// The two kinds live in separate maps and their rules never touch each other: a create's
// allocation nonce IS its lineage, so both entries coexist under one string from the landing
// until the admission settles. Everything else — a hint, a register delete, a map removal, a
// continuation that stopped on absence — at most schedules an observation.
//
// Every field is touched only by the methods in this file, and every method enters through
// forGen: a callback of a generation this object no longer serves changes nothing.

// mqttCustodyAttempt is one SUBMITTED admission attempt, immutable once recorded: the handle
// commitOp froze before the batch was sent, and the lineage THAT attempt wrote. The ladder's
// record is mutable across attempts, so the lineage is copied here.
type mqttCustodyAttempt struct {
	handle *mqttTransitionHandle
	lin    string
	// landed: this attempt is KNOWN to have committed without needing its handle resolved (the
	// successful return, which records no handle). Positive evidence, kept as a landing proof
	// (issue #114).
	landed bool
}

// mqttCustodyAdmission is the reservation of ONE admission.
type mqttCustodyAdmission struct {
	pi uint16
	// ladderDone: the admission returned, so no further attempt will start. The write
	// callback runs synchronously inside the ladder, so an attempt in flight implies this is
	// false — which is why no separate in-flight count exists.
	ladderDone bool
	// landed: some attempt committed, so its exchange entry carries the slot and removing
	// this reservation frees no capacity.
	landed bool
	// lineageEnded: an ENDED observation was accepted for a lineage one of this admission's
	// attempts carries. The admission still reserves its identifier until it settles, but it
	// no longer stands for a live obligation, so it licenses no projection (holdsAdmission).
	lineageEnded bool
	// scopeRetired: some attempt was dropped because its scope retired, which says nothing about
	// whether it committed. Sticky: such an admission is never proven never-landed.
	scopeRetired bool
	unsettled    []mqttCustodyAttempt
	// committed keeps every attempt that settled LANDED, handle and lineage: the LANDING PROOF an
	// admission continuity record carries past this reservation's removal (issue #114, 3.6), so an
	// absence it reads later can be told apart from an admission that never landed.
	committed    []mqttCustodyAttempt
	lastObserved uint64
}

// mqttCustodyExchange is an admitted exchange's custody.
type mqttCustodyExchange struct {
	pi           uint16
	pendingDrain bool
	lastObserved uint64
	// observedAt is the tick at which the last applied LIVE observation began, so an older
	// read cannot regress pendingDrain. Removal is never gated by it: ended phases absorb.
	observedAt uint64
	// chargeReleased: the exchange's delivery was ABANDONED (DeliveryAbandoned). Its Receive
	// Maximum charge is gone (Spec5 §4.9: the quota is connection-local) while its identifier
	// is still held — the two projections split here. Monotone: set by observing the phase
	// and never cleared, so a stale Publish read or census cannot recharge it.
	chargeReleased bool
}

// mqttCustodyLedger is one generation's custody.
type mqttCustodyLedger struct {
	ledgerGen      string
	heldAdmissions map[string]*mqttCustodyAdmission // by allocation nonce
	heldExchanges  map[string]*mqttCustodyExchange  // by exchange lineage
	// uncertain holds SUBJECTS read unreadable: an exchange subject, or — from the inventory
	// traversal, when the duty entry itself would not read — a duty subject.
	// Each holds a charge and withholds all allocation (its identifier is unknown) until an
	// individual re-read decodes it or the generation is discarded. Kept BY SUBJECT: a count
	// recomputed by the next census would forget a subject that disappears from it, and an
	// absence is not evidence of a discharge.
	uncertainSubjects map[string]uint64
	// heldPIs indexes the identifiers held by admissions and exchanges; chargedPIs those whose
	// holder still carries a Receive Maximum charge (every holder but an abandoned exchange).
	heldPIs    map[uint16]int
	chargedPIs map[uint16]int
	// reconstructionIncomplete: the reconstruction of a resumed generation is not (yet) whole.
	reconstructionIncomplete bool
	observeTick              uint64
	// released collects the LINEAGES whose exchange entry an accepted ended observation removed,
	// until the session drains it in the same critical section (acceptExchangeObservationLocked).
	// A lineage is reported whether or not a charge went with it: an abandoned exchange's charge
	// was released long before its ending, and its pending projection must still go (issue #107 7b).
	released []string
	// resumeApplies counts the resumes in flight; while one is, endedDuringResume remembers every
	// lineage an accepted ENDED observation reached, so a resume that captured the register
	// before the ending can never seed a provisional holder for it after the release (consult
	// 93's veto). Emptied when the last resume ends, so it never outlives the window it guards.
	resumeApplies     int
	endedDuringResume map[string]struct{}
	// endedLineages is every lineage this generation's ledger accepted an ENDED observation of
	// (issue #90 WP2, the ended-lineage veto N1): an AckRoute is never installed for one of them.
	//
	// Each lineage records the identifier its exchange held: the veto's exit (issue #114,
	// pruneEndedLineagesStep) reads that register subject to prove no later resume can capture a
	// register naming the lineage.
	endedLineages map[string]uint16
	// lastHeavyAt is when the census last ran, and censusWanted that one is owed: the census is
	// the dispatcher's one heavy operation and runs at most once per cap interval across every
	// trigger (issue #99 WP4).
	lastHeavyAt  time.Time
	censusWanted bool

	// holderEpoch counts the exchange holders this ledger has ever CREATED. ensureExchangeLocked
	// is the only place a holder appears — landing, adoption by reconstruction or observation,
	// and the provisional seed all reach it — so an unchanged epoch proves no lineage became a
	// holder in between, which is what an allocation's fence compares (sess.mu serializes both).
	holderEpoch uint64
}

func newMQTTCustodyLedger(gen string) *mqttCustodyLedger {
	return &mqttCustodyLedger{
		ledgerGen:         gen,
		heldAdmissions:    make(map[string]*mqttCustodyAdmission),
		heldExchanges:     make(map[string]*mqttCustodyExchange),
		uncertainSubjects: make(map[string]uint64),
		heldPIs:           make(map[uint16]int),
		chargedPIs:        make(map[uint16]int),
	}
}

// forGen is the ledger's ONE generation guard. Every method that acts on the ledger for a
// caller enters through it, so a late callback of a discarded generation cannot charge,
// release or observe anything in its successor's ledger.
func (l *mqttCustodyLedger) forGen(gen string) bool {
	return l != nil && gen != _EMPTY_ && l.ledgerGen == gen
}

// holdPI records a new charged holder of the identifier.
func (l *mqttCustodyLedger) holdPI(pi uint16) {
	if pi != 0 {
		l.heldPIs[pi]++
		l.chargedPIs[pi]++
	}
}

// dropPI removes a holder of the identifier; charged says whether it still carried a charge.
func (l *mqttCustodyLedger) dropPI(pi uint16, charged bool) {
	if pi == 0 {
		return
	}
	mqttCustodyDecrement(l.heldPIs, pi)
	if charged {
		mqttCustodyDecrement(l.chargedPIs, pi)
	}
}

func mqttCustodyDecrement(m map[uint16]int, pi uint16) {
	if n := m[pi]; n <= 1 {
		delete(m, pi)
	} else {
		m[pi] = n - 1
	}
}

// releaseCharge marks an exchange's charge released while its identifier stays held.
func (l *mqttCustodyLedger) releaseCharge(e *mqttCustodyExchange) bool {
	if e.chargeReleased {
		return false
	}
	e.chargeReleased = true
	if e.pi != 0 {
		mqttCustodyDecrement(l.chargedPIs, e.pi)
	}
	return true
}

func (l *mqttCustodyLedger) nextTick() uint64 {
	l.observeTick++
	return l.observeTick
}

// ---------------------------------------------------------------------------
// Admission reservations
// ---------------------------------------------------------------------------

// openAdmission creates the reservation of one admission. It reports false when the
// generation is not this ledger's or the reservation already exists.
func (l *mqttCustodyLedger) openAdmission(gen, nonce string, pi uint16) bool {
	if !l.forGen(gen) || nonce == _EMPTY_ {
		return false
	}
	if _, ok := l.heldAdmissions[nonce]; ok {
		return false
	}
	l.heldAdmissions[nonce] = &mqttCustodyAdmission{pi: pi, lastObserved: l.nextTick()}
	l.holdPI(pi)
	return true
}

// recordAttempt adds a submitted attempt to its admission's unsettled set.
func (l *mqttCustodyLedger) recordAttempt(gen, nonce string, a mqttCustodyAttempt) {
	if !l.forGen(gen) || a.handle == nil {
		return
	}
	if adm := l.heldAdmissions[nonce]; adm != nil {
		adm.unsettled = append(adm.unsettled, a)
	}
}

// attemptLanded records that the admission's attempt committed: the exchange of the lineage
// it wrote is charged FIRST, in the same critical section that drops the handle, so the slot
// is never uncounted. A nil handle names a successful return, which recorded nothing.
func (l *mqttCustodyLedger) attemptLanded(gen, nonce string, h *mqttTransitionHandle, lin string) {
	if !l.forGen(gen) {
		return
	}
	adm := l.heldAdmissions[nonce]
	if adm == nil {
		return
	}
	l.ensureExchangeLocked(lin, adm.pi)
	adm.landed = true
	// A nil handle is the successful return: the commit is known positively, so it is kept as a
	// proof that needs no resolution.
	adm.committed = append(adm.committed, mqttCustodyAttempt{handle: h, lin: lin, landed: h == nil})
	l.dropAttempt(adm, h)
	l.tryRemoveAdmission(nonce)
}

// attemptNeverLanded records that the attempt positively never committed. It drops that
// attempt only; it never touches an exchange entry, whatever lineage the attempt wrote.
func (l *mqttCustodyLedger) attemptNeverLanded(gen, nonce string, h *mqttTransitionHandle) mqttAdmissionRemoval {
	if !l.forGen(gen) {
		return mqttAdmissionRemoval{}
	}
	adm := l.heldAdmissions[nonce]
	if adm == nil {
		return mqttAdmissionRemoval{}
	}
	l.dropAttempt(adm, h)
	return l.tryRemoveAdmission(nonce)
}

// attemptRetired records that the attempt's scope retired (mqttTransitionRetired): it drops that
// attempt and may end the reservation, and it is never a release that re-offers anything. The
// generation guard makes it a no-op once the ledger serves a successor.
func (l *mqttCustodyLedger) attemptRetired(gen, nonce string, h *mqttTransitionHandle) {
	if !l.forGen(gen) {
		return
	}
	if adm := l.heldAdmissions[nonce]; adm != nil {
		adm.scopeRetired = true
		l.dropAttempt(adm, h)
		l.tryRemoveAdmission(nonce)
	}
}

// finishAdmission marks the admission's ladder returned and removes the reservation when
// nothing it submitted is still unsettled. Deferred on every return of admitInflightPublish.
func (l *mqttCustodyLedger) finishAdmission(gen, nonce string) mqttAdmissionRemoval {
	if !l.forGen(gen) {
		return mqttAdmissionRemoval{}
	}
	adm := l.heldAdmissions[nonce]
	if adm == nil {
		return mqttAdmissionRemoval{}
	}
	adm.ladderDone = true
	return l.tryRemoveAdmission(nonce)
}

func (l *mqttCustodyLedger) dropAttempt(adm *mqttCustodyAdmission, h *mqttTransitionHandle) {
	if h == nil {
		return
	}
	for i, a := range adm.unsettled {
		if a.handle == h {
			adm.unsettled = append(adm.unsettled[:i], adm.unsettled[i+1:]...)
			return
		}
	}
}

// mqttAdmissionRemoval is what a ledger call that may remove an admission's reservation reports.
// The zero value is a call that removed nothing.
type mqttAdmissionRemoval struct {
	// freed: the removal freed capacity. Not when an attempt landed, whose exchange entry still
	// holds the slot.
	freed bool
	// neverLanded: NO REGISTER OF THIS ALLOCATION EXISTS OR EVER WILL. The ladder returned, so no
	// attempt will start, and every attempt it submitted (possibly none) positively never landed.
	// The removal is the only point where that is whole: an abandonment inside the ladder cannot
	// see an attempt the reconciler settles later, and once the reservation is gone its absence
	// proves nothing.
	neverLanded bool
}

// tryRemoveAdmission applies the admission removal rule: the ladder returned and nothing it
// submitted is unsettled. Every submitted attempt is then Landed (and its exchange carries
// the charge), positively NeverLanded, or of a retired scope, so the admission's own charge is no
// longer needed.
func (l *mqttCustodyLedger) tryRemoveAdmission(nonce string) mqttAdmissionRemoval {
	adm := l.heldAdmissions[nonce]
	if adm == nil || !adm.ladderDone || len(adm.unsettled) != 0 {
		return mqttAdmissionRemoval{}
	}
	delete(l.heldAdmissions, nonce)
	l.dropPI(adm.pi, true)
	_, exchange := l.heldExchanges[nonce] // a create's allocation nonce is its lineage
	return mqttAdmissionRemoval{
		freed:       !adm.landed,
		neverLanded: !adm.landed && !adm.scopeRetired && !exchange,
	}
}

// admissionLadderLive reports whether an admission of nonce is held whose ladder has NOT returned,
// so that ladder may still start an attempt (issue #121's quiescence proof). Raw membership, deliberately
// not holdsAdmission: a lineage-ended admission still runs its ladder. False for another generation's
// ledger; the caller decides what a generation mismatch means.
func (l *mqttCustodyLedger) admissionLadderLive(gen, nonce string) bool {
	if !l.forGen(gen) {
		return false
	}
	adm := l.heldAdmissions[nonce]
	return adm != nil && !adm.ladderDone
}

// admissionAttempts returns every attempt of the admission that is unsettled or settled LANDED:
// the handles a continuity record keeps as its landing proof (issue #114).
func (l *mqttCustodyLedger) admissionAttempts(gen, nonce string) []mqttCustodyAttempt {
	if !l.forGen(gen) {
		return nil
	}
	adm := l.heldAdmissions[nonce]
	if adm == nil {
		return nil
	}
	out := append([]mqttCustodyAttempt(nil), adm.unsettled...)
	return append(out, adm.committed...)
}

// unsettledAttempts returns the admission's unsettled attempts, for the reconciler.
func (l *mqttCustodyLedger) unsettledAttempts(gen, nonce string) []mqttCustodyAttempt {
	if !l.forGen(gen) {
		return nil
	}
	adm := l.heldAdmissions[nonce]
	if adm == nil {
		return nil
	}
	return append([]mqttCustodyAttempt(nil), adm.unsettled...)
}

// ---------------------------------------------------------------------------
// Exchange custody
// ---------------------------------------------------------------------------

func (l *mqttCustodyLedger) ensureExchangeLocked(lin string, pi uint16) {
	if lin == _EMPTY_ {
		return
	}
	if _, ok := l.heldExchanges[lin]; ok {
		return
	}
	l.heldExchanges[lin] = &mqttCustodyExchange{pi: pi, lastObserved: l.nextTick()}
	l.holdPI(pi)
	l.holderEpoch++
}

// beginObservation stamps an exchange target as observed now and returns the tick the read
// begins at. Every attempt — successful or not — moves the target to the back of the
// fairness order.
func (l *mqttCustodyLedger) beginObservation(gen, lin string) (uint64, bool) {
	if !l.forGen(gen) {
		return 0, false
	}
	x := l.heldExchanges[lin]
	if x == nil {
		return 0, false
	}
	t := l.nextTick()
	x.lastObserved = t
	return t, true
}

// applyExchangeObservation applies an exact read of the exchange of lineage lin, begun at
// tick at, and reports whether a charge was released. x is nil when no readable exchange was
// found, which changes nothing: an admitted exchange that reads absent is not free capacity.
//
// The disposition is mqttCustodyDisposition's:
//
//   - ENDED removes the entry — charge and identifier — whenever the read was taken: ended
//     phases are absorbing and the exchange subject is create-only per lineage;
//   - ABANDONED releases the charge and keeps the identifier (the entry stays), monotonically;
//   - held pending drain, and held (a successful PUBREC keeps the quota, Spec5 [4.9]), hold —
//     and never re-charge an entry whose charge an abandonment already released;
//   - an unsupported phase holds: a record this broker cannot interpret is not free capacity.
func (l *mqttCustodyLedger) applyExchangeObservation(gen, lin string, at uint64, x *mqttOutboundExchange) bool {
	if !l.forGen(gen) || x == nil {
		return false
	}
	e := l.heldExchanges[lin]
	if e == nil {
		return false
	}
	switch d, pending := mqttCustodyDisposition(x); d {
	case mqttCustodyEnded:
		return l.releaseExchange(lin, e)
	case mqttCustodyAbandoned:
		return l.releaseCharge(e)
	default:
		if at < e.observedAt {
			return false
		}
		e.observedAt = at
		e.pendingDrain = pending
		return false
	}
}

// mqttCustodyDisp is what an exchange's phase says about its custody.
type mqttCustodyDisp uint8

const (
	// mqttCustodyHeld: charge and identifier held.
	mqttCustodyHeld mqttCustodyDisp = iota + 1
	// mqttCustodyAbandoned: the charge is released, the identifier held.
	mqttCustodyAbandoned
	// mqttCustodyEnded: both released.
	mqttCustodyEnded
)

// mqttCustodyDisposition reads an exchange's custody from its phase. The charge half is
// mqttExchangeCharge's — the one definition of what a phase says about the charge — and the
// identifier half is mqttExchangePhaseEnded's, which an abandonment deliberately does not
// satisfy. An exchange whose charge cannot be decided holds both.
func mqttCustodyDisposition(x *mqttOutboundExchange) (mqttCustodyDisp, bool) {
	d, err := mqttExchangeCharge(x, false)
	if err != nil {
		return mqttCustodyHeld, false
	}
	if d != mqttChargeReleasable {
		return mqttCustodyHeld, d == mqttChargeHeldPendingDrain
	}
	if mqttExchangePhaseEnded(x.Phase) {
		return mqttCustodyEnded, false
	}
	return mqttCustodyAbandoned, false
}

// releaseExchange removes an exchange entry on an accepted ENDED observation — charge and
// identifier — and reports its lineage for the session to drop the pending projections that
// continue it. It reports whether a charge went with it.
func (l *mqttCustodyLedger) releaseExchange(lin string, e *mqttCustodyExchange) bool {
	l.noteEnded(lin, e.pi)
	l.endAdmissionsFor(lin)
	delete(l.heldExchanges, lin)
	l.dropPI(e.pi, !e.chargeReleased)
	l.released = append(l.released, lin)
	return !e.chargeReleased
}

// releaseReclaimed releases lin on a RECLAIMED absence (issue #114): exactly what an accepted ENDED
// observation of it would release, the holder and any admission whose attempt carries it.
func (l *mqttCustodyLedger) releaseReclaimed(gen, lin string) bool {
	if !l.forGen(gen) || lin == _EMPTY_ {
		return false
	}
	if e := l.heldExchanges[lin]; e != nil {
		return l.releaseExchange(lin, e)
	}
	if l.endAdmissionsFor(lin) {
		l.released = append(l.released, lin)
	}
	return false
}

// drainReleased returns and clears the lineages released since the last drain.
func (l *mqttCustodyLedger) drainReleased() []string {
	if l == nil || len(l.released) == 0 {
		return nil
	}
	out := l.released
	l.released = nil
	return out
}

// adoptReadExchange installs what a census or an uncertain re-read found: a held exchange is
// charged, an abandoned one holds its identifier only. An ENDED one adds nothing — and RELEASES
// an entry that already holds it (issue #107 7b): ended phases are absorbing and the exchange subject
// is create-only per lineage, so an ended read is as final from a census as from an observation.
// An entry whose charge was already released is never recharged.
func (l *mqttCustodyLedger) adoptReadExchange(x *mqttOutboundExchange) mqttCustodyDisp {
	d, pending := mqttCustodyDisposition(x)
	if d == mqttCustodyEnded {
		l.noteEnded(x.Nonce, x.PI)
		if e := l.heldExchanges[x.Nonce]; e != nil {
			l.releaseExchange(x.Nonce, e)
		} else if l.endAdmissionsFor(x.Nonce) {
			// No exchange holder, but an admission whose attempt carries this lineage licensed
			// a projection (holdsAdmission): the ending revokes that projection too, so the
			// lineage is reported released like any holder's.
			l.released = append(l.released, x.Nonce)
		}
		return d
	}
	l.ensureExchangeLocked(x.Nonce, x.PI)
	e := l.heldExchanges[x.Nonce]
	if e == nil {
		return d
	}
	if d == mqttCustodyAbandoned {
		l.releaseCharge(e)
	} else if !e.chargeReleased {
		e.pendingDrain = pending
	}
	return d
}

// noteEnded records an accepted ENDED observation of lin: always in the generation's
// ended-lineage set (issue #90's veto, N1), and additionally while a resume is in flight.
func (l *mqttCustodyLedger) noteEnded(lin string, pi uint16) {
	if lin == _EMPTY_ {
		return
	}
	// THE ENDED-LINEAGE VETO (issue #90 WP2, N1). Ended phases are absorbing and an exchange subject
	// is create-only per lineage, so an ended lineage can never serve again: an AckRoute install
	// for it is refused. One lineage string per ended exchange for the generation's life — the
	// lineages whose register still stands or that this object still projects (issue #114: the floor
	// unit prunes the rest) — replaced with the ledger.
	if l.endedLineages == nil {
		l.endedLineages = make(map[string]uint16)
	}
	l.endedLineages[lin] = pi
	if l.resumeApplies == 0 {
		return
	}
	if l.endedDuringResume == nil {
		l.endedDuringResume = make(map[string]struct{})
	}
	l.endedDuringResume[lin] = struct{}{}
}

// lineageEnded reports whether this generation's ledger has accepted an ENDED observation of lin.
func (l *mqttCustodyLedger) lineageEnded(gen, lin string) bool {
	if !l.forGen(gen) || lin == _EMPTY_ {
		return false
	}
	_, ended := l.endedLineages[lin]
	return ended
}

// beginResume opens the veto window for one resume; endResume closes it.
func (l *mqttCustodyLedger) beginResume() {
	if l != nil {
		l.resumeApplies++
	}
}

func (l *mqttCustodyLedger) endResume() {
	if l == nil || l.resumeApplies == 0 {
		return
	}
	l.resumeApplies--
	if l.resumeApplies == 0 {
		l.endedDuringResume = nil
	}
}

// seedProvisionalExchange holds lin on pi, charged, for a resume that captured a validated
// admitted register while the inventory could not decide lin's membership (consult 93). The
// holder makes lin an exact observation target, so its resolution drives it like any other: a
// live read adopts it without a second charge, an ended read releases it and its projections.
// Refused for an ending this resume window already accepted. Reports whether lin is held.
func (l *mqttCustodyLedger) seedProvisionalExchange(gen, lin string, pi uint16) bool {
	if !l.forGen(gen) || lin == _EMPTY_ || pi == 0 {
		return false
	}
	if _, ended := l.endedDuringResume[lin]; ended {
		return false
	}
	l.ensureExchangeLocked(lin, pi)
	return true
}

// ---------------------------------------------------------------------------
// Reconstruction and uncertainty
// ---------------------------------------------------------------------------

// beginReconstruction marks the ledger incomplete until a whole census is merged.
func (l *mqttCustodyLedger) beginReconstruction(gen string) {
	if l.forGen(gen) {
		l.reconstructionIncomplete = true
	}
}

// mergeCensus merges a census of the generation's exchanges: every exchange at a non-ended
// phase is charged, an ended one releases any entry holding it (adoptReadExchange), and every
// vanished or unreadable subject becomes uncertain. A merge racing a live release at worst
// re-adds an entry the next observation removes again. whole reports whether the census may
// clear incompleteness.
func (l *mqttCustodyLedger) mergeCensus(gen string, live []*mqttOutboundExchange, uncertain []string, whole bool) {
	if !l.forGen(gen) {
		return
	}
	for _, x := range live {
		if x != nil {
			l.adoptReadExchange(x)
		}
	}
	for _, s := range uncertain {
		if _, ok := l.uncertainSubjects[s]; !ok {
			l.uncertainSubjects[s] = l.nextTick()
		}
	}
	if whole {
		l.reconstructionIncomplete = false
	}
}

// failReconstruction leaves the ledger incomplete: capacity and allocation withhold.
func (l *mqttCustodyLedger) failReconstruction(gen string) {
	if l.forGen(gen) {
		l.reconstructionIncomplete = true
	}
}

// subjectUncertain reports whether subject is uncertain in gen's ledger.
func (l *mqttCustodyLedger) subjectUncertain(gen, subject string) bool {
	if !l.forGen(gen) {
		return false
	}
	_, ok := l.uncertainSubjects[subject]
	return ok
}

// beginUncertainRead stamps an uncertain subject as observed now.
func (l *mqttCustodyLedger) beginUncertainRead(gen, subject string) bool {
	if !l.forGen(gen) {
		return false
	}
	if _, ok := l.uncertainSubjects[subject]; !ok {
		return false
	}
	l.uncertainSubjects[subject] = l.nextTick()
	return true
}

// resolveUncertain applies an individual re-read of an uncertain subject that DECODED to an
// exchange: an ended exchange drops the uncertainty (and releases any entry holding it); a live
// one is converted to an exchange entry in the same section. A re-read that did not decode
// leaves it uncertain.
func (l *mqttCustodyLedger) resolveUncertain(gen, subject string, x *mqttOutboundExchange) bool {
	if !l.forGen(gen) || x == nil {
		return false
	}
	if _, ok := l.uncertainSubjects[subject]; !ok {
		return false
	}
	d := l.adoptReadExchange(x)
	delete(l.uncertainSubjects, subject)
	return d != mqttCustodyHeld
}

// convertUncertain moves a DUTY subject's uncertainty onto the subject of the exchange the duty
// was re-read to name, in one step, so the charge it holds is never uncounted in between.
func (l *mqttCustodyLedger) convertUncertain(gen, from, to string) {
	if !l.forGen(gen) {
		return
	}
	if _, ok := l.uncertainSubjects[from]; !ok {
		return
	}
	delete(l.uncertainSubjects, from)
	if _, ok := l.uncertainSubjects[to]; !ok {
		l.uncertainSubjects[to] = l.nextTick()
	}
}

// dischargeUncertain drops the custody uncertainty of a DUTY subject whose re-read decoded to a
// resource duty (provision or cleanup): a resource carries no Receive Maximum charge and no
// identifier, so it never held custody. It declares nothing about the resource's work, which
// the inventory still records exactly as it stands.
func (l *mqttCustodyLedger) dischargeUncertain(gen, subject string) bool {
	if !l.forGen(gen) {
		return false
	}
	if _, ok := l.uncertainSubjects[subject]; !ok {
		return false
	}
	delete(l.uncertainSubjects, subject)
	return true
}

// dischargeRetiredDutyUncertainty drops every uncertain DUTY subject of generation gen whose
// ordinal lies below floor: a complete census read past it (issue #114). Exchange subjects and duty
// subjects at or above the floor are untouched.
func (l *mqttCustodyLedger) dischargeRetiredDutyUncertainty(gen, idHash string, floor uint64) {
	if !l.forGen(gen) {
		return
	}
	for subject := range l.uncertainSubjects {
		dgen, ord, err := mqttParseDutySubject(subject, idHash)
		if err == nil && dgen == gen && ord < floor {
			delete(l.uncertainSubjects, subject)
		}
	}
}

// ---------------------------------------------------------------------------
// What the capacity and allocation gates read
// ---------------------------------------------------------------------------

// charges is the ledger's Receive Maximum occupancy.
func (l *mqttCustodyLedger) charges() int {
	if l == nil {
		return 0
	}
	n := len(l.heldAdmissions) + len(l.uncertainSubjects)
	for _, e := range l.heldExchanges {
		if !e.chargeReleased {
			n++
		}
	}
	return n
}

// withholdsNew reports that no NEW work may be admitted: the reconstruction is incomplete.
func (l *mqttCustodyLedger) withholdsNew() bool {
	return l != nil && l.reconstructionIncomplete
}

// withholdsAllocation reports that no identifier may be allocated: the reconstruction is
// incomplete, or some exchange's identifier is unknown.
func (l *mqttCustodyLedger) withholdsAllocation() bool {
	return l != nil && (l.reconstructionIncomplete || len(l.uncertainSubjects) > 0)
}

// holdsCustody reports whether any admission or exchange is held: some identifier is still in
// custody, so a re-observation may yet release it.
func (l *mqttCustodyLedger) holdsCustody() bool {
	return l != nil && (len(l.heldAdmissions) > 0 || len(l.heldExchanges) > 0)
}

// holdsPI reports whether an admission or an exchange holds the identifier.
func (l *mqttCustodyLedger) holdsPI(pi uint16) bool {
	return l != nil && l.heldPIs[pi] > 0
}

// chargesPI reports whether a holder of the identifier still carries a Receive Maximum charge.
func (l *mqttCustodyLedger) chargesPI(pi uint16) bool {
	return l != nil && l.chargedPIs[pi] > 0
}

// countsEntry reports whether the ledger carries the charge of a custody scheduling entry:
// by its exchange lineage, or — before its admission settled — by its allocation nonce.
func (l *mqttCustodyLedger) countsEntry(p *mqttPending) bool {
	if l == nil || p == nil {
		return false
	}
	if p.ev.lin != _EMPTY_ {
		if e, ok := l.heldExchanges[p.ev.lin]; ok && !e.chargeReleased {
			return true
		}
	}
	if p.regNonce != _EMPTY_ {
		if _, ok := l.heldAdmissions[p.regNonce]; ok {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Re-observation targets
// ---------------------------------------------------------------------------

type mqttCustodyTargetKind uint8

const (
	mqttCustodyTargetExchange mqttCustodyTargetKind = iota + 1
	mqttCustodyTargetAdmission
	mqttCustodyTargetUncertain
)

// mqttCustodyTarget is one thing a re-observation pass can settle.
type mqttCustodyTarget struct {
	kind mqttCustodyTargetKind
	key  string // lineage, allocation nonce, or subject
	at   uint64
}

// targets returns up to budget targets in ascending lastObserved order: exchange entries,
// admissions with unsettled attempts, and uncertain subjects. Every attempt restamps its
// target, so a target that stays live or errors moves to the back and every target is reached
// within ceil(n/budget) passes.
func (l *mqttCustodyLedger) targets(gen string, budget int) []mqttCustodyTarget {
	if !l.forGen(gen) || budget <= 0 {
		return nil
	}
	all := make([]mqttCustodyTarget, 0, len(l.heldExchanges)+len(l.heldAdmissions)+len(l.uncertainSubjects))
	for lin, x := range l.heldExchanges {
		all = append(all, mqttCustodyTarget{mqttCustodyTargetExchange, lin, x.lastObserved})
	}
	for n, a := range l.heldAdmissions {
		if len(a.unsettled) > 0 {
			all = append(all, mqttCustodyTarget{mqttCustodyTargetAdmission, n, a.lastObserved})
		}
	}
	for s, t := range l.uncertainSubjects {
		all = append(all, mqttCustodyTarget{mqttCustodyTargetUncertain, s, t})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].at != all[j].at {
			return all[i].at < all[j].at
		}
		return strings.Compare(all[i].key, all[j].key) < 0
	})
	if len(all) > budget {
		all = all[:budget]
	}
	return all
}

// touchAdmission restamps an admission target.
func (l *mqttCustodyLedger) touchAdmission(gen, nonce string) {
	if !l.forGen(gen) {
		return
	}
	if a := l.heldAdmissions[nonce]; a != nil {
		a.lastObserved = l.nextTick()
	}
}

// holdsAdmission reports whether the admission of allocation nonce is still held: its attempts
// are not all settled, so an attempt that LANDED behind a lost response has not yet been adopted
// as the exchange it carries.
func (l *mqttCustodyLedger) holdsAdmission(gen, nonce string) bool {
	if !l.forGen(gen) || nonce == _EMPTY_ {
		return false
	}
	adm, ok := l.heldAdmissions[nonce]
	return ok && !adm.lineageEnded
}

// admissionMayHaveLanded reports whether the held admission of allocation nonce has an attempt
// that LANDED or is still UNSETTLED (issue #99 WP5): what an abandonment inside the ladder must not
// forget. Every attempt settled never-landed answers false.
func (l *mqttCustodyLedger) admissionMayHaveLanded(gen, nonce string) bool {
	if !l.forGen(gen) || nonce == _EMPTY_ {
		return false
	}
	adm := l.heldAdmissions[nonce]
	return adm != nil && (adm.landed || len(adm.unsettled) > 0)
}

// admissionHeld reports whether allocation nonce's admission is still held in any state, for
// the continuity record's "settle the attempt first" step.
func (l *mqttCustodyLedger) admissionHeld(gen, nonce string) bool {
	if !l.forGen(gen) || nonce == _EMPTY_ {
		return false
	}
	_, ok := l.heldAdmissions[nonce]
	return ok
}

// endAdmissionsFor marks every held admission whose attempts carry lin as standing for an ENDED
// obligation: an accepted ending of a lineage the ledger does not yet hold as an exchange (its
// attempt landed behind a lost response) must not license a late confirmation's projection.
func (l *mqttCustodyLedger) endAdmissionsFor(lin string) bool {
	if lin == _EMPTY_ {
		return false
	}
	ended := false
	for _, adm := range l.heldAdmissions {
		for _, a := range adm.unsettled {
			if a.lin == lin {
				adm.lineageEnded, ended = true, true
			}
		}
	}
	return ended
}

// hasExchange reports whether the lineage is charged, for the hint path's quick exit.
func (l *mqttCustodyLedger) hasExchange(gen, lin string) bool {
	if !l.forGen(gen) {
		return false
	}
	_, ok := l.heldExchanges[lin]
	return ok
}
