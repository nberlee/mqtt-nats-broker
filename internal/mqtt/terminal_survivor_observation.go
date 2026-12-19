package mqtt

// A stale terminal worker that finds a survivor on its slot leaves a nonce-less exclusion: the
// identifier may not be handed out again until the slot is confirmed absent. When the survivor is
// this session's own successor allocation of that identifier, the exclusion must not also keep the
// successor from sending, or nothing ever removes the register that keeps it from lifting (issue
// #257). The worker records the allocation it read (mqttSlotExclusionBind.observed); this file
// decides what that record permits.

// mqttSurvivorObservation is what a survivor exit records about the record it read on subject in
// place of the allocation whose obligation it discharges (priorNonce): that record's allocation
// nonce, when it names a different allocation on that same identifier; empty (strict) otherwise,
// including a newer transmission of the same allocation and a body whose identifier disagrees with
// the subject. It is the one definition every survivor exit records through.
func mqttSurvivorObservation(obs *mqttInflightRecord, priorNonce, subject string) string {
	if obs == nil || obs.Nonce == _EMPTY_ || obs.Nonce == priorNonce || !mqttInflightRecordMatchesSubject(obs, subject) {
		return _EMPTY_
	}
	return obs.Nonce
}

// pendingRegNonceLocked is the allocation nonce of the session's own PUBLISH (or, with pubRel,
// PUBREL) entry on pi, admitted or not; empty when there is none.
//
// Session lock held on entry.
func (sess *mqttSession) pendingRegNonceLocked(pi uint16, pubRel bool) string {
	m := sess.pendingPublish
	if pubRel {
		m = sess.pendingPubRel
	}
	if e := m[pi]; e != nil {
		return e.regNonce
	}
	return _EMPTY_
}

// mqttTestSurvivorInstallHook runs at every survivor exit after its unlocked read and before it
// takes the session lock to install, so a test can complete and reallocate the survivor's
// identifier inside that gap. It may block. Nil in production.
var mqttTestSurvivorInstallHook = new(mqttKnob[func(pi uint16, subject string)])

func mqttTestBeforeSurvivorInstall(pi uint16, subject string) {
	if h := mqttTestSurvivorInstallHook.Get(); h != nil {
		h(pi, subject)
	}
}

// mqttMintWatch counts the allocations of one identifier while survivor exits watch it: refs is
// the number of exits holding it, mints the allocations bumpPI made of the identifier since the
// watch was created. Only a watched identifier is counted, so a session retains nothing per
// allocation; the watch leaves the map when its last holder releases it.
type mqttMintWatch struct {
	refs  int
	mints uint64
}

// watchMintsLocked takes a reference on pi's watch, creating it at zero. Each survivor exit takes
// one before its first protected read and releases it (releaseMintWatch) on every return, deferred,
// so the watch outlives every snapshot taken under it: a snapshot can never meet a recreated watch
// whose count restarted.
//
// Session lock held on entry.
func (sess *mqttSession) watchMintsLocked(pi uint16) *mqttMintWatch {
	w := sess.mintWatches[pi]
	if w == nil {
		if sess.mintWatches == nil {
			sess.mintWatches = make(map[uint16]*mqttMintWatch, 1)
		}
		w = &mqttMintWatch{}
		sess.mintWatches[pi] = w
	}
	w.refs++
	return w
}

// releaseMintWatch drops one reference on pi's watch w, deleting it at zero and the map with the
// last one. Takes the session lock.
func (sess *mqttSession) releaseMintWatch(pi uint16, w *mqttMintWatch) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if w == nil || sess.mintWatches[pi] != w {
		return
	}
	if w.refs--; w.refs > 0 {
		return
	}
	delete(sess.mintWatches, pi)
	if len(sess.mintWatches) == 0 {
		sess.mintWatches = nil
	}
}

// countMintLocked records an allocation of pi against its watch, if any exit watches it. bumpPI is
// its one caller. Session lock held on entry.
func (sess *mqttSession) countMintLocked(pi uint16) {
	if w := sess.mintWatches[pi]; w != nil {
		w.mints++
	}
}

// mqttSurvivorSnapshot is what a survivor exit takes under the session lock BEFORE its unlocked
// read of the slot, under its own watch of the identifier: the watch's allocation count and the
// identifier's exclusion instance (both monotone while the watch is held, so neither can return
// to a value it had).
type mqttSurvivorSnapshot struct {
	w           *mqttMintWatch
	mints, inst uint64
}

// survivorSnapshotLocked takes pi's snapshot under watch w, which the caller holds. It takes no
// reference. Session lock held on entry.
func (sess *mqttSession) survivorSnapshotLocked(pi uint16, w *mqttMintWatch) mqttSurvivorSnapshot {
	return mqttSurvivorSnapshot{w: w, mints: w.mints, inst: sess.slotExclusionInstLocked(pi)}
}

// survivorSnapshotHoldsLocked reports whether nothing snap guards moved: the same watch is pi's,
// it counted no allocation since snap, and the exclusion instance is unchanged. Read-only.
// Session lock held on entry.
func (sess *mqttSession) survivorSnapshotHoldsLocked(pi uint16, snap mqttSurvivorSnapshot) bool {
	return snap.w != nil && sess.mintWatches[pi] == snap.w && snap.w.mints == snap.mints &&
		sess.slotExclusionInstLocked(pi) == snap.inst
}

// installSurvivorExclusionLocked hands identifier pi's exclusion off over obs, the survivor a
// survivor exit read on subject without the session lock, in place of allocation priorNonce of
// generation gen. It reports false, installing nothing, when that read may no longer be about
// the identifier's current allocation. Between the read and this lock the survivor can complete,
// its register go, and the session allocate pi again; a bind observing the gone allocation would
// then refuse the new one's every send while its register keeps the bind from lifting. So it
// refuses when, since snap was taken before the read, pi was allocated again or its exclusion
// changed (an abandoned admission names its allocation there); when the generation moved or the
// subject is not this session's slot for pi; and when the session's own PUBLISH or PUBREL entry on
// pi, admitted or not, is an allocation other than the one read (an identifier can be freed, and
// allocated again before snap, while a peer-ended predecessor's register still stands). The
// worker's own allocation on pi is not a conflict: while it is tracked no other allocation can
// hold pi. The caller returns not-done, so its retry reads the slot again.
//
// Session lock held on entry; check and install are one critical section.
func (sess *mqttSession) installSurvivorExclusionLocked(pi uint16, subject, gen, priorNonce string,
	obs *mqttInflightRecord, snap mqttSurvivorSnapshot) bool {

	if !sess.survivorSnapshotHoldsLocked(pi, snap) {
		return false
	}
	if gen != sess.gen || subject == _EMPTY_ || subject != sess.inflightSubjectLocked(pi) {
		return false
	}
	read := _EMPTY_
	if obs != nil {
		read = obs.Nonce
	}
	if n := sess.pendingRegNonceLocked(pi, false); n != _EMPTY_ && n != read && n != priorNonce {
		return false
	}
	if n := sess.pendingRegNonceLocked(pi, true); n != _EMPTY_ && n != read && n != priorNonce {
		return false
	}
	sess.excludeIdentifierObservedLocked(pi, subject, _EMPTY_, mqttSurvivorObservation(obs, priorNonce, subject))
	return true
}

// observedExclusionAdmitsLocked reports whether a live hold reserves the identifier ONLY through
// an exclusion that every bind of which observed ack's own allocation on ack's own slot, so ack may
// open a send section through it.
//
// It admits an acting ordinary or retained PUBLISH whose allocation nonce is the one its captured
// slot names; the transmission is still fenced by the durable acquisition on that slot. Any other
// live term (a section, an action, PUBCOMP debt, a retained hold, a terminal hold), a named bind,
// a strict or conflicting bind, a bind on another subject, and every other kind refuse. The
// allocator and the fast path never ask this: they see the full reservation (sendReservedLocked).
//
// Session lock held on entry.
func (sess *mqttSession) observedExclusionAdmitsLocked(h *mqttSendHold, ack *mqttPending) bool {
	if h == nil || ack == nil || (ack.kind != mqttPendingOrdinary && ack.kind != mqttPendingRetained) {
		return false
	}
	if ack.regNonce == _EMPTY_ || ack.slot.nonce != ack.regNonce || ack.slot.name.subject == _EMPTY_ {
		return false
	}
	if h.token != _EMPTY_ || sess.pubCompHeldLocked(h) || sess.retainedHeldLocked(h) ||
		actionHeldLocked(h) || h.terminalOwed != _EMPTY_ || !slotExclusionHeldLocked(h) {
		return false
	}
	for _, b := range h.slotOwed.binds {
		if b.nonce != _EMPTY_ || b.subject != ack.slot.name.subject || b.observed != ack.regNonce {
			return false
		}
	}
	return true
}

// dischargeAbandonedAdmissionOverObservationLocked removes, at the restore of acting allocation
// nonce on subject, the one named restriction its own abandoned admission left beside a stale
// worker's observation of that same allocation, when those two are the identifier's whole
// exclusion. The abandonment named the allocation now restored, so its restriction is that
// allocation's own; the observation stays, with the exclusion object and its instance, and the
// restored allocation then passes it at the opener. Any other set is left exactly as it is.
//
// Session lock held on entry.
func (sess *mqttSession) dischargeAbandonedAdmissionOverObservationLocked(pi uint16, subject, nonce string) {
	h := sess.sendsInFlight[pi]
	if h == nil || h.slotOwed == nil || len(h.slotOwed.binds) != 2 || nonce == _EMPTY_ || subject == _EMPTY_ {
		return
	}
	named, observed := -1, -1
	for i, b := range h.slotOwed.binds {
		switch {
		case b.subject != subject:
			return
		case b.nonce == nonce && b.observed == _EMPTY_:
			named = i
		case b.nonce == _EMPTY_ && b.observed == nonce:
			observed = i
		}
	}
	if named < 0 || observed < 0 {
		return
	}
	h.slotOwed.binds = []mqttSlotExclusionBind{h.slotOwed.binds[observed]}
}
