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

// A DISCARD SETTLES ITS SOURCE ONLY BY ITS OWN LANDED WITHDRAWAL.
//
// A Message Expiry or Maximum Packet Size discard of a proven-unsent, register-backed delivery
// acknowledges its source only once a withdrawal of THAT allocation, attempted for this discard under
// the licence that decided it, has LANDED. The withdrawal is the proof the acknowledgement needs:
// opWithdrawUnsent checks the deciding entitlement against the serving authority and commits beside
// it, on a register with no token and the allocation's unsent marker standing. So a landed attempt
// proves that when it committed the deciding tenure still served, no successor had acquired the
// register, and none had consumed its marker; the exchange is then WithdrawnUnsent, which no
// successor resumes as a delivery. A holder displaced between its decision and its withdrawal is
// refused there and acknowledges nothing: the source re-offers to the connection that serves it.
//
// Nothing else licenses the acknowledgement: not the register's delete (a landed withdrawal whose
// delete fails still acknowledges), not an exchange found already ended, not an absent register,
// not another allocation on the subject. Each of those can be another tenure's or another
// allocation's state, and acknowledging on it would consume a source someone else still serves.
//
// Between the discard's untrack and that conclusion the source is SETTLING: it may not be allocated
// again (one register per source at most), a re-offer leaves only its newer reply here, and a
// withdrawal whose outcome is not yet known is retried by the custody dispatcher's owed withdrawal,
// which carries this settlement and acknowledges the source when it lands. A registerless discard
// (no admission was ever opened, so no register exists or can land) acknowledges at once, as before.

// mqttTestDiscardDecidedHook runs at the start of a discard, after its caller decided it and before
// anything is removed: a test holds a decided discard there while the session is taken over. Nil in
// production.
var mqttTestDiscardDecidedHook = new(mqttKnob[func(sess *mqttSession, pi uint16)])

// mqttDiscardSettlement is one discard's pending source settlement, keyed by its source. Every field
// but reply and attempts is fixed at installation; both of those change only under sess.mu.
type mqttDiscardSettlement struct {
	key mqttDeferredKey
	// gen is the session generation the discard ran in: a settlement of a discarded generation is
	// never completed (the map is dropped with it, and every completion re-checks).
	gen string
	// subject, regGen, nonce, lin and regSeq name the allocation whose withdrawal settles the source.
	subject string
	regGen  string
	nonce   string
	lin     string
	regSeq  uint64
	// ent is the entitlement whose decision the discard was: only a withdrawal under it settles.
	ent mqttOutboundEntitlement
	// reply is the newest acknowledgement subject the source was offered under.
	reply string
	// attempts are this settlement's withdrawal attempts whose landing is not yet known. Each is
	// resolved by its handle before any fresh attempt, so a landing behind a lost response is
	// attributed to this settlement rather than read later as someone else's ending.
	attempts []*mqttTransitionHandle
}

// mqttDiscardVerdict is what the discard's register disposal established for its source.
type mqttDiscardVerdict uint8

// The zero value is UNDECIDED: nothing decisive was recorded, and it is concluded as a retry.
const (
	// mqttDiscardLanded: this settlement's withdrawal landed. STICKY: nothing that follows it (the
	// tombstone re-read, the delete) changes it.
	mqttDiscardLanded mqttDiscardVerdict = iota + 1
	// mqttDiscardConclusive: the allocation's obligation is not this discard's to end any more (a
	// successor acquired it or consumed its marker, another allocation stands, the exchange ended
	// otherwise, the licence no longer serves). The settlement ends without an acknowledgement and
	// the source's next offer is allocated afresh.
	mqttDiscardConclusive
	// mqttDiscardRetry: nothing was concluded (an unreadable read, a moved sequence, an attempt
	// that never landed or whose landing is unknown). The owed withdrawal retries it.
	mqttDiscardRetry
)

// mqttWithdrawSink collects, for a discard's pass through the destruction door, the verdict its
// steps established and the handle of a withdrawal attempt whose landing is unknown. Nil for every
// other caller of the door.
type mqttWithdrawSink struct {
	verdict mqttDiscardVerdict
	handle  *mqttTransitionHandle
	settle  *mqttDiscardSettlement
}

// note records v, except over a landing, which stands.
func (k *mqttWithdrawSink) note(v mqttDiscardVerdict) {
	if k != nil && k.verdict != mqttDiscardLanded {
		k.verdict = v
	}
}

// noteWithdrawal records one withdrawal attempt's result.
func (k *mqttWithdrawSink) noteWithdrawal(r mqttWithdrawResult, h *mqttTransitionHandle) {
	if k == nil {
		return
	}
	switch r {
	case mqttWithdrawLanded:
		k.note(mqttDiscardLanded)
	case mqttWithdrawUnlicensed:
		k.note(mqttDiscardConclusive)
	case mqttWithdrawUnresolved:
		k.note(mqttDiscardRetry)
		if h != nil {
			k.handle = h
		}
	default:
		// NoMarker is classified by the caller's re-read; NoEvidence and NeverLanded retry.
		k.note(mqttDiscardRetry)
	}
}

// mqttDiscardRegisterless reports whether a removed entry never opened an admission, so no register
// exists or can land for it: a fast allocation, or an ordinary one discarded before its admission.
// custody is set under the session lock before any admission write (openAdmissionCustodyLocked).
func mqttDiscardRegisterless(p *mqttPending) bool {
	return p != nil && p.regSeq == 0 && !p.custody && !p.regForeign && !p.markerOpaque
}

// mqttDiscardUndecidable reports an entry whose admission was opened and has not landed: whether a
// register exists is not yet known, so its discard keeps it.
func mqttDiscardUndecidable(p *mqttPending) bool {
	return p != nil && p.regSeq == 0 && p.custody
}

// installDiscardSettlementLocked records the settlement of a register-backed entry the discard has
// just untracked, in the untrack's own critical section, so no offer between the untrack and the
// discard's conclusion can allocate the source again. Nil for an entry with no source or no
// register.
//
// Session lock held on entry.
func (sess *mqttSession) installDiscardSettlementLocked(removed *mqttPending, lic mqttDestroyLicence,
	reply string) *mqttDiscardSettlement {

	if removed == nil || removed.jsDur == _EMPTY_ || removed.sseq == 0 || mqttDiscardRegisterless(removed) {
		return nil
	}
	s := &mqttDiscardSettlement{
		key: mqttDeferredKey{removed.jsDur, removed.sseq}, gen: sess.gen,
		nonce: removed.regNonce, lin: removed.ev.lin, regSeq: removed.regSeq,
		ent: lic.ent, reply: reply,
	}
	if removed.slot.slotOK() {
		s.subject, s.regGen = removed.slot.name.subject, removed.slot.name.gen
	}
	if s.reply == _EMPTY_ {
		s.reply = removed.jsAckSubject
	}
	if sess.discardSettle == nil {
		sess.discardSettle = make(map[mqttDeferredKey]*mqttDiscardSettlement, 1)
	}
	sess.discardSettle[s.key] = s
	return s
}

// discardSettlementCurrentLocked reports whether s is still the settlement standing for its source
// in this generation.
//
// Session lock held on entry.
func (sess *mqttSession) discardSettlementCurrentLocked(s *mqttDiscardSettlement) bool {
	return s != nil && sess.gen == s.gen && sess.discardSettle[s.key] == s
}

// endDiscardSettlementLocked ends s without an acknowledgement, if it is still current.
//
// Session lock held on entry.
func (sess *mqttSession) endDiscardSettlementLocked(s *mqttDiscardSettlement) {
	if sess.discardSettlementCurrentLocked(s) {
		delete(sess.discardSettle, s.key)
	}
}

// settleDiscardLandedLocked ends s by acknowledging its source, if it is still current. The removal
// and the gated submission share this critical section, so a re-offer sees either the settlement or
// the acknowledgement's ackedSources record, never neither.
//
// Session lock held on entry.
func (sess *mqttSession) settleDiscardLandedLocked(s *mqttDiscardSettlement) {
	if !sess.discardSettlementCurrentLocked(s) {
		return
	}
	delete(sess.discardSettle, s.key)
	sess.submitSourceAckLocked(s.reply, nil)
}

// discardSettlementWithholdsLocked is the allocation path's decline: a source whose discard is still
// settling is not allocated again; the offer's reply is kept as the newest, and nothing is
// acknowledged.
//
// Session lock held on entry.
func (sess *mqttSession) discardSettlementWithholdsLocked(jsDur string, sseq uint64, reply string) bool {
	s := sess.discardSettle[mqttDeferredKey{jsDur, sseq}]
	if s == nil {
		return false
	}
	if reply != _EMPTY_ {
		s.reply = reply
	}
	return true
}

// endDiscardSettlement is endDiscardSettlementLocked for a caller not holding the lock.
//
// Session lock NOT held on entry.
func (sess *mqttSession) endDiscardSettlement(s *mqttDiscardSettlement) {
	if s == nil {
		return
	}
	sess.mu.Lock()
	sess.endDiscardSettlementLocked(s)
	sess.mu.Unlock()
}

// concludeDiscard acts on what the discard's register disposal established: acknowledge on this
// settlement's landed withdrawal, end it without one on a conclusive answer, and otherwise hand it
// to an owed withdrawal that carries it. A retry that cannot be owed (no lineage, no licence) ends
// it, so no settlement stands with nothing to conclude it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) concludeDiscard(s *mqttDiscardSettlement, lic mqttDestroyLicence, sink *mqttWithdrawSink) {
	if s == nil || sink == nil {
		return
	}
	switch sink.verdict {
	case mqttDiscardLanded:
		sess.mu.Lock()
		sess.settleDiscardLandedLocked(s)
		sess.mu.Unlock()
		return
	case mqttDiscardConclusive:
		sess.endDiscardSettlement(s)
		return
	}
	if sink.handle != nil {
		sess.mu.Lock()
		if sess.discardSettlementCurrentLocked(s) {
			s.attempts = append(s.attempts, sink.handle)
		}
		sess.mu.Unlock()
	}
	sess.putWithdrawOwed(s.regGen, s.subject, s.nonce, s.lin, s.regSeq, lic, true, s)
	sess.mu.Lock()
	if w := sess.withdrawOwed[s.lin]; s.lin == _EMPTY_ || w == nil || w.settle != s {
		sess.endDiscardSettlementLocked(s)
	}
	sess.mu.Unlock()
}

// noteMarkerGone classifies a withdrawal's no-marker answer by a fresh read of the marker, as the
// owed unit does: positively absent, or present and naming another allocation, is conclusive; an
// unreadable or undecodable marker concludes nothing.
//
// Session lock NOT held on entry.
func (sess *mqttSession) noteMarkerGone(sink *mqttWithdrawSink, subject, nonce string) {
	if sink == nil {
		return
	}
	if sess.jsa == nil {
		sink.note(mqttDiscardRetry)
		return
	}
	load := sess.jsa.loadOccupantMarkerLoad(subject)
	if load.kind == mqttInflightResponseAbsent ||
		(load.kind == mqttInflightResponsePresent && load.decodeErr == nil && load.marker != nil && load.marker.Nonce != nonce) {
		sink.note(mqttDiscardConclusive)
		return
	}
	sink.note(mqttDiscardRetry)
}
