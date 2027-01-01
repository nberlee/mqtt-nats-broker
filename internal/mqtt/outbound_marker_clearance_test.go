//go:build mqtt_fulltests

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
	"sync/atomic"
	"testing"
)

// issue #247: a displaced holder's PUBLISH token ends once its serving successor consumed the
// holder's still-standing unsent marker, and a holder records intent only on its own consumption.
//
// Not parallel: the marker-delete and consumption seams are process-wide.

func testSeqNotFoundErr() *ApiError {
	return &ApiError{Code: 400, ErrCode: uint16(JSSequenceNotFoundErrF), Description: "sequence not found"}
}

func testDeleteFailedErr(cause error) *ApiError {
	return &ApiError{Code: 500, ErrCode: ApiErrors[JSStreamMsgDeleteFailedF].ErrCode, Description: cause.Error()}
}

func testNoStreamErr() *ApiError {
	return &ApiError{Code: 404, ErrCode: uint16(JSStreamNotFoundErr), Description: "stream not found"}
}

// testStrandedHolder is the crash cut issue #247 is about: a shared QoS 1 delivery acquired by a
// connection that never recorded intent (its unsent marker stands beside its token) and never
// drained, and no certificate. The returned section is the holder's.
func testStrandedHolder(t *testing.T, clientID string) (*testRow2PubSection, *mqttInflightRecord, uint64) {
	t.Helper()
	s := testRow2OpenSection(t, clientID, 1)
	s.acquire(t)
	pre, smsg, err := s.e.asm.loadInflightRecord(s.subject)
	if err != nil || smsg == nil || pre == nil || pre.ActionToken == _EMPTY_ {
		t.Fatalf("the fixture needs a standing token: %+v (%v)", pre, err)
	}
	if mk := s.e.asm.loadInflightMarker(mqttMarkerCallerClearance, s.subject).observe(mqttMarkerReloaded, pre.Nonce); mk.outcome != mqttMarkerMatch {
		t.Fatalf("the fixture needs the holder's unsent marker standing: %+v", mk)
	}
	return s, pre, smsg.Sequence
}

// testSuccessorConn is a connection of the same session accepted under the authority's CURRENT
// tenure, with no section of its own: the successor that took the session over.
func testSuccessorConn(t *testing.T, e *testInflightEnv) *client {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.sess.id, e.asm.sessStreamEpoch)
	if al.status != mqttOutboundValid || al.rec == nil {
		t.Fatalf("no serving authority: %+v", al)
	}
	c := e.s.createInternalAccountClient()
	testConnIdentity(t, e, c)
	c.outBind = mqttBindConnection(c.cid)
	tc := &testFrameConn{}
	c.nc, c.rawConn = tc, tc
	c.mqtt = &mqtt{asm: e.asm, sess: e.sess}
	c.setOutboundEntitlement(mqttOutboundEntitlement{Gen: al.rec.Gen, Tenure: al.rec.Tenure})
	return c
}

func testMarkerStands(t *testing.T, e *testInflightEnv, subject, nonce string) bool {
	t.Helper()
	return e.asm.loadInflightMarker(mqttMarkerCallerClearance, subject).observe(mqttMarkerReloaded, nonce).outcome == mqttMarkerMatch
}

func testTokenOf(t *testing.T, e *testInflightEnv, subject string) string {
	t.Helper()
	cur, _, err := e.asm.loadInflightRecord(subject)
	if err != nil || cur == nil {
		t.Fatalf("reading %q: %+v (%v)", subject, cur, err)
	}
	return cur.ActionToken
}

// A takeover's successor ends the stranded token by consuming the marker, and the holder, woken,
// cannot record intent: its consumption is answered Gone, which licenses no write.
func TestSuccessorEndsADisplacedHoldersTokenByItsMarker(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-ends")
	testSupersedeTenure(t, s.e)
	c2 := testSuccessorConn(t, s.e)
	r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject)
	if !r.cleared {
		t.Fatal("the successor did not end the displaced holder's token")
	}
	cur, _, _ := s.e.asm.loadInflightRecord(s.subject)
	if cur == nil || *cur != mqttCertifiedClearanceOf(pre) {
		t.Fatalf("the register is %+v, want exactly the clearance of %+v", cur, pre)
	}
	if testMarkerStands(t, s.e, s.subject, pre.Nonce) {
		t.Fatal("the holder's marker still stands after a cleared token")
	}
	intent := s.e.sess.recordSendIntent(s.e.c, s.pi, s.tok)
	if intent != mqttIntentTaken || intent.licensesWrite() {
		t.Fatalf("the woken holder's intent is %v (licenses write %v), want Taken and no write", intent, intent.licensesWrite())
	}
}

// The resume ends it before the walk classifies the register, which then reads as a
// possibly-attempted exchange with no marker: resent with DUP=1 under its identifier.
func TestResumeEndsADisplacedHoldersToken(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-resume")
	testSupersedeTenure(t, s.e)
	_, sess2, _ := testResumeOnPeer(t, s, "mpc-resume", nil)
	if cur, _, _ := s.e.asm.loadInflightRecord(s.subject); cur == nil || *cur != mqttCertifiedClearanceOf(pre) {
		t.Fatalf("after the resume the register is %+v, want the clearance of %+v", cur, pre)
	}
	sess2.mu.Lock()
	ack := sess2.pendingPublish[s.pi]
	sess2.mu.Unlock()
	if ack == nil || !ack.transmitted || ack.markerSeq != 0 || ack.slot.actionLive {
		t.Fatalf("the successor's entry must be possibly attempted with no marker debt and no live action: %+v", ack)
	}
}

// A holder that recorded intent first may have written: its token is not the successor's to end.
func TestHolderPastIntentKeepsItsToken(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-past-intent")
	if intent := s.e.sess.recordSendIntent(s.e.c, s.pi, s.tok); intent != mqttIntentConfirmed {
		t.Fatalf("the holder's own intent is %v, want Confirmed", intent)
	}
	testSupersedeTenure(t, s.e)
	testResumeOnPeer(t, s, "mpc-past-intent", nil)
	if tok := testTokenOf(t, s.e, s.subject); tok != pre.ActionToken {
		t.Fatalf("a token whose holder passed intent was ended: now %q", tok)
	}
}

// Same tenure: no takeover happened, so the holder may be this incarnation's own live section.
func TestSameTenureLeavesTheToken(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-same")
	c2 := testSuccessorConn(t, s.e) // the authority still serves the holder's own tenure
	if r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject); r.cleared {
		t.Fatal("a same-tenure token was ended")
	}
	if tok := testTokenOf(t, s.e, s.subject); tok != pre.ActionToken || !testMarkerStands(t, s.e, s.subject, pre.Nonce) {
		t.Fatalf("the token (%q) or the marker was touched", tok)
	}
}

// A caller that was itself accepted but has since been displaced is not the serving tenure; nor is
// a connection with no accepted entitlement.
func TestDisplacedOrUnacceptedCallerClearsNothing(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-displaced-caller")
	testSupersedeTenure(t, s.e)
	c2 := testSuccessorConn(t, s.e)
	testSupersedeTenure(t, s.e) // a third tenure now serves
	if r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject); r.cleared {
		t.Fatal("a displaced caller ended the token")
	}
	c3 := s.e.s.createInternalAccountClient() // never accepted: no entitlement at all
	testConnIdentity(t, s.e, c3)
	c3.mqtt = &mqtt{asm: s.e.asm, sess: s.e.sess}
	if _, ok := c3.outboundEntitlement(); ok {
		t.Fatal("fixture: the unaccepted connection carries an entitlement")
	}
	if r := s.e.sess.clearMarkerProvenActionToken(c3, s.subject); r.cleared {
		t.Fatal("a caller with no accepted entitlement ended the token")
	}
	if tok := testTokenOf(t, s.e, s.subject); tok != pre.ActionToken || !testMarkerStands(t, s.e, s.subject, pre.Nonce) {
		t.Fatalf("the token (%q) or the marker was touched", tok)
	}
}

// Every consumption answer but Performed leaves the token standing.
func TestClearanceNeedsItsOwnPerformedConsumption(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		pre  bool // the marker was removed by somebody else first
	}{
		{name: "gone", pre: true},
		{name: "ambiguous", err: errors.New("mqtt test: no response")},
		{name: "refused", err: testNoStreamErr()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, pre, _ := testStrandedHolder(t, "mpc-answer-"+tc.name)
			testSupersedeTenure(t, s.e)
			c2 := testSuccessorConn(t, s.e)
			if tc.pre {
				mk := s.e.asm.loadInflightMarker(mqttMarkerCallerClearance, s.subject)
				if err := s.e.asm.jsa.deleteMsg(mqttSessStreamName, mk.seq, true); err != nil {
					t.Fatalf("removing the marker first: %v", err)
				}
			}
			if tc.err != nil {
				h := func(caller, subject string, seq uint64) error {
					if caller == mqttMarkerCallerClearance {
						return tc.err
					}
					return nil
				}
				mqttTestMarkerDeleteHookV.Store(&h)
				t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })
			}
			if r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject); r.cleared {
				t.Fatalf("a %s consumption ended the token", tc.name)
			}
			if tok := testTokenOf(t, s.e, s.subject); tok != pre.ActionToken {
				t.Fatalf("a %s consumption cleared the token", tc.name)
			}
		})
	}
}

// A PUBLISH token past PUBREC is never a clearance's to end. The fixture is a stored QoS 2 delivery
// answered under its live acquisition, whose marker is deliberately left standing, so the phase
// guard alone refuses it.
func TestPublishTokenPastPubRecIsNotClearedByAMarker(t *testing.T) {
	e := testNewInflightEnv(t, "mpc-pubrec")
	testReadyForRealPubRelDelivery(t, e)
	pi := e.trackStored(t, 2)
	e.sess.mu.Lock()
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	e.sess.mu.Unlock()
	ent, _ := e.c.outboundEntitlement()
	free, fsmsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || free == nil || fsmsg == nil {
		t.Fatalf("the admitted register does not load: %v", err)
	}
	if _, _, err := e.asm.jsa.opAcquireAction(&mqttAcquireActionRequest{
		ID: e.sess.id, Epoch: e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-test-acquire",
		Gen: ent.Gen, Tenure: ent.Tenure, Nonce: free.Lin, Acq: free.Acq + 1, Kind: mqttActionPublish,
		Binding: mqttBindConnection(e.c.cid), Register: free, RegisterSeq: fsmsg.Sequence, Token: mqttNewInflightNonce(),
	}); err != nil {
		t.Fatalf("the PUBLISH acquisition was refused: %v", err)
	}
	held, hsmsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || held == nil || held.ActionToken == _EMPTY_ || !testMarkerStands(t, e, subject, held.Nonce) {
		t.Fatalf("the fixture needs a live token beside its unsent marker: %+v (%v)", held, err)
	}
	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.sess.id, Epoch: e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-test-pubrec",
		Gen: ent.Gen, Nonce: held.Lin, To: mqttExchangePubRecObserved, Acq: held.Acq,
		Register: held, RegisterSeq: hsmsg.Sequence, RelID: mqttNewInflightNonce(),
	}); err != nil {
		t.Fatalf("the PUBREC over the live token was refused: %v", err)
	}
	cur, _, _ := e.asm.loadInflightRecord(subject)
	if cur == nil || cur.State != mqttInflightPubRelReady || cur.ActionToken != held.ActionToken {
		t.Fatalf("the fixture needs the token standing in pubrel_ready: %+v", cur)
	}
	testSupersedeTenure(t, e)
	c2 := testSuccessorConn(t, e)
	if r := e.sess.clearMarkerProvenActionToken(c2, subject); r.cleared {
		t.Fatal("a token past PUBREC was ended by a marker clearance")
	}
}

// The clearance is bound to the token whose marker it consumed: a same-token move is followed, any
// other identity is never rebased onto.
func TestMarkerClearanceIsBoundToTheConsumedToken(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(r *mqttInflightRecord)
		cleared bool
	}{
		{name: "same token moved", mutate: func(*mqttInflightRecord) {}, cleared: true},
		{name: "other token", mutate: func(r *mqttInflightRecord) { r.ActionToken = mqttNewInflightNonce() }},
		{name: "other nonce", mutate: func(r *mqttInflightRecord) { r.Nonce = mqttNewInflightNonce() }},
		{name: "other acquisition", mutate: func(r *mqttInflightRecord) { r.Acq++ }},
		{name: "other lineage", mutate: func(r *mqttInflightRecord) { r.Lin = mqttNewInflightNonce() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, _ := testStrandedHolder(t, "mpc-bound")
			testSupersedeTenure(t, s.e)
			c2 := testSuccessorConn(t, s.e)
			var moved *mqttInflightRecord
			h := func(_ *mqttSession, subject string, _ uint64) bool {
				cur, smsg, err := s.e.asm.jsa.loadInflightRecord(subject)
				if err != nil || cur == nil {
					t.Errorf("reading the register to move it: %v", err)
					return true
				}
				next := *cur
				tc.mutate(&next)
				if _, err := s.e.asm.jsa.storeInflightCAS(subject, smsg.Sequence, &next); err != nil {
					t.Errorf("moving the register: %v", err)
				}
				moved = &next
				return true
			}
			mqttTestMarkerClearanceConsumedHook.Set(h)
			t.Cleanup(func() { mqttTestMarkerClearanceConsumedHook.Set(nil) })
			r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject)
			if r.cleared != tc.cleared {
				t.Fatalf("cleared = %v, want %v", r.cleared, tc.cleared)
			}
			cur, _, _ := s.e.asm.loadInflightRecord(s.subject)
			switch {
			case tc.cleared && (cur == nil || *cur != mqttCertifiedClearanceOf(moved)):
				t.Fatalf("the followed clearance is %+v, want the clearance of %+v", cur, moved)
			case !tc.cleared && (cur == nil || *cur != *moved):
				t.Fatalf("a register of another identity was rewritten: %+v, want %+v", cur, moved)
			}
		})
	}
}

// A clearance whose CAS answer is lost is recognized by the register it left.
func TestMarkerClearanceAdoptsALostResponse(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-lost")
	testSupersedeTenure(t, s.e)
	c2 := testSuccessorConn(t, s.e)
	var lose atomic.Bool
	lose.Store(true)
	s.e.asm.mu.Lock()
	s.e.asm.testInflightStore = func(subject string, expect uint64, r *mqttInflightRecord) (uint64, error) {
		seq, err := s.e.asm.jsa.storeInflightCAS(subject, expect, r)
		if err == nil && r.ActionToken == _EMPTY_ && lose.CompareAndSwap(true, false) {
			return 0, errors.New("mqtt test: the clearance's answer was lost")
		}
		return seq, err
	}
	s.e.asm.mu.Unlock()
	r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject)
	if !r.cleared || lose.Load() {
		t.Fatalf("the landed clearance with a lost answer was not adopted (cleared %v, lost %v)", r.cleared, !lose.Load())
	}
	if cur, _, _ := s.e.asm.loadInflightRecord(s.subject); cur == nil || *cur != mqttCertifiedClearanceOf(pre) {
		t.Fatalf("the register is %+v", cur)
	}
}

// A successor that consumed the marker and stopped before its clearance (a crash) leaves the token
// beside no marker; no later resume ends it by the marker's absence.
func TestConsumedMarkerWithoutClearanceStaysReserved(t *testing.T) {
	s, pre, _ := testStrandedHolder(t, "mpc-crash")
	testSupersedeTenure(t, s.e)
	c2 := testSuccessorConn(t, s.e)
	mqttTestMarkerClearanceConsumedHook.Set(func(*mqttSession, string, uint64) bool { return false })
	if r := s.e.sess.clearMarkerProvenActionToken(c2, s.subject); r.cleared {
		t.Fatal("the interrupted clearance reported cleared")
	}
	mqttTestMarkerClearanceConsumedHook.Set(nil)
	if testMarkerStands(t, s.e, s.subject, pre.Nonce) {
		t.Fatal("the fixture needs the marker consumed")
	}
	testResumeOnPeer(t, s, "mpc-crash", nil)
	if tok := testTokenOf(t, s.e, s.subject); tok != pre.ActionToken {
		t.Fatalf("a token beside an absent marker was ended by the absence: now %q", tok)
	}
}

// The resume clears serially: while one register's clearance is being submitted, the next stranded
// register's marker has not been consumed.
func TestResumeClearsOneRegisterAtATime(t *testing.T) {
	s, pre1, _ := testStrandedHolder(t, "mpc-serial")
	e := s.e
	pi2 := e.track(t, testSharedSrcDur, testSharedSrcSeq+1, 1)
	subject2 := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi2)
	e.sess.mu.Lock()
	tok2, ok := e.sess.beginSendLocked(e.c, pi2, testSharedSrcDur, testSharedSrcSeq+1)
	e.sess.mu.Unlock()
	if !ok || !e.sess.acquirePublishAction(e.c, pi2, &tok2) {
		t.Fatal("the fixture's second delivery did not acquire")
	}
	pre2, _, _ := e.asm.loadInflightRecord(subject2)
	testSupersedeTenure(t, e)
	var calls atomic.Int32
	var violated atomic.Bool
	mqttTestMarkerClearanceConsumedHook.Set(func(_ *mqttSession, subject string, _ uint64) bool {
		if calls.Add(1) == 1 {
			other, nonce := subject2, pre2.Nonce
			if subject == subject2 {
				other, nonce = s.subject, pre1.Nonce
			}
			if !testMarkerStands(t, e, other, nonce) {
				violated.Store(true)
			}
		}
		return true
	})
	t.Cleanup(func() { mqttTestMarkerClearanceConsumedHook.Set(nil) })
	testResumeOnPeer(t, s, "mpc-serial", nil)
	if calls.Load() != 2 {
		t.Fatalf("the resume consumed %d markers, want both", calls.Load())
	}
	if violated.Load() {
		t.Fatal("the second register's marker was consumed before the first clearance was submitted")
	}
}

// An acquisition that meets the stranded token ends it and refreshes its own section: the marker it
// would have consumed as intent is gone by our own consumption, so it records none and carries DUP.
func TestAcquisitionRefreshesItsSectionAfterAMarkerClearance(t *testing.T) {
	for _, tc := range []struct {
		name string
		debt bool // the resident entry is the resume's shape: possibly attempted, marker kept as debt
	}{
		{name: "captured DUP=0"},
		{name: "marker debt", debt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, pre, _ := testStrandedHolder(t, "mpc-acquire")
			e := s.e
			testSupersedeTenure(t, e)
			c3 := testSuccessorConn(t, e)
			e.sess.mu.Lock()
			e.sess.c = c3
			ack := e.sess.pendingPublish[s.pi]
			if ack == nil || ack.markerSeq == 0 {
				e.sess.mu.Unlock()
				t.Fatalf("the fixture's entry needs its marker: %+v", ack)
			}
			markerSeq := ack.markerSeq
			ack.transmitted = tc.debt
			ack.sendNonce = _EMPTY_
			ack.sendSettle = mqttSendSettle{}
			delete(e.sess.sendsInFlight, s.pi)
			tok, ok := e.sess.beginSendLocked(c3, s.pi, testSharedSrcDur, testSharedSrcSeq)
			e.sess.mu.Unlock()
			if !ok || tok.markerSeq != markerSeq || tok.dup != tc.debt {
				t.Fatalf("the successor's section did not capture the marker: ok %v %+v", ok, tok)
			}
			if !e.sess.acquirePublishAction(c3, s.pi, &tok) {
				t.Fatal("the acquisition did not end the stranded token and acquire")
			}
			if tok.markerSeq != 0 || !tok.dup || tok.intentUnresolved {
				t.Fatalf("the section kept stale send facts: markerSeq %d dup %v unresolved %v", tok.markerSeq, tok.dup, tok.intentUnresolved)
			}
			if intent := e.sess.recordSendIntent(c3, s.pi, tok); intent != mqttIntentNone {
				t.Fatalf("the refreshed section records intent %v, want none owed", intent)
			}
			e.sess.mu.Lock()
			ack = e.sess.pendingPublish[s.pi]
			e.sess.mu.Unlock()
			if ack == nil || ack.markerSeq != 0 || !ack.transmitted {
				t.Fatalf("the resident entry kept stale send facts: %+v", ack)
			}
			cur, _, _ := e.asm.loadInflightRecord(s.subject)
			if cur == nil || cur.ActionToken == _EMPTY_ || cur.ActionToken == pre.ActionToken || cur.Acq != pre.Acq+1 {
				t.Fatalf("the successor's acquisition is not the one standing: %+v", cur)
			}
		})
	}
}

// The holder writes only on its own Performed consumption. Gone — first attempt, or after an
// ambiguous attempt whose delete landed — is Taken and licenses no write.
func TestHolderIntentOnAMarkerSomebodyElseConsumed(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		s, _, _ := testStrandedHolder(t, "mpc-taken-direct")
		mk := s.e.asm.loadInflightMarker(mqttMarkerCallerClearance, s.subject)
		if err := s.e.asm.jsa.deleteMsg(mqttSessStreamName, mk.seq, true); err != nil {
			t.Fatalf("consuming the marker elsewhere: %v", err)
		}
		testHolderTaken(t, s)
	})
	t.Run("after a lost response", func(t *testing.T) {
		s, _, _ := testStrandedHolder(t, "mpc-taken-lost")
		var first atomic.Bool
		first.Store(true)
		h := func(caller, subject string, seq uint64) error {
			if caller != mqttMarkerCallerSender || !first.CompareAndSwap(true, false) {
				return nil
			}
			// The first attempt lands and its answer is lost.
			if err := s.e.asm.jsa.deleteMsg(mqttSessStreamName, seq, true); err != nil {
				t.Errorf("landing the first attempt: %v", err)
			}
			return errors.New("mqtt test: the delete's answer was lost")
		}
		mqttTestMarkerDeleteHookV.Store(&h)
		t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })
		testHolderTaken(t, s)
	})
}

func testHolderTaken(t *testing.T, s *testRow2PubSection) {
	t.Helper()
	intent := s.e.sess.recordSendIntent(s.e.c, s.pi, s.tok)
	if intent != mqttIntentTaken || intent.licensesWrite() {
		t.Fatalf("intent %v (licenses write %v), want Taken and no write", intent, intent.licensesWrite())
	}
	s.e.sess.endPublishSend(s.e.c, s.pi, s.tok, intent, false)
	s.e.sess.mu.Lock()
	ack := s.e.sess.pendingPublish[s.pi]
	s.e.sess.mu.Unlock()
	if ack == nil || ack.markerSeq != 0 || ack.intentUnresolved || !ack.transmitted || ack.transmittedOn != 0 {
		t.Fatalf("after Taken the entry must be possibly attempted, marker-less, not written here: %+v", ack)
	}
}

// One request's answer, and a consumption's whole history.
func TestMarkerConsumptionClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		resp *JSApiMsgDeleteResponse
		want mqttDeletePerformance
	}{
		{"success", &JSApiMsgDeleteResponse{Success: true}, mqttDeletePerformed},
		{"neither success nor error", &JSApiMsgDeleteResponse{}, mqttDeleteAmbiguous},
		{"sequence not found", &JSApiMsgDeleteResponse{ApiResponse: ApiResponse{Error: testSeqNotFoundErr()}}, mqttDeleteGone},
		{"store says not found", &JSApiMsgDeleteResponse{ApiResponse: ApiResponse{Error: testDeleteFailedErr(ErrStoreMsgNotFound)}}, mqttDeleteGone},
		{"delete failed otherwise", &JSApiMsgDeleteResponse{ApiResponse: ApiResponse{Error: testDeleteFailedErr(errors.New("disk"))}}, mqttDeleteAmbiguous},
		{"no stream", &JSApiMsgDeleteResponse{ApiResponse: ApiResponse{Error: testNoStreamErr()}}, mqttDeleteRefused},
		{"no reply", nil, mqttDeleteAmbiguous},
	} {
		if got := mqttClassifyDeleteResponse(tc.resp); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct {
		name    string
		answers []error // per attempt; nil performs the real delete
		want    mqttMarkerConsumption
	}{
		{"performed", []error{nil}, mqttMarkerConsumePerformed},
		{"ambiguous then gone", []error{errors.New("lost"), testSeqNotFoundErr()}, mqttMarkerConsumeGone},
		{"gone", []error{testSeqNotFoundErr()}, mqttMarkerConsumeGone},
		{"refused throughout", []error{testNoStreamErr(), testNoStreamErr(), testNoStreamErr(), testNoStreamErr(), testNoStreamErr()}, mqttMarkerConsumeRefused},
		{"ambiguous throughout", []error{errors.New("a"), errors.New("b"), errors.New("c"), errors.New("d"), errors.New("e")}, mqttMarkerConsumeAmbiguous},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, pre, _ := testStrandedHolder(t, "mpc-classify")
			_ = pre
			mk := s.e.asm.loadInflightMarker(mqttMarkerCallerClearance, s.subject)
			var n atomic.Int32
			h := func(caller, subject string, seq uint64) error {
				i := int(n.Add(1)) - 1
				if i < len(tc.answers) && tc.answers[i] != nil {
					return tc.answers[i]
				}
				if i >= len(tc.answers) {
					return errors.New("mqtt test: answers exhausted")
				}
				return nil
			}
			mqttTestMarkerDeleteHookV.Store(&h)
			t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })
			if got := s.e.asm.consumeInflightMarker("test", s.subject, mk.seq); got != tc.want {
				t.Fatalf("%v, want %v", got, tc.want)
			}
		})
	}
}
