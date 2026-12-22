package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// The persist-observation eviction path, CLASSIFIED.
//
// The old persist observation used to conclude "the session was taken over" from
// the PubAck alone — synchronously evicting with 0x8E and destroying the displaced
// incarnation's enqueued delayed Will on evidence that a leader-transition fork
// also produces. The eviction now runs on a per-client worker
// (evictDisplacedOnRemotePersist) that reads and classifies the surviving record
// first: a proven same-base sibling is a FORK, which mints a repair grant, and
// everything else is ownership-unsettled, which mints nothing. Neither claims a
// takeover — no record shape proves a successor (issue #86) — and this route cancels no
// Will on any verdict.
//
// Every fixture here is a REAL record over a real JetStream; observations are
// either real peer saves (delivered on the real subscription) or synthetic
// deliveries into deliverSessionRecordObservation, which decouple the observed sequence
// from the planted record — the state a lost/late core-NATS notification leaves.

// testNewEvictEnv is testNewForkEnv with the record-watch drop DISARMED: these
// tests are about the observation route, so observations must reach the watch
// callback (testNewForkEnv arms the drop for the rejection tests' benefit). The
// ownership BACKSTOP stays off throughout, so every convergence these tests assert
// is the watch's own — with both channels live, a test meaning to prove the watch
// converged a session would also pass if only the backstop did.
func testNewEvictEnv(t *testing.T, clientID string) *testRejectionEnv {
	t.Helper()
	e := testNewForkEnv(t, clientID)
	e.asm.mu.Lock()
	e.asm.testSessPersistDrop = nil
	e.asm.testSessRecordBackstopOff = true
	e.asm.mu.Unlock()
	return e
}

// deliverPersistObservation hands the session-record watch a crafted delivery of a
// record write, exactly as the watch consumer would deliver another broker's. The
// observed sequence is decoupled from any record actually present, which no real
// save can do.
//
// The sequence rides the $JS.ACK reply subject because that is where the watch
// reads it from — the stream's own statement about the message, never the body.
func (e *testRejectionEnv) deliverPersistObservation(t *testing.T, seq uint64) {
	t.Helper()
	e.deliverRecordObservation(t, seq, &mqttPersistedSession{ID: e.clientID, Origin: "remoteid"})
}

// deliverRecordObservation is deliverPersistObservation with the record body under
// the test's control, for the arms that turn on what the delivered record SAYS (the
// own-write spawn filter, an undecodable body).
func (e *testRejectionEnv) deliverRecordObservation(t *testing.T, seq uint64, ps *mqttPersistedSession) {
	t.Helper()
	var body []byte
	if ps != nil {
		b, err := json.Marshal(ps)
		if err != nil {
			t.Fatalf("marshal the session record: %v", err)
		}
		body = b
	}
	e.deliverRawRecordObservation(t, seq, body)
}

// deliverRawRecordObservation delivers arbitrary bytes as the record, so a test can
// stage a body that does not decode at all.
//
// It injects at deliverSessionRecordObservation — BELOW the callback's drop seam —
// on purpose. landRecord arms that seam permanently to keep a staged record's own
// push from spawning a worker, and a synthetic delivery must still be able to model
// an observation that DID arrive. The callback's own parsing (subject to hash, reply
// to sequence, body decode) is covered by the watch-channel tests that drive it
// through processSessionRecordDelivery directly.
func (e *testRejectionEnv) deliverRawRecordObservation(t *testing.T, seq uint64, body []byte) {
	t.Helper()
	var ps *mqttPersistedSession
	if len(body) > 0 {
		decoded := &mqttPersistedSession{}
		if err := json.Unmarshal(body, decoded); err == nil {
			ps = decoded
		}
	}
	e.asm.deliverSessionRecordObservation(e.idHash, seq, ps, false)
}

// deliverThroughWatchCallback drives the real callback end to end — subject parsing,
// $JS.ACK sequence extraction and body decode included — for the tests that are
// about the CHANNEL rather than about what a worker does with an observation.
func (e *testRejectionEnv) deliverThroughWatchCallback(t *testing.T, seq uint64, body []byte) {
	t.Helper()
	subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + e.idHash
	reply := fmt.Sprintf("$JS.ACK.%s.watch.1.%d.1.0.0", mqttSessStreamName, seq)
	e.asm.processSessionRecordDelivery(nil, &client{}, nil, subject, reply, append(body, CR_LF...))
}

// armEvictObserver arms the completion seam: the returned channel carries one
// value per eviction-worker completion for this client — whether that worker
// applied an eviction. Asserting "no eviction" AFTER a receive makes the
// negative the worker's decision rather than its absence.
func (e *testRejectionEnv) armEvictObserver() chan bool {
	ch := make(chan bool, 16)
	e.asm.mu.Lock()
	e.asm.testEvictComplete = func(h string, applied bool) {
		if h == e.idHash {
			ch <- applied
		}
	}
	e.asm.mu.Unlock()
	return ch
}

func testAwaitEvictDone(t *testing.T, ch chan bool) bool {
	t.Helper()
	select {
	case applied := <-ch:
		return applied
	case <-time.After(testRejectionWait):
		t.Fatal("the eviction worker never completed")
		return false
	}
}

// plantPendingWill stores a pending delayed Will outbox record shaped as the
// displaced incarnation's own enqueue would have left it: this session's Gen, an
// origin sequence at the session's acknowledged record, and a far-future FireAt
// that keeps the claim loop out of the picture — so any state change is
// attributable to the eviction path's scoped cancel.
func (e *testRejectionEnv) plantPendingWill(t *testing.T) string {
	t.Helper()
	e.sess.mu.Lock()
	gen, seq := e.sess.gen, e.sess.seq
	e.sess.mu.Unlock()
	willID := testArmWillAnchor(t, e.asm, e.sess.id).willID()
	subject := mqttWillQSubject(e.asm.domainTk, e.idHash, willID)
	rec := &mqttWillOutbox{
		WillID:           willID,
		ClientIDHash:     e.idHash,
		ClientID:         e.sess.id,
		Gen:              gen,
		FireAt:           time.Now().Add(time.Hour).UnixNano(),
		State:            mqttWillPending,
		OriginSessionSeq: seq,
		OriginSessEpoch:  e.asm.sessStreamEpoch,
	}
	if _, err := e.asm.jsa.storeWillOutboxCAS(subject, 0, rec); err != nil {
		t.Fatalf("plant the pending Will outbox record: %v", err)
	}
	return subject
}

// willOutboxState asserts on the RECORD's state, not on stream counts — the
// interest-retention hazard: absence never proves anything about what ran.
func (e *testRejectionEnv) willOutboxState(t *testing.T, subject string) mqttWillState {
	t.Helper()
	rec, _, err := e.asm.jsa.loadWillOutbox(e.asm.domainTk, subject)
	if err != nil || rec == nil {
		t.Fatalf("load the Will outbox record: %v", err)
	}
	return rec.State
}

// landRecord lands a record at the session's subject UNCONDITIONALLY (no CAS),
// the durable end state a leader transition produces. The default shape is a
// SIBLING of the acknowledged record (same Gen, PWID = our acknowledged parent,
// fresh WID); shape overrides it per row.
func (e *testRejectionEnv) landRecord(t *testing.T, shape func(*mqttPersistedSession)) uint64 {
	t.Helper()
	e.sess.mu.Lock()
	ps := e.sess.buildPersistedSessionLocked()
	ps.Gen = e.sess.gen
	ps.PWID = e.sess.pwid
	ps.WID = mqttNewRecordWID()
	domainTk, idHash := e.sess.domainTk, e.sess.idHash
	e.sess.mu.Unlock()
	if shape != nil {
		shape(&ps)
	}
	testMutateSibling(&ps)
	body, _ := json.Marshal(&ps)
	// STAGING IS NOT AN OBSERVATION. The session-record watch observes the stream
	// itself, so unlike the JSA-reply channel it replaced it delivers records this
	// fixture plants — which would spawn an eviction worker before the test delivered
	// anything and race every assertion about the worker the test does drive.
	//
	// The suppression is PERMANENT for this hash rather than scoped to the store,
	// because lifting it afterwards would be check-then-act against an asynchronous
	// delivery: the record is written on the server, and nothing here can prove the
	// resulting push has already been dropped. A test that stages its own record is by
	// construction a synthetic-delivery test — it decouples the observed sequence from
	// the planted record, which is the whole reason to stage one — and the tests that
	// exercise the REAL channel (siblingRecordWrite, remoteRecordWrite) never stage.
	e.asm.mu.Lock()
	e.asm.testSessPersistDrop = func(h string) bool { return h == idHash }
	e.asm.mu.Unlock()
	resp, err := e.sess.jsa.storeSessionMsg(domainTk, idHash, 0, body)
	if err != nil {
		t.Fatalf("land the staged record: %v", err)
	}
	return resp.Sequence
}

// siblingRecordWrite restores the same client through a peer manager, points the
// peer object's acknowledged WID at OUR acknowledged PARENT, and saves: the
// peer's write then CLAIMS the same parent as our acknowledged record — which is
// what the classifier recognises — and its REAL persist observation is what our
// subscription delivers. Returns the sequence the record now sits at.
//
// A sibling is the one lineage shape that licenses the FORKED vocabulary, and even that
// is not a takeover claim: forked says our acknowledged record was erased by a write
// that is not demonstrably descended from it (issue #86).
func (e *testRejectionEnv) siblingRecordWrite(t *testing.T, node, clientID string) uint64 {
	t.Helper()
	_, psess, _ := e.peer(t, node, clientID)
	e.sess.mu.Lock()
	ackPWID := e.sess.pwid
	e.sess.mu.Unlock()
	psess.mu.Lock()
	psess.wid = ackPWID
	psess.mu.Unlock()
	if err := testSessSave(t, psess); err != nil {
		t.Fatalf("%s: persist the sibling record: %v", node, err)
	}
	psess.mu.Lock()
	defer psess.mu.Unlock()
	return psess.seq
}

// disconnectReasonString returns the Reason String property of the first server
// DISCONNECT written, or "" when none carries one.
func (b *testBoundConn) disconnectReasonString(t *testing.T) string {
	t.Helper()
	for _, p := range testParseWire(t, b.out.bytes()) {
		if p.typ != mqttPacketDisconnect || len(p.body) < 2 {
			continue
		}
		i, pl, mult := 1, 0, 0
		for {
			if i >= len(p.body) {
				t.Fatalf("truncated DISCONNECT properties length: %x", p.body)
			}
			bb := p.body[i]
			i++
			pl += int(bb&0x7f) * (1 << mult)
			if bb&0x80 == 0 {
				break
			}
			mult += 7
		}
		for end := i + pl; i < end; {
			if p.body[i] != mqttPropReasonString {
				t.Fatalf("unexpected DISCONNECT property 0x%x in %x", p.body[i], p.body)
			}
			i++
			n := int(p.body[i])<<8 | int(p.body[i+1])
			i += 2
			return string(p.body[i : i+n])
		}
	}
	return _EMPTY_
}

func (e *testRejectionEnv) holdSessionGate() {
	e.asm.mu.Lock()
	e.asm.sessLocked[e.sess.id] = struct{}{}
	e.asm.mu.Unlock()
}

func (e *testRejectionEnv) releaseSessionGate() {
	e.asm.mu.Lock()
	e.asm.releaseSessGateLocked(e.sess.id)
	e.asm.mu.Unlock()
}

func (e *testRejectionEnv) armExpiryTimer() {
	e.asm.mu.Lock()
	e.asm.scheduleSessionExpiryLocked(e.s, e.idHash, time.Hour)
	e.asm.mu.Unlock()
}

func (e *testRejectionEnv) hasPendingExpiry() bool {
	e.asm.mu.Lock()
	defer e.asm.mu.Unlock()
	_, ok := e.asm.pendingExpiries[e.idHash]
	return ok
}

// parkEvictWorker arms the given pause seam to park the FIRST worker call and
// then disarm itself, the testMQTTStartParkedReconcile pattern: later iterations
// of the same worker (and later workers) run through. Returns parked (closed
// once the worker is parked) and release.
func (e *testRejectionEnv) parkEvictWorker(t *testing.T, afterLoad bool) (parked, release chan struct{}) {
	t.Helper()
	parked = make(chan struct{})
	release = make(chan struct{})
	var once atomic.Bool
	hook := func(string) {
		if !once.CompareAndSwap(false, true) {
			return
		}
		close(parked)
		<-release
	}
	e.asm.mu.Lock()
	if afterLoad {
		e.asm.testEvictPauseAfterLoad = hook
	} else {
		e.asm.testEvictPauseBeforeLoad = hook
	}
	e.asm.mu.Unlock()
	return parked, release
}

// testAwaitConnClosed bounds the asynchronous `go closeConnection` tail.
func testAwaitConnClosed(t *testing.T, b *testBoundConn) {
	t.Helper()
	deadline := time.Now().Add(testRejectionWait)
	for !b.closed() {
		if time.Now().After(deadline) {
			t.Fatal("the evicted connection was never closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// The verdicts (plan tests 1, 2, 11)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictForkedSiblingBound is the finding, end to end: a REAL peer
// save whose record CLAIMS our own parent displaces a bound client. The
// broker must still evict (the record provably moved with content that is not
// ours) but may claim only what the evidence supports: 0x89 "server busy" with
// the ownership-unsettled Reason String — inviting the reconnect 0x8E forbids —
// and the displaced incarnation's enqueued delayed Will record stays PENDING,
// because nothing arbitrated a session continuation (M1, M3, M7).
func TestMQTTPersistEvictForkedSiblingBound(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevfork")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	will := e.plantPendingWill(t)
	e.armExpiryTimer()
	done := e.armEvictObserver()

	e.siblingRecordWrite(t, "node2", "pevfork")

	if !testAwaitEvictDone(t, done) {
		t.Fatal("a forked verdict still evicts — only the CLAIM differs")
	}
	if reasons := b.disconnectAttempts(t); len(reasons) != 1 || reasons[0] != mqttReasonServerBusy {
		t.Fatalf("a body claiming our parent licenses 0x89 server busy, got %x", reasons)
	}
	if rs := b.disconnectReasonString(t); rs != mqttReasonStrOwnershipUnsettled {
		t.Fatalf("the 0x89 must carry the ownership-unsettled Reason String, got %q", rs)
	}
	testAwaitConnClosed(t, b)
	if e.resident(e.sess) {
		t.Fatal("the displaced session must be evicted")
	}
	if e.hasPendingExpiry() {
		t.Fatal("the expiry timer must be cancelled: this broker may no longer write the record")
	}
	if st := e.willOutboxState(t, will); st != mqttWillPending {
		t.Fatalf("a forked verdict must NOT cancel the Will outbox record, got %v", st)
	}
	// The persist-observation route is a mint site too, and it is the ONE that must not take
	// as.mu: this whole decision runs under it. See sess_fork_repair.go.
	testAssertMinted(t, e)
}

// TestMQTTPersistEvictDisplacementPreservesWill is the paired child-shaped case: a real
// peer RESUME save is a child of our acknowledged record. That is a CLAIM of descent and
// not proof of one — restore adopts WID/PWID without validating provenance — so since
// issue #86 the claim is 0x89 ownership-unsettled, not 0x8E.
//
// And the delayed Will is PRESERVED even so, which is the change this pins. The
// eviction used to run a scoped outbox cancel here; it no longer does, on either
// verdict, because "somebody took the session over" is not the question a Will
// turns on — and on this route it is not a question this broker could answer anyway.
// A reconnect after the Will Delay has elapsed leaves the Will owed
// ([MQTT-3.1.2-8]), and this path has no idea whether it did. The claimant decides,
// at FireAt, against the permanent acceptance facts, which only a genuinely accepted
// CONNECT writes.
func TestMQTTPersistEvictDisplacementPreservesWill(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevtake")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	will := e.plantPendingWill(t)
	done := e.armEvictObserver()

	e.remoteRecordWrite(t, "node2", "pevtake")

	if !testAwaitEvictDone(t, done) {
		t.Fatal("a record that moved past our base must evict")
	}
	// This displacement is observed through a RECORD, and a record is not a successor
	// proof: this broker sees a body it did not write and cannot tell a real replacement
	// from a replay, a stranger or a forged shape. So the claim is ownership-unsettled.
	// 0x8E is reserved for the in-process replacement this broker holds both ends of.
	// issue #86.
	claims := b.disconnectClaims(t)
	if len(claims) != 1 || !claims[0].matches(mqttDisposalOwnershipUnsettled) {
		t.Fatalf("a remote record observation licenses ownership-unsettled, got %+v", claims)
	}
	if e.resident(e.sess) {
		t.Fatal("the displaced session must be evicted")
	}
	if st := e.willOutboxState(t, will); st != mqttWillPending {
		t.Fatalf("no eviction verdict may destroy a delayed Will, got %v", st)
	}
	testAssertNotMinted(t, e)
}

// TestMQTTPersistEvictResidentUnbound is plan test 11: the resident-DISCONNECTED
// shape (expiry timer armed, delayed Will possibly enqueued, no connection to
// notify). Both verdicts evict silently and cancel the timer; only the Will
// record's fate differs.
func TestMQTTPersistEvictResidentUnbound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		shape func(*testRejectionEnv, *mqttPersistedSession)
	}{
		{"forked", func(e *testRejectionEnv, ps *mqttPersistedSession) {
			// The default landRecord shape IS the sibling.
		}},
		{"takeover", func(e *testRejectionEnv, ps *mqttPersistedSession) {
			e.sess.mu.Lock()
			ps.PWID = e.sess.wid // a CHILD of the acknowledged record
			e.sess.mu.Unlock()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewEvictEnv(t, "pevunb-"+tc.name[:4])
			will := e.plantPendingWill(t)
			e.armExpiryTimer()
			done := e.armEvictObserver()

			seq := e.landRecord(t, func(ps *mqttPersistedSession) { tc.shape(e, ps) })
			e.deliverPersistObservation(t, seq)

			if !testAwaitEvictDone(t, done) {
				t.Fatal("the eviction must apply on both verdicts")
			}
			if e.resident(e.sess) {
				t.Fatal("the displaced session must be evicted")
			}
			if e.hasPendingExpiry() {
				t.Fatal("the expiry timer must be cancelled on both verdicts")
			}
			// The same on BOTH verdicts, which is the point: an eviction no longer
			// decides a Will's fate at all. Asserted per row rather than once, so a
			// verdict-dependent cancel reappearing on either row fails here.
			if st := e.willOutboxState(t, will); st != mqttWillPending {
				t.Fatalf("no eviction verdict may destroy a delayed Will, got %v", st)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// The license rule and the strict staleness bound (plan test 3; M2, M6, M14)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictLicenseTable drives the concede/refuse table with planted
// records and synthetic observations. The license is the OBSERVATION: a record
// the worker cannot read — absent, undecodable, or older than the write that
// licensed the eviction — narrows nothing, so those rows CONCEDE. Since issue #86 they
// concede to 0x89 ownership-unsettled rather than 0x8E, and this route cancels no
// Will on any verdict. The one refusal is equality: no remote write can land
// AT our acknowledged sequence within a stream epoch, so the session's own
// record never displaces it.
func TestMQTTPersistEvictLicenseTable(t *testing.T) {
	t.Parallel()
	type row struct {
		name string
		// stage returns the sequence to deliver as the observation.
		stage   func(t *testing.T, e *testRejectionEnv) uint64
		evicted bool
		// voc is the WHOLE claim, not its reason code. Since issue #86 the forked and the
		// unsettled vocabularies both carry 0x89, so a code-only assertion cannot tell a
		// proven sibling from an unclassifiable observation — and telling them apart is
		// exactly what decides whether a fork grant is minted.
		voc mqttDisposalVocabulary
	}
	for _, tc := range []row{
		// Each "concedes" row now concedes to OWNERSHIP UNSETTLED, not to a takeover. An
		// absent, undecodable, identity-less or below-target record is an observation this
		// broker cannot classify; it establishes that the subject is no longer ours and
		// nothing whatever about who holds it, so 0x8E asserted a successor none of them
		// produced. issue #86.
		{"absent record concedes", func(t *testing.T, e *testRejectionEnv) uint64 {
			smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.idHash)
			if err != nil {
				t.Fatalf("load the record to delete it: %v", err)
			}
			if err := e.asm.jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true); err != nil {
				t.Fatalf("delete the session record: %v", err)
			}
			return smsg.Sequence + 1
		}, true, mqttDisposalOwnershipUnsettled},
		{"undecodable record concedes", func(t *testing.T, e *testRejectionEnv) uint64 {
			resp, err := e.sess.jsa.storeSessionMsg(e.asm.domainTk, e.idHash, 0, []byte("{not-a-record"))
			if err != nil {
				t.Fatalf("land the undecodable record: %v", err)
			}
			return resp.Sequence
		}, true, mqttDisposalOwnershipUnsettled},
		// INVERTED by issue #31, deliberately. This row used to assert that a different
		// incarnation concedes, which was the generation short-circuit in
		// classifyRecordLineage. That short-circuit hid the one fork the rule exists to
		// catch: a clean-start sibling is written by a session clear() re-minted, so it
		// carries a different generation BY CONSTRUCTION and this shape is precisely
		// what a fork looks like. It now classifies forked, which means 0x89 (reconnect
		// invited) rather than 0x8E, and the Will outbox record is preserved — a forked
		// verdict proved no session continuation, so it may not destroy the outbox.
		{"sibling of another incarnation is forked", func(t *testing.T, e *testRejectionEnv) uint64 {
			return e.landRecord(t, func(ps *mqttPersistedSession) { ps.Gen = mqttNewSessGen() })
		}, true, mqttDisposalForked},
		{"absent lineage concedes", func(t *testing.T, e *testRejectionEnv) uint64 {
			return e.landRecord(t, func(ps *mqttPersistedSession) { ps.WID, ps.PWID = _EMPTY_, _EMPTY_ })
		}, true, mqttDisposalOwnershipUnsettled},
		{"below-target sibling concedes through the license", func(t *testing.T, e *testRejectionEnv) uint64 {
			// A FORKED record below the trigger: classifying it would answer
			// 0x89 for a write it cannot speak for (M14). The license path
			// concedes at the observation level instead.
			return e.landRecord(t, nil) + 1
		}, true, mqttDisposalOwnershipUnsettled},
		{"equality is never a takeover", func(t *testing.T, e *testRejectionEnv) uint64 {
			e.sess.mu.Lock()
			defer e.sess.mu.Unlock()
			return e.sess.seq
		}, false, mqttDisposalVocabulary{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewEvictEnv(t, "pevlic-"+tc.name[:6])
			b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
			will := e.plantPendingWill(t)
			done := e.armEvictObserver()

			obs := tc.stage(t, e)
			e.deliverPersistObservation(t, obs)

			applied := testAwaitEvictDone(t, done)
			if applied != tc.evicted {
				t.Fatalf("eviction applied = %v, want %v", applied, tc.evicted)
			}
			if e.resident(e.sess) == tc.evicted {
				t.Fatalf("residency must match the verdict: evicted=%v", tc.evicted)
			}
			claims := b.disconnectClaims(t)
			if !tc.evicted {
				if len(claims) != 0 {
					t.Fatalf("a refused eviction must write NO DISCONNECT, got %+v", claims)
				}
			} else if len(claims) != 1 || !claims[0].matches(tc.voc) {
				t.Fatalf("DISCONNECT claims = %+v, want exactly one %+v", claims, tc.voc)
			}
			if st := e.willOutboxState(t, will); st != mqttWillPending {
				t.Fatalf("no eviction verdict may destroy a delayed Will, got %v", st)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Races against the resident object (plan tests 4, 5; M4, M5)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictReplacementObject is plan test 4: the worker is per-CLIENT,
// not per-object. It loads the predecessor record, parks, and while parked the
// old object is disposed through a real disposal path and a REPLACEMENT is
// restored and saved ABOVE the loaded sequence. The released worker must resolve
// residency FRESH and refuse on staleness — a worker that decided against its
// spawn-time object (M4) would pass staleness on the removed object's lower
// sequence and delete the replacement by hash.
func TestMQTTPersistEvictReplacementObject(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevrepl")
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)

	// A child-shaped record moves the subject; its observation spawns the worker,
	// which loads it and parks post-load.
	seq := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})
	e.deliverPersistObservation(t, seq)
	<-parked

	// Dispose the old object through the real foreign disposition, then restore
	// and persist a replacement — the accept-save shape a reconnect leaves.
	e.sess.disposeForeignSession(nil, mqttDisposalOwnershipUnsettled)
	if e.resident(e.sess) {
		t.Fatal("fixture: the old object must be disposed while the worker is parked")
	}
	repl, present, err := e.asm.createOrRestoreSession(e.clientID, e.s.getOpts())
	if err != nil || !present {
		t.Fatalf("restore the replacement: present=%v err=%v", present, err)
	}
	if err := testSessSave(t, repl); err != nil {
		t.Fatalf("the replacement's accept save must land: %v", err)
	}
	e.asm.addSession(repl, true)
	repl.mu.Lock()
	replSeq := repl.seq
	repl.mu.Unlock()
	if replSeq <= seq {
		t.Fatalf("fixture: the replacement must sit ABOVE the loaded sequence: %d <= %d", replSeq, seq)
	}

	close(release)
	if testAwaitEvictDone(t, done) {
		t.Fatal("the worker must refuse on the replacement's staleness, not evict")
	}
	e.asm.mu.RLock()
	still := e.asm.sessByHash[e.idHash]
	e.asm.mu.RUnlock()
	if still != repl {
		t.Fatal("the replacement must remain resident: deciding against a removed object deletes it by hash")
	}
}

// TestMQTTPersistEvictStaleAfterLocalSave is plan test 5: a local save adopts a
// higher sequence between the worker's load and its decision, so the loaded
// knowledge is stale and the eviction is refused (M5 — dropping the staleness
// check evicts a session over its own newer record).
func TestMQTTPersistEvictStaleAfterLocalSave(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevstale")
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)

	e.sess.mu.Lock()
	seq := e.sess.seq
	e.sess.mu.Unlock()
	// Equality passes the callback's cheap filter, so the worker spawns and
	// loads the session's own record.
	e.deliverPersistObservation(t, seq)
	<-parked

	// A real local save moves the acknowledged sequence strictly past the
	// loaded one.
	if err := testSessSave(t, e.sess); err != nil {
		t.Fatalf("the local save must land: %v", err)
	}

	close(release)
	if testAwaitEvictDone(t, done) {
		t.Fatal("knowledge older than the acknowledged record must not evict")
	}
	if !e.resident(e.sess) {
		t.Fatal("the session must survive a stale-knowledge decision")
	}
}

// ---------------------------------------------------------------------------
// The observed gate and the record fence (plan tests 6, 7; M10, M11)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictDefersToHeldGate is plan test 6a: a bare sessLocked entry —
// the production interval between a holder's lockSession and its record
// transaction, fence FREE so nothing else can mask the check — defers the worker
// (bounded retries, then a refused exit). Removing the entry and delivering a
// fresh observation applies the eviction, which is what pins the refusal on the
// gate (M10).
func TestMQTTPersistEvictDefersToHeldGate(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevgate")
	done := e.armEvictObserver()

	seq := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})
	e.holdSessionGate()
	e.deliverPersistObservation(t, seq)

	if testAwaitEvictDone(t, done) {
		t.Fatal("an eviction may not barge a held ownership gate")
	}
	if !e.resident(e.sess) {
		t.Fatal("the deferred eviction must leave the session resident")
	}

	e.releaseSessionGate()
	e.deliverPersistObservation(t, seq)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("with the gate free the same observation must evict")
	}
	if e.resident(e.sess) {
		t.Fatal("the session must be evicted once the gate is free")
	}
}

// testBoundSubscribe builds a v5 SUBSCRIBE packet (one filter). SUBSCRIBE is the
// packet that takes the ownership gate (mqttProcessSubs → lockSession), which is
// what makes it the discriminating probe below — a PUBLISH never touches the
// gate and would pass against a gate-claiming worker.
func testBoundSubscribe(pi uint16, topic string, opts byte) []byte {
	body := newMQTTWriter(0)
	body.WriteUint16(pi)
	body.WriteByte(0) // no properties
	body.WriteString(topic)
	body.WriteByte(opts)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketSub | 0x2)
	w.WriteVarInt(body.Len())
	w.Write(body.Bytes())
	return w.Bytes()
}

// TestMQTTPersistEvictClaimsNothing is plan test 6b: the worker OBSERVES the
// gate, never claims it, so a healthy bound client's own SUBSCRIBE — which
// takes lockSession for its duration — is served while the worker is mid-run. A
// design that claimed the gate would refuse it as a packet error and close a
// live connection.
func TestMQTTPersistEvictClaimsNothing(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevnoclaim")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)

	e.sess.mu.Lock()
	seq := e.sess.seq
	e.sess.mu.Unlock()
	e.deliverPersistObservation(t, seq)
	<-parked

	// A SUBSCRIBE from the still-bound client, delivered through the readLoop
	// contract, must be served while the worker is parked mid-run.
	if err := b.deliver(t, testBoundSubscribe(7, "pev/t", 1)); err != nil {
		t.Fatalf("the bound client's SUBSCRIBE must be served: %v", err)
	}
	if !b.sawPacket(t, mqttPacketSubAck) {
		t.Fatalf("expected a SUBACK while the worker is mid-run; wire %x", b.out.bytes())
	}

	close(release)
	if testAwaitEvictDone(t, done) {
		t.Fatal("the equality observation must not evict")
	}
	if !e.resident(e.sess) || b.closed() {
		t.Fatal("the healthy bound client must be untouched")
	}
}

// TestMQTTPersistEvictDefersToOpenRecordTx is plan test 7: a TX-ONLY writer —
// the record transaction open, NO ownership gate, between its store and its
// adoption — is exactly what the fence guards and nothing else does (M11). The
// worker must not decide until the writer completes; once it does, the adopted
// sequence refuses the eviction.
func TestMQTTPersistEvictDefersToOpenRecordTx(t *testing.T) {
	e := testNewEvictEnv(t, "pevtx")
	done := e.armEvictObserver()

	// Park a real save between its store and its adoption: tx open, gate free.
	var storedSeq atomic.Uint64
	hookEntered := make(chan struct{}, 1)
	releaseSave := make(chan struct{})
	restore := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess != e.sess {
			return resp, err
		}
		if err == nil && resp != nil && resp.PubAck != nil {
			storedSeq.Store(resp.Sequence)
		}
		select {
		case hookEntered <- struct{}{}:
		default:
		}
		<-releaseSave
		return resp, err
	})
	defer restore()

	saveDone := make(chan error, 1)
	go func() { saveDone <- testSessSave(t, e.sess) }()
	<-hookEntered

	// The worker's fence attempts are observable at the try-caller's pre-lock
	// seam; one refusal in flight proves the fence is what defers it.
	tried := make(chan struct{}, 1)
	restoreTry := setMQTTTestTryBeginPreLockHook(func(sess *mqttSession) {
		if sess == e.sess {
			select {
			case tried <- struct{}{}:
			default:
			}
		}
	})
	defer restoreTry()

	e.deliverPersistObservation(t, storedSeq.Load())
	select {
	case <-tried:
	case <-time.After(testRejectionWait):
		// A worker that never tries the fence is the M11 mutant; fall through
		// and let the assertions below convict it.
	}
	close(releaseSave)
	if err := <-saveDone; err != nil {
		t.Fatalf("the parked save must land: %v", err)
	}

	if testAwaitEvictDone(t, done) {
		t.Fatal("the worker must not evict: the writer's adopted sequence refuses it")
	}
	if !e.resident(e.sess) {
		t.Fatal("the session must survive its own in-flight save")
	}
}

// ---------------------------------------------------------------------------
// Decision-time freshness (plan tests 8, 10; M8, M9)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictFreshTriggerReloads is plan test 8: a strictly newer
// observation delivered while the worker is parked post-load makes it RE-LOAD
// and apply the newer record's verdict — here flipping UNSETTLED to forked, which the
// vocabulary and the Will record's final state assert (M9). ("Takeover to forked" before
// issue #86; this route claims no takeover now.)
func TestMQTTPersistEvictFreshTriggerReloads(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevfresh")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	will := e.plantPendingWill(t)
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)

	// A child-shaped record at N: verdict UNSETTLED (it proves no successor, issue #86).
	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})
	e.deliverPersistObservation(t, succ)
	<-parked

	// A sibling at N+1 flips the verdict; its observation advances the trigger
	// while the worker is parked (the running worker consumes it, no second
	// worker spawns).
	sib := e.landRecord(t, nil)
	e.deliverPersistObservation(t, sib)

	close(release)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the eviction must apply from the freshest knowledge")
	}
	if reasons := b.disconnectAttempts(t); len(reasons) != 1 || reasons[0] != mqttReasonServerBusy {
		t.Fatalf("the newer record's FORKED verdict must apply, got %x", reasons)
	}
	if st := e.willOutboxState(t, will); st != mqttWillPending {
		t.Fatalf("the forked verdict must preserve the Will record, got %v", st)
	}
}

// TestMQTTPersistEvictUnusableLoadFreshTrigger is the license path's freshness
// arm (holistic round 2): an UNREADABLE record concedes, but a strictly newer
// observation delivered before the decision is DELIVERED knowledge, not a lost
// one — the worker must re-load, and the record readable at the new level may
// prove the fork. A worker that skips the freshness arm on the unusable path decides at
// the old level and loses the fork — and with it the repair grant. (It also conceded
// 0x8E and cancelled a Will there; issue #86 removed the first and an earlier item the
// second, so what the freshness arm now protects is the classification and the mint.)
func TestMQTTPersistEvictUnusableLoadFreshTrigger(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevunusable")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	will := e.plantPendingWill(t)
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)

	// An undecodable record at T1: the first load cannot narrow the claim.
	resp, err := e.sess.jsa.storeSessionMsg(e.asm.domainTk, e.idHash, 0, []byte("{not-a-record"))
	if err != nil {
		t.Fatalf("land the undecodable record: %v", err)
	}
	e.deliverPersistObservation(t, resp.Sequence)
	<-parked

	// A classifiable sibling lands at T2 and its observation is DELIVERED while
	// the worker is parked (it advances the trigger; the running worker consumes
	// it).
	sib := e.landRecord(t, nil)
	e.deliverPersistObservation(t, sib)

	close(release)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the eviction must apply from the freshest knowledge")
	}
	if reasons := b.disconnectAttempts(t); len(reasons) != 1 || reasons[0] != mqttReasonServerBusy {
		t.Fatalf("the delivered newer sibling yields the fork verdict; got %x", reasons)
	}
	if st := e.willOutboxState(t, will); st != mqttWillPending {
		t.Fatalf("the forked verdict must preserve the Will record, got %v", st)
	}
}

// TestMQTTPersistEvictClassifiesAtDecisionTime is plan test 10, the recognition
// work's round-2 ordering hazard: acknowledged {a,p}, a real local save of
// {c,a} parked between its store (S+1) and its adoption, a sibling {b,a} landing
// at S+2 whose observation the worker consumes. The decision runs under the
// fence, which the parked save holds until it has adopted — so the pair the
// classifier sees is {c,a}, which proves {b,a} forked. A pair sampled at or
// before the load sees {a,p} and CONCEDES — unsettled, and mints nothing (M8).
func TestMQTTPersistEvictClassifiesAtDecisionTime(t *testing.T) {
	e := testNewEvictEnv(t, "pevpair")
	b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
	will := e.plantPendingWill(t)
	done := e.armEvictObserver()
	// Park the worker post-load so the load — and anything a mutant samples at
	// load time — provably happens while the save is still parked pre-adoption.
	parked, release := e.parkEvictWorker(t, true)

	e.sess.mu.Lock()
	ackWID := e.sess.wid
	e.sess.mu.Unlock()

	// Park the local save of {c,a} after its store lands at S+1.
	hookEntered := make(chan struct{}, 1)
	releaseSave := make(chan struct{})
	restore := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess != e.sess {
			return resp, err
		}
		select {
		case hookEntered <- struct{}{}:
		default:
		}
		<-releaseSave
		return resp, err
	})
	defer restore()
	saveDone := make(chan error, 1)
	go func() { saveDone <- testSessSave(t, e.sess) }()
	<-hookEntered

	// The sibling of the ATTEMPT: {b, a} at S+2. Against the stale pair {a,p}
	// it reads unrelated (concede); against the adopted pair {c,a} it is a
	// body claiming our parent.
	sib := e.landRecord(t, func(ps *mqttPersistedSession) { ps.PWID = ackWID })
	e.deliverPersistObservation(t, sib)
	<-parked

	// Release the save: it adopts {c,a}@S+1 atomically inside its transaction
	// and only then releases the fence the worker is waiting out. Only then is
	// the worker released into its decision.
	close(releaseSave)
	if err := <-saveDone; err != nil {
		t.Fatalf("the parked save must land: %v", err)
	}
	close(release)

	if !testAwaitEvictDone(t, done) {
		t.Fatal("the sibling at S+2 must evict (it moved past the adopted S+1)")
	}
	if reasons := b.disconnectAttempts(t); len(reasons) != 1 || reasons[0] != mqttReasonServerBusy {
		t.Fatalf("the decision-time pair proves the sibling FORKED; got %x", reasons)
	}
	if st := e.willOutboxState(t, will); st != mqttWillPending {
		t.Fatalf("the forked verdict must preserve the Will record, got %v", st)
	}
}

// TestMQTTPersistEvictUnresolvedAttemptPair pins what a stale acknowledged pair
// can and cannot do (holistic round 1). An AMBIGUOUS local save — the store
// landed, the response was lost — arms seqUncertain, closes its transaction and
// leaves the acknowledged pair {a,p} stale behind a FREE fence, so the fence
// cannot make the pair current here. The two rows are the two directions of that
// staleness, and their asymmetry is the point:
//
//   - a remote sibling of the UNADOPTED attempt ({b,a}) reads unrelated against
//     {a,p} and CONCEDES to the UNSETTLED vocabulary — the stated one-hop
//     recognition miss. It used to concede to 0x8E; issue #86 corrected that, because
//     failing to recognise a sibling leaves the broker knowing LESS, not more, and
//     the weaker knowledge cannot license the stronger claim;
//   - a remote sibling of the ACKNOWLEDGED record ({b,p}) still classifies
//     FORKED — 0x89, Will preserved — a true positive the staleness cannot
//     destroy. A stale pair only ever narrows the verdict; no record shape
//     manufactures a false forked claim from it.
func TestMQTTPersistEvictUnresolvedAttemptPair(t *testing.T) {
	for _, tc := range []struct {
		name      string
		siblingOf string // "attempt" or "acknowledged"
		voc       mqttDisposalVocabulary
	}{
		{"sibling of the unadopted attempt concedes", "attempt", mqttDisposalOwnershipUnsettled},
		{"sibling of the acknowledged record still proves the fork", "acknowledged", mqttDisposalForked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewEvictEnv(t, "pevunres-"+tc.siblingOf)
			b := e.bindSocketAttemptLog(t, mqttProtoLevel5)
			will := e.plantPendingWill(t)
			done := e.armEvictObserver()

			e.sess.mu.Lock()
			ackWID := e.sess.wid
			e.sess.mu.Unlock()

			// The ambiguous attempt {c,a}: a REAL store whose response is
			// swapped for a generic (non-CAS) error, so the body is durable, the
			// session is unresolved, and the transaction has CLOSED without
			// adopting.
			restore := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
				if sess != e.sess {
					return resp, err
				}
				return nil, errMQTTInjectedLostStoreResponse
			})
			if err := testSessSave(t, e.sess); err == nil {
				restore()
				t.Fatal("the ambiguous save must report an error")
			}
			restore()
			if !e.sess.isSeqUncertain() {
				t.Fatal("fixture: the ambiguous save must leave the session unresolved")
			}

			shape := func(ps *mqttPersistedSession) {
				if tc.siblingOf == "attempt" {
					ps.PWID = ackWID // {b,a}: same parent as the unadopted {c,a}
				}
				// default landRecord shape is {b,p}: sibling of the
				// acknowledged record (sess.pwid is still p — nothing adopted).
			}
			seq := e.landRecord(t, shape)
			e.deliverPersistObservation(t, seq)

			if !testAwaitEvictDone(t, done) {
				t.Fatal("both rows evict; only the claim differs")
			}
			// The WHOLE claim: both rows now carry 0x89, so only the Reason String separates
			// the recognised fork from the unrecognised one — and that difference is what
			// decides whether a repair grant is minted.
			claims := b.disconnectClaims(t)
			if len(claims) != 1 || !claims[0].matches(tc.voc) {
				t.Fatalf("DISCONNECT claims = %+v, want exactly one %+v", claims, tc.voc)
			}
			if st := e.willOutboxState(t, will); st != mqttWillPending {
				t.Fatalf("no eviction verdict may destroy a delayed Will, got %v", st)
			}
			if e.resident(e.sess) {
				t.Fatal("the displaced session must be evicted on both rows")
			}
		})
	}
}

// errMQTTInjectedLostStoreResponse models a landed store whose response was lost:
// a non-CAS failure, so saveWithDetail records the attempt as UNRESOLVED rather
// than definitely rejected.
var errMQTTInjectedLostStoreResponse = errors.New("mqtt test: injected lost store response")

// ---------------------------------------------------------------------------
// Coalescing and the cleanup handoff (plan test 9; M12, M13)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictCoalesces is plan test 9's first half: observations
// arriving while a worker runs are consumed by THAT worker — exactly one
// completion fires (M12), and the eviction it applies is computed from
// knowledge at least as new as every delivered observation.
func TestMQTTPersistEvictCoalesces(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevcoal")
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, false)

	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})
	e.deliverPersistObservation(t, succ)
	<-parked
	// A second, strictly newer observation while the worker is parked: it must
	// coalesce onto the running worker.
	e.deliverPersistObservation(t, succ+1)
	close(release)

	if !testAwaitEvictDone(t, done) {
		t.Fatal("the coalesced trigger must still evict")
	}
	select {
	case <-done:
		t.Fatal("exactly one worker may run: a second completion means a second worker")
	case <-time.After(500 * time.Millisecond):
	}
	if e.resident(e.sess) {
		t.Fatal("the session must be evicted")
	}
}

// TestMQTTPersistEvictCleanupHandoff is plan test 9's second half, made causal
// by the cleanup-entry seam: a worker exits busy-refused (gate held through its
// retries); AT its terminal-cleanup entry the gate is released and a strictly
// newer observation delivered — which declines to spawn, the flag still being
// held. The cleanup's atomic re-check must hand the trigger to the SAME worker,
// which loops and applies the eviction; clearing the flag without the re-check
// strands the trigger forever (M13).
func TestMQTTPersistEvictCleanupHandoff(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevhand")
	done := e.armEvictObserver()

	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})

	var handed atomic.Bool
	e.asm.mu.Lock()
	e.asm.testEvictCleanupEntry = func(h string) {
		if h != e.idHash || !handed.CompareAndSwap(false, true) {
			return
		}
		e.releaseSessionGate()
		e.deliverPersistObservation(t, succ+1)
	}
	e.asm.mu.Unlock()

	e.holdSessionGate()
	e.deliverPersistObservation(t, succ)

	if !testAwaitEvictDone(t, done) {
		t.Fatal("the trigger delivered at cleanup entry must be consumed by the same worker")
	}
	select {
	case <-done:
		t.Fatal("the handoff must loop the SAME worker, not spawn a second one")
	case <-time.After(500 * time.Millisecond):
	}
	if e.resident(e.sess) {
		t.Fatal("the handed-off trigger must evict")
	}
	if !handed.Load() {
		t.Fatal("fixture: the cleanup-entry seam never fired")
	}
}

// TestMQTTPersistEvictBusyExitConsumesOnlyItsTrigger pins the busy-exit
// accounting (holistic round 4): a busy-refused iteration decided NOTHING, so it
// consumes only the trigger it answered — never the newer record its load
// happened to return. Staged so the two levels differ: trigger N, loaded record
// N+1 (landed while the worker is parked pre-load), gate held through every
// retry; at cleanup entry the gate is released and record N+1's own DELAYED
// observation delivered — equal to the loaded sequence, so an implementation
// that credited the refused iteration with the loaded level reads it as already
// consumed and strands a genuine displacement's trigger, leaving the stale client
// serving indefinitely. The same worker must loop and apply the eviction.
func TestMQTTPersistEvictBusyExitConsumesOnlyItsTrigger(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevbusycons")
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, false)

	// Trigger N: a child-shaped record at N, observed while the gate is held.
	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})
	e.holdSessionGate()
	e.deliverPersistObservation(t, succ)
	<-parked

	// Record N+1 lands before the load runs; its observation is delayed.
	succ2 := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})

	var handed atomic.Bool
	e.asm.mu.Lock()
	e.asm.testEvictCleanupEntry = func(h string) {
		if h != e.idHash || !handed.CompareAndSwap(false, true) {
			return
		}
		e.releaseSessionGate()
		// The delayed observation of the record the refused iteration loaded:
		// EQUAL to the loaded sequence, strictly above the trigger.
		e.deliverPersistObservation(t, succ2)
	}
	e.asm.mu.Unlock()
	close(release)

	if !testAwaitEvictDone(t, done) {
		t.Fatal("the delayed observation must be consumed by the same worker, not stranded")
	}
	select {
	case <-done:
		t.Fatal("the handoff must loop the SAME worker, not spawn a second one")
	case <-time.After(500 * time.Millisecond):
	}
	if e.resident(e.sess) {
		t.Fatal("the handed-off trigger must evict the displaced session")
	}
	if succ2 <= succ {
		t.Fatal("fixture: the loaded record must sit strictly above the trigger")
	}
}

// TestMQTTPersistEvictNoResidentTriggerNotReplayed pins the trigger boundary
// (holistic round 3): an observation delivered while NO session is resident
// belongs to the no-local reconcile branch exclusively — in the remove→re-add
// window that branch deliberately does nothing — and must never be replayed by a
// lingering eviction worker against a re-added object. Staged causally at the
// cleanup-entry seam: the worker exhausts its gate deferral; at cleanup entry the
// session is removed, a strictly newer observation is delivered with none
// resident (it takes the no-local branch), and the object is re-added; the
// cleanup re-check must NOT hand that observation to the worker as a trigger.
func TestMQTTPersistEvictNoResidentTriggerNotReplayed(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevnoresid")
	done := e.armEvictObserver()

	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})

	var staged atomic.Bool
	e.asm.mu.Lock()
	e.asm.testEvictCleanupEntry = func(h string) {
		if h != e.idHash || !staged.CompareAndSwap(false, true) {
			return
		}
		// The remove→observe→re-add window, driven inside the worker's own
		// cleanup entry so the re-check provably runs after all three.
		e.asm.removeSession(e.sess, true)
		e.deliverPersistObservation(t, succ+1)
		e.asm.addSession(e.sess, true)
		e.releaseSessionGate()
	}
	e.asm.mu.Unlock()

	e.holdSessionGate()
	e.deliverPersistObservation(t, succ)

	if testAwaitEvictDone(t, done) {
		t.Fatal("an observation delivered with no resident session must not evict the re-added object")
	}
	if !e.resident(e.sess) {
		t.Fatal("the re-added session must survive the lingering worker")
	}
	if !staged.Load() {
		t.Fatal("fixture: the cleanup-entry seam never fired")
	}
}

// ---------------------------------------------------------------------------
// Abnormal-exit cleanup (plan test 14; M15)
// ---------------------------------------------------------------------------

// TestMQTTPersistEvictAbnormalExitPreFence is plan test 14a: a Goexit from the
// pre-fence park seam runs the deferred cleanup — flag cleared, counter
// decremented, completion observer still fired — and a subsequent observation
// spawns a FRESH worker whose eviction applies.
//
// The entry is deliberately RETAINED while the session is still resident, which is
// the opposite of what this test asserted before the session-record watch landed.
// An abnormal exit decided nothing, so it leaves evictLatest ahead of evictDecided
// — exactly the undecided trigger the ownership backstop re-fires — and pruning it
// here is what used to make a refused or killed eviction unrecoverable. What still
// must not leak is the flag and the counter, so those are asserted instead, and the
// prune is asserted where it now belongs: after the session leaves the maps.
func TestMQTTPersistEvictAbnormalExitPreFence(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevgoexit")
	done := e.armEvictObserver()

	succ := e.landRecord(t, func(ps *mqttPersistedSession) {
		e.sess.mu.Lock()
		ps.PWID = e.sess.wid
		e.sess.mu.Unlock()
	})

	var died atomic.Bool
	e.asm.mu.Lock()
	e.asm.testEvictPauseBeforeLoad = func(h string) {
		if h == e.idHash && died.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
	}
	e.asm.mu.Unlock()

	e.deliverPersistObservation(t, succ)
	if testAwaitEvictDone(t, done) {
		t.Fatal("the killed worker cannot have applied an eviction")
	}
	e.asm.mu.RLock()
	st, entryPresent := e.asm.reconcileWM[e.idHash]
	var running bool
	var inFlight, latest, decided uint64
	if st != nil {
		running, inFlight, latest, decided = st.evictRunning, st.inFlight, st.evictLatest, st.evictDecided
	}
	e.asm.mu.RUnlock()
	if !entryPresent {
		t.Fatal("the entry must survive an abnormal exit while the session is resident: it carries the undecided trigger the backstop re-fires")
	}
	if running || inFlight != 0 {
		t.Fatalf("the abnormal exit must clear the coalescing flag and the counter (running=%v inFlight=%d)", running, inFlight)
	}
	if latest <= decided {
		t.Fatalf("a killed worker decided nothing, so the trigger must stay undecided (evictLatest=%d evictDecided=%d)", latest, decided)
	}

	e.deliverPersistObservation(t, succ)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("a fresh observation must spawn a fresh worker that evicts")
	}
	if e.resident(e.sess) {
		t.Fatal("the fresh worker's eviction must apply")
	}
	// The eviction removed the session, which is where the prune now belongs.
	e.asm.mu.RLock()
	_, stillPresent := e.asm.reconcileWM[e.idHash]
	e.asm.mu.RUnlock()
	if stillPresent {
		t.Fatal("once the session leaves the maps the entry must be pruned")
	}
}

// TestMQTTPersistEvictAbnormalExitPostFence is plan test 14b, sequenced so each
// assertion proves what it claims. The session is UNBOUND with an ARMED
// void-revision gap — the state in which the dangerous synchronous handoff is
// actually due — and the worker dies at the post-fence seam while holding as.mu
// and the open fence.
//
//  1. The bounded completion-observer wait: a guard that ran the FULL
//     endRecordTx under as.mu clears the fence and then self-deadlocks in the
//     void-verdict handoff (which reacquires as.mu), so the observer misses this
//     deadline — a later fence probe alone would pass that mutant (M15b).
//  2. The NON-PERSISTING fence probe, released handoff-free: a leaked token
//     refuses it (M15a). It must not save — a save would marshal and credit the
//     armed gap, destroying step 3's assertion.
//  3. The periodic backstop owns the handoff the abandon release skipped:
//     reconcileResidentRecordState reaches flushVoidVerdictGap once the fence
//     reads closed, and both the credited revision and the durable nonce prove
//     it PERSISTED the gap rather than merely returning.
func TestMQTTPersistEvictAbnormalExitPostFence(t *testing.T) {
	t.Parallel()
	e := testNewEvictEnv(t, "pevpostfence")
	done := e.armEvictObserver()

	// Arm the void-revision gap on the unbound resident session.
	const nonce = "pev-void-nonce"
	e.sess.mu.Lock()
	if e.sess.c != nil {
		t.Fatal("fixture: this staging is unbound-only")
	}
	e.sess.voidedRegsRev++
	staged := e.sess.voidedRegsRev
	if e.sess.voidedRegNonces == nil {
		e.sess.voidedRegNonces = make(map[string]uint64)
	}
	e.sess.voidedRegNonces[nonce] = staged
	seq := e.sess.seq
	e.sess.mu.Unlock()

	var died atomic.Bool
	e.asm.mu.Lock()
	e.asm.testEvictPostFence = func(h string) {
		if h == e.idHash && died.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
	}
	e.asm.mu.Unlock()

	// Equality passes the callback's cheap filter; the decision reaches the
	// post-fence seam before its staleness refusal.
	e.deliverPersistObservation(t, seq)

	// 1. Bounded observer wait (never the suite timeout).
	if testAwaitEvictDone(t, done) {
		t.Fatal("the killed worker cannot have applied an eviction")
	}

	// 2. The fence must be free, proven by a non-persisting probe, released
	// handoff-free so the armed gap survives for step 3.
	tok, ok := e.sess.tryBeginRecordTx()
	if !ok {
		t.Fatal("the abnormal exit leaked the record fence")
	}
	if err := e.sess.abandonRecordTx(tok); err != nil {
		t.Fatalf("release the probe handoff-free: %v", err)
	}
	e.sess.mu.Lock()
	if e.sess.voidedRegsSavedRev >= staged {
		e.sess.mu.Unlock()
		t.Fatal("fixture: nothing may have credited the gap before the backstop runs")
	}
	e.sess.mu.Unlock()

	// 3. The periodic backstop persists the skipped handoff.
	e.asm.reconcileResidentRecordState(e.s)
	e.sess.mu.Lock()
	saved := e.sess.voidedRegsSavedRev
	e.sess.mu.Unlock()
	if saved < staged {
		t.Fatalf("the periodic backstop must persist the gap: saved=%d staged=%d", saved, staged)
	}
	ps := testLoadRecordLineage(t, e.testInflightEnv)
	found := false
	for _, n := range ps.VoidedRegs {
		if n == nonce {
			found = true
		}
	}
	if !found {
		t.Fatal("the staged nonce must be durable in the persisted record")
	}
}
