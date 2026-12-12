//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A SETTLED parked action — its write resolved, its discard put back by a clear that timed out
// draining — is left on an unbound resident with nothing to re-drive it, so the next CONNECT
// meets it. A resume that bound over it left the predecessor's Will on an object every later
// removal dropped (issue #238). The resume now re-drives it through its owner, which discharges
// the Will: a live session then resumes, an ENDED one is discarded and starts fresh.
//
// A DELAYED Will is enqueued with its close-anchored deadline, so the anchor decides it: the
// resume's own acceptance suppresses one still inside its delay, and one whose delay had run
// out is published.
//
// Mutation: skip the settled re-drive and no arm sees the Will (each resumes over it, and the
// bind refuses the CONNECT).
func TestResumeOverASettledParkedActionDischargesItsWillOnce(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interval    uint32
		closedAgo   time.Duration
		wantPresent bool
		delayed     bool
		fireIn      time.Duration
		wantWill    bool
	}{
		{name: "a live session resumes", interval: 3600, closedAgo: 10 * time.Second, wantPresent: true, wantWill: true},
		{name: "an ended session is retired", interval: 60, closedAgo: 2 * time.Minute, wantWill: true},
		{name: "a delayed Will inside its delay is suppressed by the resume", interval: 3600,
			closedAgo: 10 * time.Second, wantPresent: true, delayed: true, fireIn: 30 * time.Second},
		{name: "a delayed Will past its delay is published", interval: 3600,
			closedAgo: 10 * time.Second, wantPresent: true, delayed: true, fireIn: -time.Second, wantWill: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			wc, wr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "parked-watcher", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer wc.Close()
			testMQTTReadConnAckV5(t, wr)
			testMQTTSubV5(t, wc, wr, 1, []mqttV5SubFilter{{topic: "parked/will", opts: 0}})

			id := "parked-resume"
			ci := &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(3600)}
			c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
			testMQTTReadConnAckV5(t, r)
			asm := testMQTTGetAccountSessionManager(t, s, "parked-watcher")
			c.Close()
			sess := testAwaitClosedResident(t, asm, id)

			// The state a settled re-park leaves: unbound, resolved, the close's lifetime on the
			// action and not on the session.
			sess.mu.Lock()
			sess.disconnectedAt = 0
			sess.deferredDisconnect = &mqttDeferredDisconnect{
				disconnectedAt: time.Now().Add(-tc.closedAgo).Unix(),
				expiryInterval: tc.interval,
				willDeadline:   time.Now().Add(-time.Second).UnixNano(),
				willSessionSeq: sess.seq,
				willSessEpoch:  asm.sessStreamEpoch,
				willGen:        sess.gen,
				will: &mqttWill{
					topic:   []byte("parked/will"),
					subject: []byte("parked.will"),
					message: []byte("parked-will"),
				},
			}
			uncertain := sess.seqUncertain
			action := sess.deferredDisconnect
			sess.mu.Unlock()
			var enqueued chan *mqttWillOutbox
			if uncertain {
				t.Fatal("fixture: the parked action must be settled")
			}
			if tc.delayed {
				account, ok := s.serviceAccountForWill()
				if !ok {
					t.Fatal("fixture: the service account must be established for a delayed Will")
				}
				anchor := testArmWillAnchor(t, asm, id)
				sess.mu.Lock()
				action.willDelayed, action.willAccount, action.willAnchor = true, account, anchor
				action.willDeadline = time.Now().Add(tc.fireIn).UnixNano()
				sess.mu.Unlock()
				enqueued = make(chan *mqttWillOutbox, 4)
				asm.mu.Lock()
				asm.testEnqueueStore = func(subject string, expectSeq uint64, rec *mqttWillOutbox) (uint64, error) {
					enqueued <- rec
					return asm.jsa.storeWillOutboxCAS(subject, expectSeq, rec)
				}
				asm.mu.Unlock()
				t.Cleanup(func() {
					asm.mu.Lock()
					asm.testEnqueueStore = nil
					asm.mu.Unlock()
				})
			}

			ci.cleanStart = false
			c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
			defer c2.Close()
			present, rc, _ := testMQTTReadConnAckV5(t, r2)
			if rc != mqttConnAckRCConnectionAccepted || present != tc.wantPresent {
				t.Fatalf("CONNACK rc=%x present=%v, want accepted with present=%v", rc, present, tc.wantPresent)
			}
			if tc.delayed {
				// The discharge enqueued the Will with its close-anchored deadline, and the anchor
				// decides it: the resume's acceptance, landed before that deadline, cancels it.
				var rec *mqttWillOutbox
				select {
				case rec = <-enqueued:
				case <-time.After(10 * time.Second):
					t.Fatal("the resume never enqueued the parked delayed Will")
				}
				if rec.FireAt != action.willDeadline {
					t.Fatalf("the enqueued Will fires at %d, want its close-anchored deadline %d", rec.FireAt, action.willDeadline)
				}
				if !tc.wantWill {
					if v, _ := asm.decideFromAnchor(rec); v != mqttAnchorCancel {
						t.Fatalf("the anchor decides %v for a Will whose resume was accepted inside its delay, want cancel", v)
					}
				}
			}
			if tc.wantWill {
				testMQTTReadPublishV5(t, wr, "parked/will", []byte("parked-will"))
			}
			testMQTTExpectNothing(t, wr)
			sess.mu.Lock()
			left := sess.deferredDisconnect
			sess.mu.Unlock()
			if left != nil {
				t.Fatalf("the CONNECT left the predecessor's action parked: %+v", left)
			}
		})
	}
}

// testSettledParkEnv is a server with a watcher subscribed to the parked Will's topic and a
// resident, unbound session whose record carries no disconnect stamp, the state a close parked
// on an unresolved write leaves: the close's lifetime lives on the action alone.
type testSettledParkEnv struct {
	o    *Options
	s    *Server
	asm  *mqttAccountSessionManager
	sess *mqttSession
	ci   *mqttV5ConnInfo
	wr   *mqttReader
}

func testNewSettledParkEnv(t *testing.T, id string) *testSettledParkEnv {
	t.Helper()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	wc, wr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id + "-watcher", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { wc.Close() })
	testMQTTReadConnAckV5(t, wr)
	testMQTTSubV5(t, wc, wr, 1, []mqttV5SubFilter{{topic: "parked/will", opts: 0}})
	ci := &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	asm := testMQTTGetAccountSessionManager(t, s, id+"-watcher")
	c.Close()
	sess := testAwaitClosedResident(t, asm, id)
	ci.cleanStart = false
	return &testSettledParkEnv{o: o, s: s, asm: asm, sess: sess, ci: ci, wr: wr}
}

// endedAction is a no-override finite close that ended two minutes ago, owing an immediate Will.
func (e *testSettledParkEnv) endedAction() *mqttDeferredDisconnect {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	return &mqttDeferredDisconnect{
		disconnectedAt: time.Now().Add(-2 * time.Minute).Unix(),
		expiryInterval: 60,
		willDeadline:   time.Now().Add(-time.Second).UnixNano(),
		willSessionSeq: e.sess.seq,
		willSessEpoch:  e.asm.sessStreamEpoch,
		willGen:        e.sess.gen,
		will: &mqttWill{
			topic:   []byte("parked/will"),
			subject: []byte("parked.will"),
			message: []byte("parked-will"),
		},
	}
}

func (e *testSettledParkEnv) recordSeq(t *testing.T) uint64 {
	t.Helper()
	smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.sess.idHash)
	if err != nil || smsg == nil {
		t.Fatalf("load the session record: %v", err)
	}
	return smsg.Sequence
}

// refusedBusy connects and requires the busy refusal (0x89).
func (e *testSettledParkEnv) refusedBusy(t *testing.T) {
	t.Helper()
	c, r := testMQTTConnectV5(t, e.ci, e.o.MQTT.Host, e.o.MQTT.Port)
	defer c.Close()
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonServerBusy || present {
		t.Fatalf("a discard that could not complete must refuse the CONNECT as busy: rc=%x present=%v", rc, present)
	}
}

// assertStillParked requires the same resident and its action, the record standing with no
// disconnect written to it, and no Will. A nonzero seq also requires the record unwritten: the
// unresolved door's own resolution re-attempts its write, so that arm passes zero.
func (e *testSettledParkEnv) assertStillParked(t *testing.T, action *mqttDeferredDisconnect, seq uint64) {
	t.Helper()
	e.asm.mu.RLock()
	resident := e.asm.sessions[e.ci.clientID] == e.sess
	e.asm.mu.RUnlock()
	e.sess.mu.Lock()
	left := e.sess.deferredDisconnect
	e.sess.mu.Unlock()
	if !resident || left != action {
		t.Fatalf("a refused discard must leave the resident and its action: resident %v, action %+v", resident, left)
	}
	if seq != 0 {
		if got := e.recordSeq(t); got != seq {
			t.Fatalf("a refused discard wrote the record: sequence %d, was %d", got, seq)
		}
	}
	if ps, _ := testLoadSessRecordByHash(t, e.asm, e.sess.idHash); ps == nil {
		t.Fatal("a refused discard deleted the record")
	}
	testMQTTExpectNothing(t, e.wr)
}

// retryFresh connects and requires a fresh session and the parked Will exactly once (wantWill).
func (e *testSettledParkEnv) retryFresh(t *testing.T, wantWill bool) {
	t.Helper()
	c, r := testMQTTConnectV5(t, e.ci, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted || present {
		t.Fatalf("the retry must start a fresh session: rc=%x present=%v", rc, present)
	}
	if wantWill {
		testMQTTReadPublishV5(t, e.wr, "parked/will", []byte("parked-will"))
	}
	testMQTTExpectNothing(t, e.wr)
}

// A settled parked action is re-driven through its owner once per CONNECT. A discard that cannot
// complete because the incarnation does not drain re-parks, and the CONNECT is refused with the
// resident, the action and the record as they were; the retry, once it drains, discards and
// starts fresh with the Will delivered once.
//
// Mutation: resume without re-driving and the refused CONNECT is accepted instead.
func TestASettledParkedDiscardThatCannotDrainRefusesTheConnect(t *testing.T) {
	for _, unresolved := range []bool{false, true} {
		name := "settled"
		if unresolved {
			name = "unresolved at entry"
		}
		t.Run(name, func(t *testing.T) {
			prev := mqttIncarnationDrainTimeout.Get()
			mqttIncarnationDrainTimeout.Set(300 * time.Millisecond)
			t.Cleanup(func() { mqttIncarnationDrainTimeout.Set(prev) })
			e := testNewSettledParkEnv(t, "park-drain")
			action := e.endedAction()
			if unresolved {
				e.sess.mu.Lock()
				seq := e.sess.seq
				e.sess.mu.Unlock()
				testMarkUncertain(e.sess, seq, testRecordBody(t, e.sess))
				if !e.sess.deferDisconnect(action) {
					t.Fatal("fixture: park the action on the unresolved write")
				}
			} else {
				e.sess.mu.Lock()
				e.sess.deferredDisconnect = action
				e.sess.mu.Unlock()
			}
			seq := e.recordSeq(t)
			e.sess.mu.Lock()
			tr := e.sess.leases
			e.sess.mu.Unlock()
			held, ok := tr.acquire()
			if !ok {
				t.Fatal("fixture: an outstanding lease must be acquirable")
			}
			e.refusedBusy(t)
			held.release()
			if unresolved {
				seq = 0
			}
			e.assertStillParked(t, action, seq)
			e.retryFresh(t, true)
		})
	}
}

// THE DISCRIMINATOR. A record-backed discard gives up the old object only once its teardown
// claim is won or superseded. A claim that cannot be established (the boundary's authority read,
// the claim's ledger read, or its fresh authority reread failing) leaves the object, its record
// and its parked action as they were: the discard used to reset the object before it claimed,
// and a failure after that reset removed the object and left an unmarked record with no
// disconnect stamp, which a restore resumed as the expired generation on the very CONNECT that
// discharged its Will. Every such read fails during the first CONNECT, which must re-drive the
// discard exactly once, through the unresolved door or the settled one, and be refused.
//
// Mutations: reset before the claim and the CONNECT resumes the expired session; re-drive again
// after the unresolved door re-parks and that arm reads the boundary twice.
func TestAnUnclaimableDiscardBoundaryKeepsTheParkedSession(t *testing.T) {
	for _, failAt := range []string{"boundary authority", "claim ledger", "claim authority reread"} {
		for _, unresolved := range []bool{false, true} {
			name := failAt + "/settled"
			if unresolved {
				name = failAt + "/unresolved at entry"
			}
			t.Run(name, func(t *testing.T) { testUnclaimableDiscard(t, failAt, unresolved) })
		}
	}
}

func testUnclaimableDiscard(t *testing.T, failAt string, unresolved bool) {
	e := testNewSettledParkEnv(t, "park-unclaimable")
	action := e.endedAction()
	if unresolved {
		e.sess.mu.Lock()
		seq := e.sess.seq
		e.sess.mu.Unlock()
		testMarkUncertain(e.sess, seq, testRecordBody(t, e.sess))
		if !e.sess.deferDisconnect(action) {
			t.Fatal("fixture: park the action on the unresolved write")
		}
	} else {
		e.sess.mu.Lock()
		e.sess.deferredDisconnect = action
		e.sess.mu.Unlock()
	}
	e.sess.mu.Lock()
	gen, idHash := e.sess.gen, e.sess.idHash
	e.sess.mu.Unlock()
	ledgerSubj := mqttGenLedgerSubject(idHash, gen)
	authSubj := mqttOutboundAuthoritySubject(idHash)

	var failing, failNextAuth atomic.Bool
	var reads, failed atomic.Int32
	failing.Store(true)
	e.asm.mu.Lock()
	e.asm.testBoundaryAuthority = func(id string, load mqttAuthorityLoad) mqttAuthorityLoad {
		if id != e.ci.clientID || !failing.Load() {
			return load
		}
		reads.Add(1)
		if failAt == "boundary authority" {
			failed.Add(1)
			return mqttAuthorityLoad{status: mqttOutboundIndeterminate}
		}
		return load
	}
	e.asm.mu.Unlock()
	point := func(id, at string) {
		if id == e.ci.clientID && at == "before-announce" && failAt == "claim authority reread" && failing.Load() {
			failNextAuth.Store(true)
		}
	}
	mqttTestTeardownClaimPointV.Store(&point)
	load := func(_, subject string) error {
		if !failing.Load() {
			return nil
		}
		if (failAt == "claim ledger" && subject == ledgerSubj) ||
			(subject == authSubj && failNextAuth.CompareAndSwap(true, false)) {
			failed.Add(1)
			return errors.New("test: the store did not answer")
		}
		return nil
	}
	mqttTestLoadLastMsgHookV.Store(&load)
	t.Cleanup(func() {
		mqttTestLoadLastMsgHookV.Store(nil)
		mqttTestTeardownClaimPointV.Store(nil)
		e.asm.mu.Lock()
		e.asm.testBoundaryAuthority = nil
		e.asm.mu.Unlock()
	})

	seq := e.recordSeq(t)
	e.refusedBusy(t)
	failing.Store(false)
	if failed.Load() == 0 {
		t.Fatalf("fixture: the %s read was never reached", failAt)
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("one CONNECT must re-drive the discard exactly once, got %d boundary reads", n)
	}
	if unresolved {
		seq = 0
	}
	e.assertStillParked(t, action, seq)
	e.sess.mu.Lock()
	sameGen := e.sess.gen == gen
	e.sess.mu.Unlock()
	if !sameGen {
		t.Fatal("a claim that could not be established re-minted the object")
	}
	e.retryFresh(t, true)
}

// A SYNTHETIC discard (interval 0, no Will) parked for an already-overdue finite record keeps the
// record's lifetime: the owner never writes a synthetic discard's zero, so a refused discard
// leaves a finite deadline the expiry sweep can still reclaim, and the retry starts fresh with no
// Will.
func TestASyntheticParkedDiscardKeepsTheRecordsFiniteLifetime(t *testing.T) {
	prev := mqttIncarnationDrainTimeout.Get()
	mqttIncarnationDrainTimeout.Set(300 * time.Millisecond)
	t.Cleanup(func() { mqttIncarnationDrainTimeout.Set(prev) })
	e := testNewSettledParkEnv(t, "park-synthetic")
	closedAt := time.Now().Add(-2 * time.Minute).Unix()
	e.sess.mu.Lock()
	e.sess.disconnectedAt, e.sess.expiryInterval = closedAt, 60
	e.sess.mu.Unlock()
	if err := testSessSave(t, e.sess); err != nil {
		t.Fatalf("fixture: persist the overdue finite record: %v", err)
	}
	action := &mqttDeferredDisconnect{disconnectedAt: closedAt}
	e.sess.mu.Lock()
	e.sess.deferredDisconnect = action
	e.sess.mu.Unlock()
	seq := e.recordSeq(t)
	e.sess.mu.Lock()
	tr := e.sess.leases
	e.sess.mu.Unlock()
	held, ok := tr.acquire()
	if !ok {
		t.Fatal("fixture: an outstanding lease must be acquirable")
	}
	e.refusedBusy(t)
	held.release()
	e.assertStillParked(t, action, seq)
	ps, _ := testLoadSessRecordByHash(t, e.asm, e.sess.idHash)
	if ps == nil || ps.Clean || ps.ExpiryInterval != 60 || ps.DisconnectedAt != closedAt {
		t.Fatalf("a refused synthetic discard changed the record's finite lifetime: %+v", ps)
	}
	e.retryFresh(t, false)
}

// AN AMBIGUOUS CLAIM. The claim's commit is sent, its reply is lost and its record readback
// fails, so the claim's own invocation cannot tell whether it landed: the discard returns the
// object intact and the CONNECT is refused with the action parked. A retry then classifies it
// without the first nonce: if it landed, the boundary reads the authority no longer serving the
// retired generation (superseded), the discard gives up the object and its owner discharges
// the Will once, and the marked record restores as a fresh session; if it never landed, the
// retry's own claim wins. Either way: one Will, Session Present false.
func TestAnAmbiguousTeardownClaimIsClassifiedByTheRetry(t *testing.T) {
	for _, landed := range []bool{true, false} {
		name := "the claim landed"
		if !landed {
			name = "the claim never landed"
		}
		t.Run(name, func(t *testing.T) {
			e := testNewSettledParkEnv(t, "park-ambiguous")
			action := e.endedAction()
			e.sess.mu.Lock()
			e.sess.deferredDisconnect = action
			idHash := e.sess.idHash
			e.sess.mu.Unlock()
			recordSubj := mqttSessStreamSubjectPrefix + e.asm.domainTk + idHash

			var armed, readbackLost atomic.Bool
			armed.Store(true)
			commit := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
				if tr.Attempt == nil || tr.Attempt.Kind != mqttTransitionTeardownClaim ||
					tr.Attempt.ID != e.ci.clientID || !armed.CompareAndSwap(true, false) {
					return send()
				}
				if landed {
					if _, err := send(); err != nil {
						t.Errorf("fixture: the claim must land: %v", err)
					}
				}
				readbackLost.Store(true)
				return 0, errors.New("test: the reply to the teardown claim was lost")
			}
			e.asm.jsa.testTransitionCommit.Store(&commit)
			load := func(_, subject string) error {
				if subject == recordSubj && readbackLost.CompareAndSwap(true, false) {
					return errors.New("test: the record readback did not answer")
				}
				return nil
			}
			mqttTestLoadLastMsgHookV.Store(&load)
			t.Cleanup(func() {
				e.asm.jsa.testTransitionCommit.Store(nil)
				mqttTestLoadLastMsgHookV.Store(nil)
			})

			e.refusedBusy(t)
			if armed.Load() {
				t.Fatal("fixture: the teardown claim was never submitted")
			}
			e.sess.mu.Lock()
			left := e.sess.deferredDisconnect
			e.sess.mu.Unlock()
			if left != action {
				t.Fatalf("an ambiguous claim must leave the parked action: %+v", left)
			}
			testMQTTExpectNothing(t, e.wr)
			e.retryFresh(t, true)
		})
	}
}

// A teardown claim over an ABSENT authority is superseded when the lifecycle registry positively
// records the generation's lifecycle retired: a peer adopted a landed claim's marker, finished the
// teardown and reclaimed the lifecycle, so nothing is left to claim. Read as indeterminate, a
// discard that keeps its object would refuse every CONNECT for a generation already gone. An
// absent authority over a lifecycle the registry does not record retired stays indeterminate.
//
// Mutation: drop the registry check and the reclaimed arm reads indeterminate.
func TestAnAbsentAuthorityOverARetiredLifecycleSupersedesTheClaim(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	asm := testMQTTGetGlobalASM(t, s)
	id := fmt.Sprintf("absent-retired-%d", time.Now().UnixNano())

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	gen := testSessionGenOf(t, s, id)
	testMQTTDisconnect(t, c, nil)
	c.Close()
	idHash, epoch := getHash(id), asm.sessStreamEpoch
	l, _, ok := mqttParseGenToken(gen)
	if !ok {
		t.Fatalf("fixture: generation %q does not parse", gen)
	}
	shard := mqttLifecycleRegistryShardFor(idHash)
	// The registry's own record, not a derived standing: the authority ABSENT and the lifecycle
	// classified retired in its registry shard.
	testDriveRetirement(t, s, asm, func() error {
		if al := asm.jsa.loadOutboundAuthority(id, epoch); al.status != mqttOutboundAbsent {
			return fmt.Errorf("the authority still reads %v", al.status)
		}
		if !asm.jsa.lifecycleRetired(epoch, idHash, l) {
			return fmt.Errorf("lifecycle %d is not recorded retired", l)
		}
		return nil
	})

	claim := func(g string) mqttTeardownClaim {
		sess := mqttSessionCreate(&asm.jsa, id, idHash, g, 1, _EMPTY_, _EMPTY_, s.getOpts())
		sess.asm = asm
		sess.mu.Lock()
		ps := sess.buildPersistedSessionLocked()
		sess.mu.Unlock()
		tok := sess.beginRecordTx()
		defer func() { _ = sess.endRecordTx(tok) }()
		al := asm.jsa.loadOutboundAuthority(id, epoch)
		if al.status != mqttOutboundAbsent {
			t.Fatalf("fixture: the authority reads %v, want absent", al.status)
		}
		_, _, outcome, _ := sess.claimTeardown(tok, &ps, 1, sess.wid, al,
			mqttRetirementRequest{Gen: g, Reason: mqttRetireSessionEnd})
		return outcome
	}
	if got := claim(gen); got != mqttTeardownClaimSuperseded {
		t.Fatalf("a claim over an absent authority and a retired lifecycle reads %v, want superseded", got)
	}
	// The control: a VALID token on the registry's next, unallocated lifecycle.
	reg := asm.jsa.loadLifecycleRegistryShard(epoch, shard)
	if reg.status != mqttOutboundValid || reg.rec == nil {
		t.Fatalf("fixture: the registry shard reads %v", reg.status)
	}
	unallocated, terr := mqttGenToken(reg.rec.Next, 1)
	if terr != nil {
		t.Fatalf("fixture: build an unallocated generation token: %v", terr)
	}
	if st := reg.rec.classify(idHash, reg.rec.Next); st != mqttLifecycleUnallocated {
		t.Fatalf("fixture: lifecycle %d classifies %v, want unallocated", reg.rec.Next, st)
	}
	if got := claim(unallocated); got != mqttTeardownClaimIndeterminate {
		t.Fatalf("a claim over an absent authority and an unallocated lifecycle reads %v, want indeterminate", got)
	}
}

// testAwaitClosedResident waits for the client ID's resident object to have finished its close:
// unbound AND its client-ID gate free, both read under as.mu then sess.mu. Unbound alone is not
// enough: the close stamps and saves a finite session under the gate after unbinding it.
func testAwaitClosedResident(t *testing.T, asm *mqttAccountSessionManager, id string) *mqttSession {
	t.Helper()
	var sess *mqttSession
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		asm.mu.RLock()
		defer asm.mu.RUnlock()
		sess = asm.sessions[id]
		if sess == nil {
			return fmt.Errorf("the session is not resident")
		}
		if _, gated := asm.sessLocked[id]; gated {
			return fmt.Errorf("the close still holds the client-ID gate")
		}
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.c != nil {
			return fmt.Errorf("the session still serves the first connection")
		}
		return nil
	})
	return sess
}
