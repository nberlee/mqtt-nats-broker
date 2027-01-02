package mqtt

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

var (
	errDrainTestSaveFailed = errors.New("test: session save failed")
	errDrainTestNotYet     = errors.New("test: not yet")
)

// drainCheckFor polls until fn returns nil, or fails. Named apart from the
// fulltests harness's checkFor so both can exist in the same package.
func drainCheckFor(t testing.TB, totalWait, sleepDur time.Duration, fn func() error) {
	t.Helper()
	var err error
	for end := time.Now().Add(totalWait); time.Now().Before(end); {
		if err = fn(); err == nil {
			return
		}
		time.Sleep(sleepDur)
	}
	t.Fatalf("timed out after %v: %v", totalWait, err)
}

// drainTestSession builds a real session backed by an embedded server, so the
// record writes and JetStream lookups below are the production ones.
func drainTestSession(t *testing.T, clientID string) (*Server, *client, *mqttSession, *nats.Conn) {
	t.Helper()
	_, nc := runNATS(t)
	s := testRigServer(t, nc, "node1")

	c := s.createInternalAccountClient()
	asm, err := s.getOrCreateMQTTAccountSessionManager(c)
	if err != nil {
		t.Fatalf("getOrCreateMQTTAccountSessionManager: %v", err)
	}
	sess, _, err := asm.createOrRestoreSession(clientID, s.getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	// A real drain-recovery session reached PUBREL provisioning through a CONNECT that minted a
	// serving authority (issue #107 cutover); this env never CONNECTs, so install it here so the
	// claim-before-create provisioning has an authority to admit under.
	testInstallServingAuthority(t, asm, sess)
	// And its connection is ACCEPTED under it, as the CONNECT's accept loop records on the
	// connection and the session object (issue #107 7b): cancellations are staged against it.
	testAcceptRigConnection(t, asm, sess, c)
	return s, c, sess, nc
}

// addTestDrain registers a drain directly, which is what a session restored from a
// record holds before any recovery step runs.
func addTestDrain(sess *mqttSession, sid, durable, filter string, qos byte) *mqttDrain {
	d := &mqttDrain{
		cc: &ConsumerConfig{
			Durable:        durable,
			DeliverSubject: mqttSubPrefix + durable,
			FilterSubject:  mqttStreamSubjectPrefix + filter,
			AckPolicy:      AckExplicit,
		},
		qos: qos,
	}
	sess.mu.Lock()
	if sess.drains == nil {
		sess.drains = make(map[string]*mqttDrain)
	}
	if sess.drainByDur == nil {
		sess.drainByDur = make(map[string]*mqttDrain)
	}
	sess.drains[sid] = d
	sess.drainByDur[durable] = d
	sess.mu.Unlock()
	return d
}

func drainRegistered(sess *mqttSession, durable string) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.drainByDur[durable] != nil
}

// TestRecoveryDropsADrainOnlyWhenNothingNeedsItsGoneConsumer separates what a consumer's
// authoritative absence settles from what it does not. It ends a restored delivery no frame on this
// binding carried, which can never be offered again. It says nothing about a delivery this binding
// sent, whose PUBACK is still to come, nor about a reservation recovery could not classify: each
// keeps its identifier, and with it the drain.
func TestRecoveryDropsADrainOnlyWhenNothingNeedsItsGoneConsumer(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-gone-consumer")

	// No durable exists as a consumer, so every lookup says "gone".
	restored := func(dur string) *mqttPending {
		return mqttNewRestoredFastAllocation(dur, 7, mqttNewInflightNonce(), sess.gen)
	}
	addTestDrain(sess, "sid-unsent", "dur-unsent", "foo", 1)
	testTrackSource(sess, "dur-unsent", 7, 41, restored("dur-unsent"))
	addTestDrain(sess, "sid-sent", "dur-sent", "bar", 1)
	sent := restored("dur-sent")
	sent.fast.bound.Store(true)
	testTrackSource(sess, "dur-sent", 7, 42, sent)
	addTestDrain(sess, "sid-opaque", "dur-opaque", "baz", 1)
	opaque := &mqttPending{jsDur: "dur-opaque", sseq: 7, markerOpaque: true}
	sess.mu.Lock()
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	sess.pendingPublish[43] = opaque
	sess.mu.Unlock()

	sess.recoverDrains(c)

	if drainRegistered(sess, "dur-unsent") || testDeliveryStands(sess, 41) {
		t.Fatal("a delivery that was never sent here ends with its consumer, and the drain with it")
	}
	if !drainRegistered(sess, "dur-sent") || !testDeliveryStands(sess, 42) {
		t.Fatal("a delivery the client may hold keeps its identifier and its drain: its PUBACK is still to come")
	}
	if !drainRegistered(sess, "dur-opaque") || !testDeliveryStands(sess, 43) {
		t.Fatal("an unclassified reservation naming the durable keeps the drain: nothing says what it owes")
	}
}

// TestDrainRecoveryUndoesAFailedSave pins that a reconciliation which does not
// become durable does not linger in memory as if it had.
//
// Regression: recoverDrains mutated first and saved afterwards with no rollback,
// so a failed save left the session believing drains
// dropped while the record still carried them.
func TestDrainRecoveryUndoesAFailedSave(t *testing.T) {
	_, c, sess, _ := drainTestSession(t, "drain-rollback")

	addTestDrain(sess, "sid", "dur-gone", "foo", 1)
	testTrackSource(sess, "dur-gone", 5, 3, mqttNewRestoredFastAllocation("dur-gone", 5, mqttNewInflightNonce(), sess.gen))

	restore := setMQTTTestSessSaveHook(func(*mqttSession) error { return errDrainTestSaveFailed })
	sess.recoverDrains(c)
	restore()

	if !drainRegistered(sess, "dur-gone") {
		t.Fatal("a drop that was not persisted must be undone: the record still carries the drain")
	}

	// And with the save working, the same reconciliation applies.
	sess.recoverDrains(c)
	if drainRegistered(sess, "dur-gone") {
		t.Fatal("expected the drain to be dropped once the reconciliation persists")
	}
}

// TestDrainRecoveryOpensTheFenceBeforeMutating pins I8 for this path: the record
// transaction must be open before the first mutation, or another writer can
// observe — and persist — a reconciliation this one may still roll back.
//
// Regression: recoverDrains mutated under sess.mu and only then opened the fence.
func TestDrainRecoveryOpensTheFenceBeforeMutating(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-fence")

	addTestDrain(sess, "sid", "dur-gone", "foo", 1)
	testTrackSource(sess, "dur-gone", 5, 3, mqttNewRestoredFastAllocation("dur-gone", 5, mqttNewInflightNonce(), sess.gen))

	// Hold the fence as another writer would.
	held := sess.beginRecordTx()

	done := make(chan struct{})
	go func() {
		defer close(done)
		sess.recoverDrains(c)
	}()

	// While the fence is held, the reconciliation must be invisible. It may take
	// its JetStream lookups, but it may not touch the drain.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !testDeliveryStands(sess, 3) {
			t.Fatal("the delivery was ended while another transaction held the fence: the mutation happened outside the transaction")
		}
		if !drainRegistered(sess, "dur-gone") {
			t.Fatal("the drain was dropped while another transaction held the fence")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := sess.endRecordTx(held); err != nil {
		t.Fatalf("endRecordTx: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("recoverDrains did not complete after the fence was released")
	}
	if drainRegistered(sess, "dur-gone") {
		t.Fatal("expected the reconciliation to apply once it could open a transaction")
	}
}

// The per-consumer inactivity-timer SHEDDING mechanism (commitDrains reporting timed
// drains + clearDrainInactivityTimers re-issuing the create with a zeroed threshold)
// was DELETED in the issue #107 cutover: enrolled source consumers are now created with NO
// inactivity threshold from the outset (mqttClearConsumerInactivity), so a committed
// drain has nothing to shed and the un-cleared-drain state is unreachable through the
// production path. TestDrainClearsTheConsumerInactivityTimer, which built a drain on a
// manually timer'd consumer and asserted the shed, was retired with the mechanism. The
// surviving offline-survival property is asserted end-to-end by
// TestMQTTDrainSurvivesConsumerInactivityThreshold (safe-from-birth). The stream-forced
// limit, which no consumer config can escape, is still refused at runtime
// (drainingVerdictOf).

// TestDrainAmbiguousSaveKeepsTheAttemptedState pins the rule that separates a
// definite failure from an ambiguous one.
//
// save() records an ambiguous failure together with a DIGEST of the bytes it tried
// to store, and the readback later recognises those bytes and adopts the record's
// sequence. That is only sound while memory still holds them. A caller that rolls
// its mutation back on every error therefore leaves the session describing state
// the record may not have — and the next save overwrites what did land.
//
// Regression: every drain caller restored unconditionally, so an ambiguous write
// could restore a drain the record had already dropped, or drop a drain the
// record still carried.
func TestDrainAmbiguousSaveKeepsTheAttemptedState(t *testing.T) {
	_, c, sess, _ := drainTestSession(t, "ambiguous-save")

	addTestDrain(sess, "sid", "dur-gone", "foo", 1)
	testTrackSource(sess, "dur-gone", 5, 3, mqttNewRestoredFastAllocation("dur-gone", 5, mqttNewInflightNonce(), sess.gen))

	// A DEFINITE failure: nothing was stored, so the reconciliation is undone.
	restore := setMQTTTestSessSaveHook(func(*mqttSession) error { return errDrainTestSaveFailed })
	sess.recoverDrains(c)
	restore()
	if !drainRegistered(sess, "dur-gone") {
		t.Fatal("a definite failure must be rolled back")
	}

	// An AMBIGUOUS failure: the write may have landed, so the reconciliation stays. The delivery the
	// first pass ended is planted again, or the sweep would retire the drain before the drop.
	testTrackSource(sess, "dur-gone", 5, 3, mqttNewRestoredFastAllocation("dur-gone", 5, mqttNewInflightNonce(), sess.gen))
	restoreAmb := setMQTTTestSessStoreResultHook(func(_ *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if err == nil {
			return nil, errors.New("test: session record response lost")
		}
		return resp, err
	})
	// The readback is made unavailable too, so the reconciliation is observable
	// before it is resolved: this path now resolves an ambiguous write immediately
	// (see resolveUncertainNow), and a landed-response-lost write would otherwise
	// settle before the assertion runs.
	restoreRead := setMQTTTestLoadLastMsgHook(func(stream, subject string) error {
		if testSessionFamily(stream, subject) {
			return errors.New("test: readback unavailable")
		}
		return nil
	})
	sess.recoverDrains(c)
	restoreRead()
	restoreAmb()

	if !sess.isSeqUncertain() {
		t.Fatal("an ambiguous record write must leave the session unresolved")
	}
	if drainRegistered(sess, "dur-gone") {
		t.Fatal("an ambiguous write must KEEP the drop: the record may already carry it, and restoring here makes the next save overwrite what landed")
	}
}

// TestSubscribeAmbiguousSaveKeepsThePacketState pins the packet-level form of the
// same rule: a SUBSCRIBE whose final record write MAY have landed must not be
// rolled back.
//
// rollbackSubscribePacket restores the pre-packet membership and consumer maps and
// then re-persists them. If the failed write actually landed, that replaces the
// state the record may already hold. Which way memory has to be reconciled is not
// knowable until the readback classifies the write, so committing to "it did not
// land" at failure time is a guess — and if it did land, the subscriptions the stored
// record references are torn down underneath it.
func TestSubscribeAmbiguousSaveKeepsThePacketState(t *testing.T) {
	_, c, sess, _ := drainTestSession(t, "sub-ambiguous")

	// A membership the packet is about to add.
	filters := []*mqttFilter{{filter: "amb/topic", qos: 0}}

	restore := setMQTTTestSessStoreResultHook(func(_ *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if err == nil {
			return nil, errors.New("test: session record response lost")
		}
		return resp, err
	})
	tok := sess.beginRecordTx()
	err := sess.update(tok, filters, true)
	outcome := sess.classifySave(false, err)
	if terr := sess.endRecordTx(tok); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	restore()

	if err == nil {
		t.Fatal("this test needs the record write to fail")
	}
	if outcome != saveMaybeLanded {
		t.Fatalf("a lost response must classify as possibly-landed, got %v", outcome)
	}
	if !sess.isSeqUncertain() {
		t.Fatal("an ambiguous write must leave the session unresolved")
	}

	// The attempted membership must still be there: it is what the record may hold,
	// and what the readback will be asked to recognise.
	sess.mu.Lock()
	_, present := sess.subs["amb/topic"]
	sess.mu.Unlock()
	if !present {
		t.Fatal("the attempted membership was reverted after an ambiguous write: the record may already hold it, and only the readback can decide how memory reconciles")
	}
	_ = c
}

// TestSharedSubRollbackClassifiesItsOwnSave pins that rollbackSharedSub — itself a
// mutate-before-save caller — honours the outcome of its COMPENSATING write.
//
// It undoes the early membership persistence of a shared filter whose subscribe
// then failed, and does so through update(), which mutates the membership maps and
// only then persists them. So the same rule applies to it as to every other such
// caller, in both directions:
//
//   - DEFINITE failure: nothing was stored, so the record still holds the
//     previously persisted membership. The compensating mutation must be undone, or
//     memory and record disagree and a later save writes the wrong one.
//   - AMBIGUOUS failure: the record may already carry the rolled-back state, and
//     the readback is what decides how memory reconciles. The rollback must be KEPT
//     until it does.
//
// Both branches are covered: removing a newly-added membership, and restoring a
// re-SUBSCRIBE to its previous QoS.
func TestSharedSubRollbackClassifiesItsOwnSave(t *testing.T) {
	definiteFail := func() func() {
		return setMQTTTestSessSaveHook(func(*mqttSession) error { return errDrainTestSaveFailed })
	}
	ambiguousFail := func() func() {
		return setMQTTTestSessStoreResultHook(func(_ *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
			if err == nil {
				return nil, errors.New("test: session record response lost")
			}
			return resp, err
		})
	}

	t.Run("new membership, definite failure keeps it", func(t *testing.T) {
		_, c, sess, _ := drainTestSession(t, "rbshared-new-def")
		f := &mqttFilter{shared: true, group: "g1", filter: "rb/topic", qos: 1}
		sid := f.sessionKey()

		// The state the early persist left behind: the membership is present.
		sess.mu.Lock()
		sess.sharedSubs = map[string]mqttSharedMembership{sid: testSharedMembership(sid, 1)}
		sess.mu.Unlock()

		restore := definiteFail()
		tok := sess.beginRecordTx()
		_, _, err := sess.rollbackSharedSub(c, tok, f, true, false, mqttSharedMembership{}, false, 0)
		if terr := sess.endRecordTx(tok); terr != nil {
			t.Fatalf("endRecordTx: %v", terr)
		}
		restore()
		if err == nil {
			t.Fatal("this test needs the compensating write to fail")
		}

		sess.mu.Lock()
		_, present := sess.sharedSubs[sid]
		sess.mu.Unlock()
		if !present {
			t.Fatal("the compensating removal was left applied although its save definitely failed: " +
				"the record still holds the membership, so a later save would persist the wrong state")
		}
	})

	t.Run("new membership, ambiguous failure keeps the removal", func(t *testing.T) {
		_, c, sess, _ := drainTestSession(t, "rbshared-new-amb")
		f := &mqttFilter{shared: true, group: "g1", filter: "rb/topic", qos: 1}
		sid := f.sessionKey()

		sess.mu.Lock()
		sess.sharedSubs = map[string]mqttSharedMembership{sid: testSharedMembership(sid, 1)}
		sess.mu.Unlock()

		restore := ambiguousFail()
		tok := sess.beginRecordTx()
		_, _, err := sess.rollbackSharedSub(c, tok, f, true, false, mqttSharedMembership{}, false, 0)
		if terr := sess.endRecordTx(tok); terr != nil {
			t.Fatalf("endRecordTx: %v", terr)
		}
		restore()
		if err == nil {
			t.Fatal("this test needs the compensating write to fail")
		}
		if !sess.isSeqUncertain() {
			t.Fatal("an ambiguous write must leave the session unresolved")
		}

		sess.mu.Lock()
		_, present := sess.sharedSubs[sid]
		sess.mu.Unlock()
		if present {
			t.Fatal("the compensating removal was undone although the write may have landed: " +
				"the record may already omit it, and only the readback can decide how memory reconciles")
		}
	})

	t.Run("re-SUBSCRIBE, definite failure keeps the attempted QoS", func(t *testing.T) {
		_, c, sess, _ := drainTestSession(t, "rbshared-resub-def")
		f := &mqttFilter{shared: true, group: "g1", filter: "rb/topic", qos: 1}
		sid := f.sessionKey()

		// The attempted (upgraded) QoS is what the early persist stored.
		sess.mu.Lock()
		sess.sharedSubs = map[string]mqttSharedMembership{sid: testSharedMembership(sid, 1)}
		sess.mu.Unlock()

		restore := definiteFail()
		tok := sess.beginRecordTx()
		// priorExisted: the filter was subscribed at QoS 0 before this packet.
		_, _, err := sess.rollbackSharedSub(c, tok, f, true, true, testSharedMembership(sid, 0), false, 0)
		if terr := sess.endRecordTx(tok); terr != nil {
			t.Fatalf("endRecordTx: %v", terr)
		}
		restore()
		if err == nil {
			t.Fatal("this test needs the compensating write to fail")
		}

		sess.mu.Lock()
		got := sess.sharedSubs[sid].QoS
		sess.mu.Unlock()
		if got != 1 {
			t.Fatalf("shared QoS = %v, want the attempted 1: the restore to the prior QoS was left applied "+
				"although its save definitely failed, so memory disagrees with the record", got)
		}
	})
}

// TestSharedSubRollbackRefusedAtEntry covers rollbackSharedSub's already-uncertain
// case: an EARLIER ambiguous write in the same packet means its own compensating
// save is refused at entry.
//
// That refusal is a DEFINITE failure — nothing was stored — so the compensating
// mutation must be undone. Undoing it is also what leaves the earlier attempt's
// state in place, which is the state that attempt's readback will reconcile
// against. Reading the refusal as "may have landed" would keep a rollback that
// never reached the stream.
func TestSharedSubRollbackRefusedAtEntry(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "rbshared-refused")
	f := &mqttFilter{shared: true, group: "g1", filter: "rb/topic", qos: 1}
	sid := f.sessionKey()

	sess.mu.Lock()
	sess.sharedSubs = map[string]mqttSharedMembership{sid: testSharedMembership(sid, 1)}
	// An earlier write in this packet already left the session unresolved.
	testMarkUncertainLocked(sess, sess.seq, []byte(`{"earlier":"attempt"}`))
	sess.mu.Unlock()

	tok := sess.beginRecordTx()
	_, _, err := sess.rollbackSharedSub(c, tok, f, true, false, mqttSharedMembership{}, false, 0)
	if terr := sess.endRecordTx(tok); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	if err == nil {
		t.Fatal("a save must be refused while an earlier write is unresolved")
	}

	sess.mu.Lock()
	_, present := sess.sharedSubs[sid]
	sess.mu.Unlock()
	if !present {
		t.Fatal("a compensating write refused at entry stored nothing, so its mutation must be undone: " +
			"leaving it applied discards the state the earlier ambiguous write's readback reconciles against")
	}
}

// TestPersistedRecordOmitsOnlyAMarkedDrain pins which fact authorizes the builder to leave a
// drain out of the record, and it is deliberately BOTH directions.
//
// Emptiness alone must NOT: an unresolved reservation can still name a durable no known delivery
// needs, and once a save has omitted the entry a sibling broker's orphan
// sweep deletes the consumer — which no local decision to postpone retirement reaches. So
// the authority is the owned retirement transition's mark, set before its own save.
//
// I3 is unchanged by that, and this test is what says so: the save that omits the entry is
// still the one the retirement rides on, so the durable is unreferenced BEFORE it is
// deleted.
func TestPersistedRecordOmitsOnlyAMarkedDrain(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "empty-drain")

	d := addTestDrain(sess, "sid", "dur-empty", "foo", 1)

	// Nothing needs it, but nothing that owns the retirement has decided: no mark, so the
	// reference must SURVIVE. This is the direction that keeps the sweep out.
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("persisting the emptied drain: %v", err)
	}
	if n := testPersistedDrainCount(t, sess); n != 1 {
		t.Fatalf("an empty but UNMARKED drain must still be named, got %d: emptiness is not "+
			"authority to un-name a durable, and a sibling sweep deletes what no record references", n)
	}

	// Now the owned transition's mark, which is what the omitting save is allowed to act on.
	sess.mu.Lock()
	marked := sess.markRemovalIfEligibleLocked(d, mqttOutboundEntitlement{})
	sess.mu.Unlock()
	if !marked {
		t.Fatal("the fixture must reach an ELIGIBLE mark, or the omission below proves nothing")
	}
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("persisting the marked drain: %v", err)
	}
	if n := testPersistedDrainCount(t, sess); n != 0 {
		t.Fatalf("a MARKED drain must be omitted, got %d: this is the save the retirement "+
			"rides on, so the durable has to be unreferenced before it is deleted (I3)", n)
	}
}

// testPersistedDrainCount reports how many drains the STORED record carries.
func testPersistedDrainCount(t *testing.T, sess *mqttSession) int {
	t.Helper()
	subject := mqttSessStreamSubjectPrefix + sess.domainTk + sess.idHash
	smsg, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err != nil || smsg == nil {
		t.Fatalf("loading the persisted session record: %v", err)
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		t.Fatalf("decoding the persisted session record: %v", err)
	}
	return len(ps.Drains)
}

// atomicOnceBool is a mutex-free flag for hooks that run on other goroutines.
type atomicOnceBool struct{ v atomic.Bool }

func (a *atomicOnceBool) set(b bool) { a.v.Store(b) }
func (a *atomicOnceBool) get() bool  { return a.v.Load() }

// TestSubscribeAmbiguousIsSettledForward is the whole-packet arm of the settlement
// contract: a SUBSCRIBE whose final save is AMBIGUOUS keeps its state, and the
// resolver makes exactly those bytes durable.
//
// The packet used to be rolled back whenever a readback found the record still at the
// base sequence — which is not evidence that the write died, only that it has not
// committed YET. Undoing there is what let a late-committing proposal be read later
// as not-ours. So the state stands, with or without a SUBACK: the
// client was told nothing and must reconcile on reconnect, and this is exactly the
// outcome a landed original with a lost response would have produced.
//
// Mutation M1: revert the at-base arm to clearing the uncertainty and the packet's
// filter is neither in memory nor in the record.
func TestSubscribeAmbiguousIsSettledForward(t *testing.T) {
	_, _, sess, _ := drainTestSession(t, "sub-notland")

	// A membership the packet adds, persisted so there is a base sequence.
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	sess.mu.Lock()
	sess.subs = map[string]byte{"already.there": 1}
	sess.mu.Unlock()
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("persisting the pre-packet membership: %v", err)
	}

	sess.mu.Lock()
	baseSeq := sess.seq
	sess.mu.Unlock()

	// A consumer the packet created. It is referenced by the membership the packet is
	// about to persist, so settling the write forward is precisely what keeps it
	// legitimate rather than orphaned.
	packetDur := "pkt_" + nuid.Next()
	if _, err := sess.jsa.createDurableConsumer(&CreateConsumerRequest{
		Stream: mqttStreamName,
		Config: ConsumerConfig{
			Durable:        packetDur,
			DeliverSubject: mqttSubPrefix + packetDur,
			FilterSubject:  mqttStreamSubjectPrefix + "packet.filter",
			AckPolicy:      AckExplicit,
			AckWait:        time.Minute,
			MaxAckPending:  1024,
		},
	}); err != nil {
		t.Fatalf("creating the packet's consumer: %v", err)
	}
	sess.mu.Lock()
	sess.subs["packet.filter"] = 1
	if sess.cons == nil {
		sess.cons = make(map[string]*ConsumerConfig)
	}
	sess.cons["packet.filter"] = &ConsumerConfig{Durable: packetDur, DeliverSubject: mqttSubPrefix + packetDur}
	sess.mu.Unlock()

	// The packet's write neither lands nor resolves, so the retained state is
	// observable while the session is unresolved.
	var suppressing atomicOnceBool
	restoreRead := setMQTTTestLoadLastMsgHook(func(stream, subject string) error {
		if testSessionFamily(stream, subject) && suppressing.get() {
			return errors.New("test: readback unavailable")
		}
		return nil
	})
	suppressing.set(true)
	mqttTestSessStoreSuppressV.Store(true)
	tok := sess.beginRecordTx()
	err := sess.save(tok)
	outcome := sess.classifySave(false, err)
	if terr := sess.endRecordTx(tok); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	mqttTestSessStoreSuppressV.Store(false)
	if outcome != saveMaybeLanded {
		t.Fatalf("expected an ambiguous outcome, got %v", outcome)
	}

	sess.mu.Lock()
	_, kept := sess.subs["packet.filter"]
	sess.mu.Unlock()
	if !kept {
		t.Fatal("the packet's membership must be kept while the write is unresolved")
	}

	// The record is still at the base sequence — which settles nothing, so the
	// resolver re-attempts the packet's own bytes.
	suppressing.set(false)
	restoreRead()
	res, rerr := sess.resolveUncertainWrite()
	if rerr != nil {
		t.Fatalf("resolveUncertainWrite: %v", rerr)
	}
	if res != mqttUncertainOurs {
		t.Fatalf("resolution = %v, want ours: the re-attempt arbitrates the ambiguity", res)
	}

	sess.mu.Lock()
	_, stillThere := sess.subs["packet.filter"]
	_, prior := sess.subs["already.there"]
	seqAfter := sess.seq
	sess.mu.Unlock()
	if !stillThere || !prior {
		t.Fatal("the packet's state is kept: the resolver settles the write forward rather than undoing it")
	}
	if sess.isSeqUncertain() {
		t.Fatal("a landed re-attempt must leave the session resolved and writable")
	}
	if seqAfter <= baseSeq {
		t.Fatalf("the re-attempt must advance the record (sequence %v, base %v)", seqAfter, baseSeq)
	}

	// The decisive observable: the RECORD carries the packet's filter. Under the old
	// arm it carried neither the filter nor any write at all.
	stored := testPersistedSubs(t, sess)
	if _, durable := stored["packet.filter"]; !durable {
		t.Fatal("the settled record must carry the packet's filter: the ambiguity is resolved by making those exact bytes durable")
	}
	if _, keptPrior := stored["already.there"]; !keptPrior {
		t.Fatal("the settled record must still carry the pre-packet membership")
	}

	// And the consumer the packet created is still there, referenced by that record.
	if ci, lerr := sess.jsa.lookupConsumer(mqttStreamName, packetDur); lerr != nil || ci == nil {
		t.Fatalf("the packet's consumer must survive with the membership that names it: %v", lerr)
	}
}

// testPersistedSubs returns the subscription map from the STORED session record.
func testPersistedSubs(t *testing.T, sess *mqttSession) map[string]byte {
	t.Helper()
	subject := mqttSessStreamSubjectPrefix + sess.domainTk + sess.idHash
	smsg, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err != nil || smsg == nil {
		t.Fatalf("loading the persisted session record: %v", err)
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		t.Fatalf("decoding the persisted session record: %v", err)
	}
	return ps.Subs
}

// TestResolveUncertainNowDetachesAForeignSession is finding 5: an immediate
// resolution that finds a FOREIGN record must hand the session to the
// ownership-aware path, not merely report the verdict.
//
// The stale client stays bound otherwise, and that is the harmful part: it still
// holds c.mqtt.sess, so it goes on publishing, subscribing and acking against a
// session whose record is no longer ours to write, and its own close path would act on
// that state too.
func TestResolveUncertainNowDetachesAForeignSession(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "foreign-now")

	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	// The session must be RESIDENT, or the eviction assertion below is vacuous:
	// drainTestSession creates the session but does not register it.
	asm := sess.asm
	if asm == nil {
		t.Fatal("the session must belong to an account manager")
	}
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[sess.id] = sess
	if asm.sessByHash == nil {
		asm.sessByHash = make(map[string]*mqttSession)
	}
	asm.sessByHash[sess.idHash] = sess
	asm.mu.Unlock()
	if testMQTTResidentSessionOrNil(asm, sess.id) != sess {
		t.Fatal("precondition: the session must be resident before the resolver runs")
	}

	sess.mu.Lock()
	sess.c = c
	baseSeq := sess.seq
	// An attempted write whose digest will NOT match whatever is stored.
	planted := []byte(`{"attempted":"ours"}`)
	testMarkUncertainLocked(sess, baseSeq, planted)
	sess.mu.Unlock()

	// The foreign write below is also an observation the record watch acts on: its eviction
	// worker is a SECOND legitimate disposer of the same record, and when it decides first it
	// detaches and evicts the session itself, leaving the resolver's disposal nothing to do. This
	// test pins the resolver's disposal, so the watch is held for this client until the verdict
	// has been asserted (as the cross-tenure witness holds it), and released before the
	// server's shutdown.
	evictHold := make(chan struct{})
	var releaseOnce sync.Once
	releaseEvict := func() { releaseOnce.Do(func() { close(evictHold) }) }
	asm.mu.Lock()
	asm.testEvictPauseBeforeLoad = func(h string) {
		if h == sess.idHash {
			<-evictHold
		}
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		releaseEvict()
		asm.mu.Lock()
		asm.testEvictPauseBeforeLoad = nil
		asm.mu.Unlock()
	})

	// Somebody else advances the record with different content.
	subject := mqttSessStreamSubjectPrefix + sess.domainTk + sess.idHash
	if _, err := sess.jsa.storeMsg(subject, 0, []byte(`{"owner":"someone-else"}`)); err != nil {
		t.Fatalf("foreign write: %v", err)
	}

	if res := sess.resolveUncertainNow(c); res != mqttUncertainForeign {
		t.Fatalf("resolution = %v, want foreign", res)
	}

	sess.mu.Lock()
	bound := sess.c
	uncertain := sess.seqUncertain
	// Read with the flag, so a failure says whether the write still pending is the one planted
	// above or a later one.
	pending := testDescribePendingWriteLocked(sess, planted)
	sess.mu.Unlock()
	if bound != nil {
		t.Fatal("a foreign verdict must DETACH the stale client: left bound, the periodic resolver skips this session " +
			"and the close path can act on state this broker may no longer write")
	}
	if uncertain {
		t.Fatalf("a foreign verdict resolves the session's uncertainty: the record is settled and "+
			"is not ours, which is decided without identifying whoever wrote it (pending write: %s)", pending)
	}
	if resident := testMQTTResidentSessionOrNil(sess.asm, sess.id); resident == sess {
		t.Fatal("a foreign verdict must evict the session so a later CONNECT rebuilds from the authoritative record")
	}
	// Detaching alone is not enough: the client still holds c.mqtt.sess and would go
	// on publishing, subscribing and acking against an evicted session while another
	// broker is authoritative. The connection has to be closed.
	drainCheckFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if !c.isClosed() {
			return errors.New("the stale connection is still open")
		}
		return nil
	})
}

// testMQTTResidentSessionOrNil returns the resident session for id, or nil.
func testMQTTResidentSessionOrNil(asm *mqttAccountSessionManager, id string) *mqttSession {
	if asm == nil {
		return nil
	}
	asm.mu.RLock()
	defer asm.mu.RUnlock()
	return asm.sessions[id]
}

// TestUncertainRetrySkipsAnOpenRecordTransaction is finding 1: the periodic
// resolver must not settle an ambiguity whose writer is still mid-transaction.
//
// save() publishes seqUncertain BEFORE it returns, so between that and the writer's
// classifySave/retainOnLanded there is a window in which the session looks
// resolvable but is not. Resolving inside it is silently destructive twice over: the
// writer then reads its own ambiguous error as DEFINITE (isSeqUncertain is false
// again) and rolls back a mutation that may have landed, and any continuation it
// registers afterwards lands in a list nobody will ever consume.
//
// The record transaction is exactly the interval over which mark-classify-register
// is atomic, so the resolver waits for it.
func TestUncertainRetrySkipsAnOpenRecordTransaction(t *testing.T) {
	t.Parallel()
	s, c, sess, _ := drainTestSession(t, "retry-fence")
	asm := sess.asm
	if asm == nil {
		t.Fatal("the session must belong to an account manager")
	}
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	// The pass only walks RESIDENT sessions.
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[sess.id] = sess
	asm.mu.Unlock()

	// Simulate a writer that is inside its transaction and has just had save() mark
	// the session uncertain — the exact mid-flight state.
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	testMarkUncertainLocked(sess, sess.seq, []byte(`{"attempted":"mid-flight"}`))
	sess.mu.Unlock()

	// The periodic pass must leave it alone.
	asm.reconcileResidentRecordState(s)

	if !sess.isSeqUncertain() {
		t.Fatal("the resolver settled an ambiguity while its writer held the record transaction: " +
			"the writer will now read its own ambiguous error as definite and roll back a mutation that may have landed")
	}

	// Once the writer is done, the pass resolves it normally.
	if terr := sess.endRecordTx(tok); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	asm.reconcileResidentRecordState(s)
	if sess.isSeqUncertain() {
		t.Fatal("with no transaction open the resolver must settle the session")
	}
	_ = c
}

// TestResolutionIsOneRecordTransaction pins the protocol the resolver now follows:
// deciding, clearing the uncertainty and running the retained continuations are ONE
// record-state transition, with the fence held throughout.
//
// Each of the three parts fails differently if they are not atomic. Observing "no
// transaction is open" and then resolving is a check-then-act, because an
// off-read-loop finalizer takes the fence in between and its save publishes
// seqUncertain before returning. Clearing the uncertainty and only then running the
// continuations lets another writer interleave with the state they reconcile. And a
// continuation that opens a transaction of its own would deadlock against the
// resolver holding it — which is why continuations receive the resolver's token.
// The at-base arm settles by RE-ATTEMPTING the attempt's bytes, which is itself a
// write under that same fence.
func TestResolutionIsOneRecordTransaction(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "resolve-atomic")
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}

	sess.mu.Lock()
	baseSeq := sess.seq
	testMarkUncertainLocked(sess, baseSeq, []byte(`{"attempted":"never-landed"}`))
	sess.mu.Unlock()

	var (
		ran        atomicOnceBool
		fenceHeld  atomicOnceBool
		tokenWorks atomicOnceBool
	)
	sess.retainOnLanded(func(tok recordTx) {
		ran.set(true)
		// The fence must be HELD while this runs: no other writer may open one, so the
		// state this continuation reconciles cannot be observed or persisted by anyone
		// else between the decision and the reconciliation.
		if _, ok := sess.tryBeginRecordTx(); !ok {
			fenceHeld.set(true)
		} else {
			t.Error("another writer could open the record fence during resolution: " +
				"the reconciliation is not atomic with the decision that authorized it")
		}
		// And the token it was handed must actually authorize a write, which is what
		// lets a continuation persist without opening (and deadlocking on) its own fence.
		if err := sess.save(tok); err == nil {
			tokenWorks.set(true)
		} else {
			t.Errorf("the continuation's token did not authorize a write: %v", err)
		}
	})

	res, err := sess.resolveUncertainWrite()
	if err != nil {
		t.Fatalf("resolveUncertainWrite: %v", err)
	}
	if res != mqttUncertainOurs {
		t.Fatalf("resolution = %v, want ours", res)
	}
	if !ran.get() {
		t.Fatal("the landed continuation never ran")
	}
	if !fenceHeld.get() {
		t.Fatal("the fence was not held across the reconciliation")
	}
	if !tokenWorks.get() {
		t.Fatal("the continuation's token was not usable for a write")
	}

	// The fence is released afterwards, and the session is resolved.
	if tok, ok := sess.tryBeginRecordTx(); !ok {
		t.Fatal("the resolver must release the fence when it finishes")
	} else if terr := sess.endRecordTx(tok); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	if sess.isSeqUncertain() {
		t.Fatal("the session must be resolved")
	}

	// Resolution is single-flight per attempt: a second pass is a no-op, so it can
	// neither re-run continuations nor mistake a record its own predecessor advanced
	// for a foreign one.
	if res2, err2 := sess.resolveUncertainWrite(); err2 != nil || res2 != mqttUncertainOurs {
		t.Fatalf("a second resolution must be a no-op, got %v err=%v", res2, err2)
	}
}

// TestResolutionRefusesWhileAnotherTransactionIsOpen pins that the resolver never
// waits for the fence, and never resolves without it.
//
// A caller may already hold a transaction on its own goroutine — the SUBSCRIBE
// packet does, and resolves before returning — so blocking would deadlock the
// readLoop against itself. Refusing is safe because an unresolved session can make
// no progress anyway: the periodic pass and the redelivery clocks retry.
func TestResolutionRefusesWhileAnotherTransactionIsOpen(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "resolve-busy")
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	sess.mu.Lock()
	testMarkUncertainLocked(sess, sess.seq, []byte(`{"attempted":"busy"}`))
	sess.mu.Unlock()

	held := sess.beginRecordTx()
	done := make(chan mqttUncertainResolution, 1)
	go func() {
		res, _ := sess.resolveUncertainWrite()
		done <- res
	}()
	select {
	case res := <-done:
		if res != mqttUncertainUnresolved {
			t.Fatalf("resolution = %v, want unresolved: it must refuse rather than resolve without the fence", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the resolver BLOCKED on the fence: a caller that already holds one on this goroutine would deadlock")
	}
	if !sess.isSeqUncertain() {
		t.Fatal("a refused resolution must leave the session unresolved")
	}
	if terr := sess.endRecordTx(held); terr != nil {
		t.Fatalf("endRecordTx: %v", terr)
	}
	// And it succeeds once the fence is free.
	if res, err := sess.resolveUncertainWrite(); err != nil || res != mqttUncertainOurs {
		t.Fatalf("resolution after release = %v err=%v", res, err)
	}
}

// TestForeignDispositionIsOwnershipGated pins that foreign disposition cannot
// damage a replacement session installed by a competing CONNECT.
//
// A foreign verdict means the record is not ours, so this object must go. (Not that
// another owner holds it — nothing here establishes one; issue #86.)
// But eviction by client ID is not safe on its own: a CONNECT can have already
// evicted this object and installed a restored replacement under the same ID, and an
// unconditional delete then removes THAT — leaving a live connection with a session
// no map knows about. Identity is the only safe predicate, and the ownership gate is
// what keeps the decision and the removal from straddling such a CONNECT.
func TestForeignDispositionIsOwnershipGated(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "foreign-gate")
	asm := sess.asm
	if asm == nil {
		t.Fatal("the session must belong to an account manager")
	}

	// A REPLACEMENT is resident under the same client ID, as a CONNECT that already
	// rebuilt from the authoritative record would have left things.
	replacement, _, err := asm.createOrRestoreSession("foreign-gate", (&Server{opts: &Options{MQTT: MQTTOpts{StreamReplicas: 1}}}).getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	if replacement == sess {
		t.Fatal("this test needs a distinct replacement session object")
	}
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	if asm.sessByHash == nil {
		asm.sessByHash = make(map[string]*mqttSession)
	}
	asm.sessions[replacement.id] = replacement
	asm.sessByHash[replacement.idHash] = replacement
	asm.mu.Unlock()

	// The stale object disposes of itself.
	sess.mu.Lock()
	sess.c = c
	sess.mu.Unlock()
	sess.disposeForeignSession(c, mqttDisposalOwnershipUnsettled)

	// The replacement must be untouched: the stale disposition may only remove
	// itself.
	if got := testMQTTResidentSessionOrNil(asm, "foreign-gate"); got != replacement {
		t.Fatalf("the replacement session was evicted by a stale foreign disposition (resident=%p want=%p): "+
			"removal by client ID deletes whatever is there, so a CONNECT that already installed a replacement loses it",
			got, replacement)
	}
	asm.mu.RLock()
	byHash := asm.sessByHash[replacement.idHash]
	asm.mu.RUnlock()
	if byHash != replacement {
		t.Fatal("the replacement's by-hash entry was removed by a stale foreign disposition")
	}

	// And the stale connection is closed, whichever resolver found it foreign.
	drainCheckFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if !c.isClosed() {
			return errors.New("the stale connection is still open")
		}
		return nil
	})
}

// TestPeriodicForeignVerdictClosesTheBoundClient pins that the PERIODIC resolver
// disposes of a foreign session exactly as the immediate one does.
//
// That pass now examines bound sessions, so a foreign verdict there leaves a live
// connection whose c.mqtt.sess points at an evicted object — free to publish and ack
// against a session whose record this broker may no longer write — unless it is closed. Both resolvers must
// go through one disposition path; that they used to differ is exactly the bug.
func TestPeriodicForeignVerdictClosesTheBoundClient(t *testing.T) {
	t.Parallel()
	s, c, sess, _ := drainTestSession(t, "foreign-periodic")
	asm := sess.asm
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("initial save: %v", err)
	}
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[sess.id] = sess
	asm.mu.Unlock()

	sess.mu.Lock()
	sess.c = c
	testMarkUncertainLocked(sess, sess.seq, []byte(`{"attempted":"ours"}`))
	sess.mu.Unlock()

	// A competing write advances the record with different content. It makes the record NOT
	// OURS, which is all the resolver reads from it — no successor is demonstrated (issue #86).
	subject := mqttSessStreamSubjectPrefix + sess.domainTk + sess.idHash
	if _, err := sess.jsa.storeMsg(subject, 0, []byte(`{"owner":"someone-else"}`)); err != nil {
		t.Fatalf("foreign write: %v", err)
	}

	asm.reconcileResidentRecordState(s)

	sess.mu.Lock()
	bound := sess.c
	sess.mu.Unlock()
	if bound != nil {
		t.Fatal("the periodic resolver must detach a foreign session's client")
	}
	drainCheckFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if !c.isClosed() {
			return errors.New("the bound connection is still open")
		}
		return nil
	})
}

// TestForeignDispositionRefusesWhileTheGateIsHeld is the deterministic form of the
// ownership-gate requirement: no concurrency needed, just a held gate.
//
// A held gate means a CONNECT is in progress. Disposing anyway races it directly, so
// the disposition must do NOTHING — not detach, not evict, not discard the deferred
// close, not cancel the expiry timer, not close the client.
func TestForeignDispositionRefusesWhileTheGateIsHeld(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "gate-held")
	asm := sess.asm
	if asm == nil {
		t.Fatal("the session must belong to an account manager")
	}
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[sess.id] = sess
	if asm.pendingExpiries == nil {
		asm.pendingExpiries = make(map[string]mqttPendingExpiry)
	}
	asm.pendingExpiries[sess.idHash] = mqttPendingExpiry{timer: time.NewTimer(time.Hour), token: 1}
	asm.mu.Unlock()

	// deferDisconnect detaches the client itself, so the binding is (re)established
	// after it: this test needs both a recorded obligation AND a bound client.
	if !sess.deferDisconnect(&mqttDeferredDisconnect{}) {
		t.Fatal("could not record a deferred disconnect action")
	}
	sess.mu.Lock()
	sess.c = c
	sess.mu.Unlock()

	// A CONNECT holds the gate.
	asm.mu.Lock()
	if asm.sessLocked == nil {
		asm.sessLocked = make(map[string]struct{})
	}
	asm.sessLocked[sess.id] = struct{}{}
	asm.mu.Unlock()

	sess.disposeForeignSession(c, mqttDisposalOwnershipUnsettled)

	sess.mu.Lock()
	bound := sess.c
	sess.mu.Unlock()
	if bound != c {
		t.Fatal("a disposition that could not take the ownership gate detached the client anyway, racing the CONNECT that holds it")
	}
	if testMQTTResidentSessionOrNil(asm, sess.id) != sess {
		t.Fatal("a gate-refused disposition evicted the session anyway")
	}
	asm.mu.RLock()
	_, timerLives := asm.pendingExpiries[sess.idHash]
	asm.mu.RUnlock()
	if !timerLives {
		t.Fatal("a gate-refused disposition cancelled the expiry timer anyway")
	}
	if c.isClosed() {
		t.Fatal("a gate-refused disposition closed the connection anyway")
	}
	sess.mu.Lock()
	stillDeferred := sess.deferredDisconnect != nil
	sess.mu.Unlock()
	if !stillDeferred {
		t.Fatal("a gate-refused disposition discarded the deferred close anyway: " +
			"that obligation belongs to whoever holds the gate")
	}
}

// TestForeignDispositionSparesARenboundClient is the deterministic form of the
// client-identity requirement.
//
// A disposition decided for one connection must not tear down a DIFFERENT one that
// has since taken the session over — and it must refuse before touching anything,
// or it destroys the current session's deferred obligation on its way to deciding
// it had no business there.
func TestForeignDispositionSparesARenboundClient(t *testing.T) {
	t.Parallel()
	_, oldClient, sess, _ := drainTestSession(t, "rebound")
	asm := sess.asm
	newClient := (&Server{opts: &Options{MQTT: MQTTOpts{StreamReplicas: 1}}, quitCh: make(chan struct{})}).createInternalAccountClient()

	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[sess.id] = sess
	if asm.pendingExpiries == nil {
		asm.pendingExpiries = make(map[string]mqttPendingExpiry)
	}
	asm.pendingExpiries[sess.idHash] = mqttPendingExpiry{timer: time.NewTimer(time.Hour), token: 1}
	asm.mu.Unlock()

	// deferDisconnect detaches the client, so record the obligation first and then
	// bind the NEW client — a different one from the one being disposed of.
	if !sess.deferDisconnect(&mqttDeferredDisconnect{}) {
		t.Fatal("could not record a deferred disconnect action")
	}
	sess.mu.Lock()
	sess.c = newClient
	sess.mu.Unlock()

	sess.disposeForeignSession(oldClient, mqttDisposalOwnershipUnsettled)

	sess.mu.Lock()
	bound := sess.c
	stillDeferred := sess.deferredDisconnect != nil
	sess.mu.Unlock()
	if bound != newClient {
		t.Fatal("a disposition decided for the OLD connection detached the one that had since taken the session over")
	}
	if newClient.isClosed() {
		t.Fatal("a disposition decided for the OLD connection closed the new one")
	}
	if testMQTTResidentSessionOrNil(asm, sess.id) != sess {
		t.Fatal("a disposition decided for the OLD connection evicted a session the new one owns")
	}
	asm.mu.RLock()
	_, timerLives := asm.pendingExpiries[sess.idHash]
	asm.mu.RUnlock()
	if !timerLives {
		t.Fatal("a disposition decided for the OLD connection cancelled the REPLACEMENT session's expiry timer")
	}
	if !stillDeferred {
		t.Fatal("the refusal came AFTER discarding the deferred close: the current session's obligation " +
			"was destroyed by a caller that then decided it had no business here")
	}
}

// TestStaleDispositionSparesAReplacementExpiryTimer pins that the expiry timer, which
// is keyed by CLIENT HASH rather than by session object, is only cancelled when the
// identity-checked removal actually applies.
//
// Cancelling it first — before knowing whether this object is still resident —
// silently disarms a replacement session's finite-expiry deadline. The fallback
// sweep re-arms it on its next pass, so the state is not immortal; what is lost is
// the deadline guarantee, and the session lingers past the interval it was promised.
func TestStaleDispositionSparesAReplacementExpiryTimer(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "expiry-replacement")
	asm := sess.asm

	replacement, _, err := asm.createOrRestoreSession("expiry-replacement", (&Server{opts: &Options{MQTT: MQTTOpts{StreamReplicas: 1}}}).getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	if replacement == sess {
		t.Fatal("this test needs a distinct replacement session object")
	}
	asm.mu.Lock()
	if asm.sessions == nil {
		asm.sessions = make(map[string]*mqttSession)
	}
	asm.sessions[replacement.id] = replacement
	if asm.pendingExpiries == nil {
		asm.pendingExpiries = make(map[string]mqttPendingExpiry)
	}
	// The REPLACEMENT's deadline, keyed by the hash the stale object shares.
	asm.pendingExpiries[replacement.idHash] = mqttPendingExpiry{timer: time.NewTimer(time.Hour), token: 1}
	asm.mu.Unlock()

	sess.mu.Lock()
	sess.c = c
	sess.mu.Unlock()
	sess.disposeForeignSession(c, mqttDisposalOwnershipUnsettled)

	asm.mu.RLock()
	_, timerLives := asm.pendingExpiries[replacement.idHash]
	asm.mu.RUnlock()
	if !timerLives {
		t.Fatal("a stale disposition cancelled the REPLACEMENT session's expiry timer: the timer is keyed by client hash, " +
			"so it must only be cancelled when the identity-checked removal actually applies — otherwise that session loses its " +
			"expiry deadline and lingers until the periodic sweep re-arms it")
	}
	if testMQTTResidentSessionOrNil(asm, sess.id) != replacement {
		t.Fatal("the replacement must remain resident")
	}
}
