//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

// issue #31's arbitration over REAL replicated JetStream.
//
// Every other test of the conditional create runs against one embedded stream, where the
// expected-last-subject-sequence check is a single-writer store check. That is NOT the
// path that matters here: on a replicated stream the check runs in
// checkMsgHeadersPreClusteredProposal, BEFORE the proposal, against applied state plus an
// in-process map of accepted expected-subject proposals — a different mechanism from the
// single-writer store check, and the one a real deployment runs. Whether a given loser is
// refused by the applied state or by that map is an interleaving: the free-running tests assert
// the property itself, and the MeetBeforeApply tests hold the cluster's routes to pin the map.
//
// So these assert on a Replicas=3 $MQTT_sess with two real brokers in front of it.

// testClusterFreshSession builds the object a broker holds after finding NO record for a
// client: sequence 0, a fresh incarnation, no lineage — what both sides of a create x
// create race start from.
func testClusterFreshSession(t *testing.T, s *Server, clientID string) *mqttSession {
	t.Helper()
	asm := s.mqtt.sessmgr.sessions[globalAccountName]
	if asm == nil {
		t.Fatal("the broker has no account session manager yet")
	}
	sess := mqttSessionCreate(&asm.jsa, clientID, getHash(clientID),
		mqttNewSessGen(), 0, _EMPTY_, _EMPTY_, s.getOpts())
	sess.asm = asm
	sess.domainTk = asm.domainTk
	return sess
}

// TestMQTTTakeoverCreateRaceReplicated is B1 on the path B1 is actually about.
//
// Two brokers both find no record for one client and both create. Before issue #31 the create
// carried no CAS header, so both landed, the later apply won under MaxMsgsPer:1, and the
// earlier broker's acknowledged record was erased with no rejection anywhere — a silent
// loss of a session's subscriptions, consumers and lifetime grant. With the header at
// sequence 0 exactly one create is admitted and the other is definitively rejected.
//
// The discriminators are all three together: exactly one save succeeds, the loser's error
// is a definite CAS rejection (so it KNOWS, rather than believing it owns the session),
// and the survivor's record is the winner's own bytes.
func TestMQTTTakeoverCreateRaceReplicated(t *testing.T) {
	c := testNewJetStreamCluster(t, 3)
	b0 := c.startBroker(t, 0)
	defer b0.cleanup()
	b1 := c.startBroker(t, 1)
	defer b1.cleanup()

	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)

	const cid = "cluster-create-race"
	sessA := testClusterFreshSession(t, b0.s, cid)
	sessB := testClusterFreshSession(t, b1.s, cid)

	// Both CAS on "the subject must currently be empty", released together from a barrier.
	//
	// The barrier only makes both goroutines runnable, so which check refuses the loser is
	// scheduling: the write in process (10164) or, if the winner has been applied, the stored
	// record (10071). This test therefore leaves the code unasserted and pins the property under
	// free scheduling. TestMQTTTakeoverRecordWritesMeetBeforeApplyReplicated holds the first
	// write unapplied and pins the in-process refusal itself.
	var (
		dA, dB     mqttSessSaveDetail
		errA, errB error
		start      = make(chan struct{})
		done       sync.WaitGroup
	)
	done.Add(2)
	go func() { defer done.Done(); <-start; dA, errA = testSaveDetail(t, sessA) }()
	go func() { defer done.Done(); <-start; dB, errB = testSaveDetail(t, sessB) }()
	close(start)
	done.Wait()

	won, lost := 0, 0
	for _, e := range []error{errA, errB} {
		if e == nil {
			won++
		} else {
			lost++
		}
	}
	if won != 1 || lost != 1 {
		t.Fatalf("exactly one create may be admitted from an empty subject, got %d won / %d lost "+
			"(A=%v B=%v): two winners means the record was erased silently", won, lost, errA, errB)
	}

	// The loser must KNOW. A create that failed for some other reason would leave the
	// broker believing it owns a session it never persisted.
	loserDetail, loserErr := dA, errA
	winner := sessB
	if errB != nil {
		loserDetail, loserErr, winner = dB, errB, sessA
	}
	if !mqttIsRecordCASRejection(loserDetail.rawErr) {
		t.Fatalf("the losing create must be a definite CAS rejection, got %v (%v)",
			loserDetail.rawErr, loserErr)
	}

	// And the surviving record is the winner's, at the winner's own sequence.
	asm := b0.s.mqtt.sessmgr.sessions[globalAccountName]
	smsg, lerr := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid))
	if lerr != nil || smsg == nil {
		t.Fatalf("the winner's record must be on the subject: %v", lerr)
	}
	winner.mu.Lock()
	wonSeq, wonWID := winner.seq, winner.wid
	winner.mu.Unlock()
	if smsg.Sequence != wonSeq {
		t.Fatalf("the surviving record is at %v, the winner was acknowledged at %v",
			smsg.Sequence, wonSeq)
	}
	ps := &mqttPersistedSession{}
	if uerr := json.Unmarshal(smsg.Data, ps); uerr != nil {
		t.Fatalf("decode the surviving record: %v", uerr)
	}
	if ps.WID != wonWID {
		t.Fatalf("the surviving record carries identity %q, the winner minted %q: "+
			"the winner's bytes were replaced", ps.WID, wonWID)
	}
}

// TestMQTTTakeoverSupersededClaimReplicated is the stomp, on replicated JetStream.
//
// Broker A owns the session. Broker B holds a stale view and runs a clean-start discard:
// its teardown claim is superseded, and before issue #31 it went on to an accept save framed
// at sequence 0 — which landed unconditionally and erased A's record inside one leader
// term. Here the claim must report superseded and the create that used to follow it must
// be refused, with A's record byte-identical afterwards.
func TestMQTTTakeoverSupersededClaimReplicated(t *testing.T) {
	c := testNewJetStreamCluster(t, 3)
	b0 := c.startBroker(t, 0)
	defer b0.cleanup()
	b1 := c.startBroker(t, 1)
	defer b1.cleanup()

	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)

	const cid = "cluster-superseded"
	asm0 := b0.s.mqtt.sessmgr.sessions[globalAccountName]

	// B's view, taken before A moves the record. Accepted the way a CONNECT is (issue #133), so
	// its generation is its lifecycle's and the authority serves it.
	sessB := testClusterFreshSession(t, b1.s, cid)
	testAcceptRigConnection(t, b1.s.mqtt.sessmgr.sessions[globalAccountName], sessB, b1.s.createInternalAccountClient())
	if _, err := testSaveDetail(t, sessB); err != nil {
		t.Fatalf("B's first create: %v", err)
	}

	// A takes the session over off that same base.
	sessA := testClusterFreshSession(t, b0.s, cid)
	sessB.mu.Lock()
	base := sessB.seq
	sessB.mu.Unlock()
	sessA.mu.Lock()
	sessA.seq = base
	sessA.mu.Unlock()
	if _, err := testSaveDetail(t, sessA); err != nil {
		t.Fatalf("A's takeover: %v", err)
	}
	before, beforeSeq := testClusterRecord(t, asm0, cid)

	// B's discard now claims a base that is no longer current.
	if err := sessB.clear(false); !errors.Is(err, errMQTTClearSuperseded) {
		t.Fatalf("B's claim must be reported superseded, got %v", err)
	}
	// clear() re-minted B at sequence 0 without detaching it, which is exactly the state
	// that used to produce the unconditional create.
	sessB.mu.Lock()
	reset := sessB.seq
	sessB.mu.Unlock()
	if reset != 0 {
		t.Fatalf("clear() must re-mint at sequence 0, got %v", reset)
	}
	if _, err := testSaveDetail(t, sessB); err == nil {
		t.Fatal("the superseded broker's create must be REJECTED: landing it erases A's record")
	}

	after, afterSeq := testClusterRecord(t, asm0, cid)
	if afterSeq != beforeSeq || after.WID != before.WID {
		t.Fatalf("A's record was displaced: %q@%v -> %q@%v",
			before.WID, beforeSeq, after.WID, afterSeq)
	}
}

// testHeldTakeoverRig is two brokers in front of one replicated cluster whose routes can be
// held. Both brokers' NATS connections enter at the $MQTT_sess leader's node: a write entering
// anywhere else would wait on a held route before the leader could admit it.
type testHeldTakeoverRig struct {
	c       *testJetStreamCluster
	routes  *testClusterRouteHold
	leader  *testJSClusterNode
	brokers [2]*testClusterBroker
}

func testNewHeldTakeoverRig(t *testing.T) *testHeldTakeoverRig {
	t.Helper()
	r := &testHeldTakeoverRig{routes: newTestClusterRouteHold(t)}
	r.c = testNewJetStreamClusterWith(t, 3, testGlobalAccount, r.routes.nodeOpts)
	r.c.startBroker(t, 0) // creates the streams, so that there is a leader to connect to
	r.leader = r.c.waitStreamLeader(t, testGlobalAccount, mqttSessStreamName)
	for i := range r.brokers {
		r.brokers[i] = r.c.startBroker(t, slices.Index(r.c.nodes, r.leader))
	}
	r.c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
	return r
}

// hold holds the routes and returns the release, with the leader's term at the hold.
func (r *testHeldTakeoverRig) hold(t *testing.T) (release func(), term uint64) {
	t.Helper()
	for i, b := range r.brokers {
		if at := b.nc.ConnectedServerName(); at != r.leader.name {
			t.Fatalf("broker %d is connected to %q, not to the stream leader %q\n%s", i, at, r.leader.name, r.c.describe())
		}
	}
	g := r.leaderGroup(t)
	return r.routes.hold(t), g.Term
}

// leaderGroup is the $MQTT_sess Raft group as its leader's node has it.
func (r *testHeldTakeoverRig) leaderGroup(t *testing.T) natsserver.RaftzGroup {
	t.Helper()
	jsz, err := r.leader.ns.Jsz(&natsserver.JSzOptions{Account: testGlobalAccount, Accounts: true, Streams: true, RaftGroups: true})
	if err != nil {
		t.Fatalf("jsz on the stream leader: %v", err)
	}
	for _, ad := range jsz.AccountDetails {
		for _, sd := range ad.Streams {
			if sd.Name != mqttSessStreamName {
				continue
			}
			st := r.leader.ns.Raftz(&natsserver.RaftzOptions{AccountFilter: testGlobalAccount, GroupFilter: sd.RaftGroup})
			if st == nil {
				t.Fatalf("no Raft state for group %q", sd.RaftGroup)
			}
			g, ok := (*st)[testGlobalAccount][sd.RaftGroup]
			if !ok || g.State != natsserver.Leader.String() {
				t.Fatalf("node %q no longer leads %s: %+v\n%s", r.leader.name, mqttSessStreamName, g, r.c.describe())
			}
			return g
		}
	}
	t.Fatalf("the stream leader reports no %s", mqttSessStreamName)
	return natsserver.RaftzGroup{}
}

// requireUnapplied fails unless the relays are withholding traffic, the leader has a proposal it
// has not committed, and it still stores cid's record at base (0: no record). Applies only move
// forward, so what is unapplied here was unapplied at every refusal already seen.
func (r *testHeldTakeoverRig) requireUnapplied(t *testing.T, cid string, base uint64) {
	t.Helper()
	r.routes.requireWithheld(t)
	// The proposal is queued at admission and appended by the Raft loop.
	checkFor(t, 2*time.Second, time.Millisecond, func() error {
		if g := r.leaderGroup(t); g.PIndex <= g.Committed {
			return fmt.Errorf("the leader has no uncommitted proposal: last index %d, committed %d", g.PIndex, g.Committed)
		}
		return nil
	})
	asm := testMQTTGetGlobalASM(t, r.brokers[0].s)
	var at uint64
	switch smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid)); {
	case err == nil:
		at = smsg.Sequence
	case !IsNatsErr(err, JSNoMessageFoundErr):
		t.Fatalf("read %q's record on the leader: %v", cid, err)
	}
	if at != base {
		t.Fatalf("%q's record is at sequence %d while the routes are held, want %d: a write was applied", cid, at, base)
	}
}

// requireSameTerm fails unless the hold stayed inside one term: a new leader starts with no
// write in process, which is another interleaving than the one these tests are about.
func (r *testHeldTakeoverRig) requireSameTerm(t *testing.T, term uint64) {
	t.Helper()
	if g := r.leaderGroup(t); g.Term != term {
		t.Fatalf("the stream leader is at term %d, want %d", g.Term, term)
	}
}

// TestMQTTTakeoverRecordWritesMeetBeforeApplyReplicated puts two brokers' writes of one session
// record, taken from one base, inside the leader's admission window together: the first is
// admitted and cannot be applied while the routes are held, so what the second meets is the
// write in process, not the stored record.
//
// The second is refused with 10164 and never proposed, and once the routes are released the
// first lands. Without the expectation both are admitted, both are acknowledged, and the later
// one erases the earlier.
func TestMQTTTakeoverRecordWritesMeetBeforeApplyReplicated(t *testing.T) {
	r := testNewHeldTakeoverRig(t)
	for _, tc := range []struct {
		name   string
		update bool
	}{
		{"create", false},
		{"same_base_update", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.holdTwoRecordWrites(t, "held-"+tc.name, tc.update)
		})
	}
}

func (r *testHeldTakeoverRig) holdTwoRecordWrites(t *testing.T, cid string, update bool) {
	t.Helper()
	var base uint64
	if update {
		first := testClusterFreshSession(t, r.brokers[0].s, cid)
		if _, err := testSaveDetail(t, first); err != nil {
			t.Fatalf("store the base record: %v", err)
		}
		base = first.seq
	}
	type answer struct {
		sess   *mqttSession
		detail mqttSessSaveDetail
		err    error
	}
	answers := make(chan answer, len(r.brokers))
	var sessions [2]*mqttSession
	for i, b := range r.brokers {
		sessions[i] = testClusterFreshSession(t, b.s, cid)
		sessions[i].seq = base
	}

	release, term := r.hold(t)
	for _, sess := range sessions {
		go func() {
			d, err := testSaveDetail(t, sess)
			answers <- answer{sess, d, err}
		}()
	}
	next := func(wait time.Duration) (answer, bool) {
		select {
		case a := <-answers:
			return a, true
		case <-time.After(wait):
			return answer{}, false
		}
	}
	refused, ok := next(2 * time.Second)
	if !ok {
		release()
		a, aok := next(10 * time.Second)
		b, bok := next(10 * time.Second)
		t.Fatalf("neither write was refused while the other was in process; released, they answered %v (%v) and %v (%v)",
			a.err, aok, b.err, bok)
	}
	if !IsNatsErr(refused.detail.rawErr, JSStreamWrongLastSequenceConstantErr) {
		t.Fatalf("the first answer under the hold is %v, want the in-process refusal %d",
			refused.detail.rawErr, JSStreamWrongLastSequenceConstantErr)
	}
	r.requireUnapplied(t, cid, base)
	release()

	landed, ok := next(10 * time.Second)
	if !ok || landed.err != nil {
		t.Fatalf("the admitted write must land once the routes are released: answered %v, %v", ok, landed.err)
	}
	r.requireSameTerm(t, term)
	rec, seq := testClusterRecord(t, testMQTTGetGlobalASM(t, r.brokers[0].s), cid)
	if seq != landed.sess.seq || rec.WID != landed.sess.wid {
		t.Fatalf("the record is %q at %d, the acknowledged write is %q at %d", rec.WID, seq, landed.sess.wid, landed.sess.seq)
	}
}

// TestMQTTTakeoverConnectsMeetBeforeApplyReplicated is the same window reached by two real
// CONNECTs for one client ID. Their record writes are the last member of an acceptance batch,
// and the batches meet in the window as a whole: the refusal may name any subject they share.
//
// The refused CONNECT is not lost. It re-sends its batch while the rival is in process, is
// refused again, and once the rival has landed it takes the session over from the stored record.
// It is parked after the second refusal until the rival's CONNACK has been read: released
// together, its takeover may supersede the rival's acceptance before the rival has bound, which
// refuses the rival's CONNECT and is another interleaving.
func TestMQTTTakeoverConnectsMeetBeforeApplyReplicated(t *testing.T) {
	r := testNewHeldTakeoverRig(t)
	const cid = "held-connects"

	type commit struct {
		broker int
		kind   mqttTransitionKind
		err    error
	}
	composed := make(chan struct{}, len(r.brokers))
	send := make(chan struct{})
	resume := make(chan struct{})
	commits := make(chan commit, 64)
	for i, b := range r.brokers {
		var park sync.Once
		var refusals atomic.Int32
		seam := func(tr *mqttAuthorityTransition, store func() (uint64, error)) (uint64, error) {
			if tr.Attempt.ID != cid || tr.Record == nil {
				return store()
			}
			park.Do(func() {
				composed <- struct{}{}
				<-send
			})
			seq, err := store()
			commits <- commit{i, tr.Attempt.Kind, err}
			if err != nil && refusals.Add(1) == 2 {
				<-resume
			}
			return seq, err
		}
		jsa := &testMQTTGetGlobalASM(t, b.s).jsa
		jsa.testTransitionCommit.Store(&seam)
		t.Cleanup(func() { jsa.testTransitionCommit.Store(nil) })
	}
	sendBoth := sync.OnceFunc(func() { close(send) })
	t.Cleanup(sendBoth)
	resumeLoser := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(resumeLoser)
	next := func(what string) commit {
		t.Helper()
		select {
		case cm := <-commits:
			return cm
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: no acceptance commit was answered", what)
			return commit{}
		}
	}

	var readers [2]*mqttReader
	for i, b := range r.brokers {
		ci := &mqttV5ConnInfo{clientID: cid, props: mqttV5ConnPropsSessionExpiry(300)}
		var nc net.Conn
		nc, readers[i] = testMQTTConnectV5(t, ci, b.opts.MQTT.Host, b.opts.MQTT.Port)
		defer nc.Close()
	}
	for range r.brokers {
		select {
		case <-composed:
		case <-time.After(10 * time.Second):
			t.Fatal("the two CONNECTs did not both reach their acceptance commit")
		}
	}

	release, term := r.hold(t)
	sendBoth()
	refused := next("while held")
	again := next("the refused batch's re-send, while held")
	for _, cm := range []commit{refused, again} {
		if ce := jsAPIError(cm.err); cm.broker != refused.broker || ce == nil || !IsNatsErr(ce, JSStreamWrongLastSequenceConstantErr) {
			t.Fatalf("under the hold broker %d's %s answered %v, want broker %d refused with %d", cm.broker, cm.kind,
				cm.err, refused.broker, JSStreamWrongLastSequenceConstantErr)
		}
	}
	r.requireUnapplied(t, cid, 0)
	release()

	loser, winner := refused.broker, 1-refused.broker
	if present, reason, _ := testMQTTReadConnAckV5(t, readers[winner]); reason != 0 || present {
		t.Fatalf("the admitted CONNECT was answered reason %#x, session present %v; want 0, false", reason, present)
	}
	resumeLoser()
	if present, reason, _ := testMQTTReadConnAckV5(t, readers[loser]); reason != 0 || !present {
		t.Fatalf("the refused CONNECT was answered reason %#x, session present %v; want 0, true", reason, present)
	}
	r.requireSameTerm(t, term)
	var landed []commit
	for len(commits) > 0 {
		if cm := <-commits; cm.err == nil {
			landed = append(landed, cm)
		}
	}
	want := []commit{{winner, mqttTransitionAcceptCreate, nil}, {loser, mqttTransitionAcceptHandoff, nil}}
	if !slices.Equal(landed, want) {
		t.Fatalf("the acceptances that landed are %v, want %v", landed, want)
	}
}

func testClusterRecord(t *testing.T, asm *mqttAccountSessionManager, cid string) (*mqttPersistedSession, uint64) {
	t.Helper()
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid))
	if err != nil || smsg == nil {
		t.Fatalf("loadSessionMsg: %v", err)
	}
	ps := &mqttPersistedSession{}
	if uerr := json.Unmarshal(smsg.Data, ps); uerr != nil {
		t.Fatalf("decode the record: %v", uerr)
	}
	return ps, smsg.Sequence
}
