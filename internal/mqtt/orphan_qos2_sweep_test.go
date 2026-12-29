package mqtt

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// ---------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------

type testOrphanEnv struct {
	s    *Server
	asm  *mqttAccountSessionManager
	sess *mqttSession
}

func testNewOrphanEnv(t *testing.T, clientID string) *testOrphanEnv {
	return testNewOrphanEnvWithLogger(t, clientID, nil)
}

// testNewOrphanEnvWithLogger is testNewOrphanEnv with the broker's logger replaced, so a
// test can assert on a diagnostic the sweep is required to emit.
func testNewOrphanEnvWithLogger(t *testing.T, clientID string, h slog.Handler) *testOrphanEnv {
	t.Helper()
	// The account manager sweeps once at startup, on its own goroutine. That pass
	// advances the discovery cursor and would otherwise interleave with whatever a
	// test does next, so every env waits it out before returning. Tests here do not
	// run in parallel, so no other manager is starting concurrently.
	sweepsBefore := mqttOrphanSweepRuns.Load()
	_, nc := runNATS(t)

	s := &Server{
		nrc:      nc,
		opts:     &Options{MQTT: MQTTOpts{StreamReplicas: 1}},
		quitCh:   make(chan struct{}),
		nodeName: "node1",
	}
	s.running.Store(true)
	if h != nil {
		s.log.Store(slog.New(h))
	}
	s.mqtt.sessmgr.sessions = make(map[string]*mqttAccountSessionManager)
	t.Cleanup(func() { close(s.quitCh) })

	c := s.createInternalAccountClient()
	asm, err := s.getOrCreateMQTTAccountSessionManager(c)
	if err != nil {
		t.Fatalf("getOrCreateMQTTAccountSessionManager: %v", err)
	}
	sess, _, err := asm.createOrRestoreSession(clientID, s.getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	// createOrRestoreSession neither registers nor persists; a live session is both,
	// and both are references the sweep must honor.
	asm.mu.Lock()
	asm.sessions[sess.id] = sess
	asm.sessByHash[sess.idHash] = sess
	asm.mu.Unlock()
	// Accepted the way a CONNECT is, so the session's generation is one its lifecycle allocated
	// and its authority serves it: a record no acceptance wrote is not one the sweep can classify.
	testAcceptRigConnection(t, asm, sess, c)
	e := &testOrphanEnv{s: s, asm: asm, sess: sess}
	e.persist(t)
	deadline := time.Now().Add(10 * time.Second)
	for mqttOrphanSweepRuns.Load() <= sweepsBefore {
		if time.Now().After(deadline) {
			t.Fatal("the account manager never ran its startup orphan sweep")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return e
}

// persist writes the session's record, making it a live persisted generation.
func (e *testOrphanEnv) persist(t *testing.T) {
	t.Helper()
	tok := e.sess.beginRecordTx()
	err := e.sess.save(tok)
	if terr := e.sess.endRecordTx(tok); terr != nil && err == nil {
		err = terr
	}
	if err != nil {
		t.Fatalf("persisting the session record: %v", err)
	}
}

// forget detaches the session from the account manager's in-memory map and deletes
// its persisted record, which is exactly what makes its resources orphans: no live
// record and no local session reference either.
func (e *testOrphanEnv) forget(t *testing.T) {
	t.Helper()
	e.dropLocalSession()
	e.dropSessionRecord(t)
	// The RETIREMENT LICENCE, which since issue #40 unit 2 is a precondition of every
	// destructive arm below rather than something a fixture may leave out. Dropping the
	// record and the resident object establishes only that nothing THIS BROKER can see
	// names the generation — which is exactly the inference issue #40 site 3 is a finding
	// about, since a session live on another broker whose record is absent still uses
	// these names. So a fixture that asserts reclamation must also plant the fact that
	// licenses it: a valid watermark naming this generation.
	//
	// Fixtures that assert RETENTION call dropLocalSession and dropSessionRecord
	// directly instead, so absence stands alone and the arm must refuse.
	e.retire(t)
}

// retire makes this session's own generation noncurrent in its authority — the one fact that
// proves the generation was durably discarded rather than merely absent from this broker's
// view. See retirementProvenFor.
func (e *testOrphanEnv) retire(t *testing.T) {
	t.Helper()
	e.retireClient(t, e.sess.id, e.sess.gen)
}

// retireClient retires any client ID's generation, for a fixture whose candidate belongs to a
// session other than the env's own.
func (e *testOrphanEnv) retireClient(t *testing.T, clientID, gen string) {
	t.Helper()
	idHash := getHash(clientID)
	testRetireGeneration(t, e.asm, clientID, gen)
	// The memo is positive-only and process-local, so a fixture that retires a generation
	// AFTER a pass already read it current must not be answered from that pass's memory. It never is — negative outcomes are not cached — and this assertion is
	// here so a future change that starts caching them fails a fixture rather than
	// silently retaining forever.
	if e.asm.retirementProvenFor(idHash, gen) != mqttRetireProven {
		t.Fatalf("the planted retirement watermark does not prove generation %q retired", gen)
	}
}

// dropLocalSession removes the session from BOTH in-memory indexes: `sessions` is
// keyed by client ID and `sessByHash` by the hash, and a reference surviving in
// either one legitimately protects the session's resources.
func (e *testOrphanEnv) dropLocalSession() {
	e.asm.mu.Lock()
	delete(e.asm.sessions, e.sess.id)
	delete(e.asm.sessByHash, e.sess.idHash)
	e.asm.mu.Unlock()
}

func (e *testOrphanEnv) dropSessionRecord(t *testing.T) {
	t.Helper()
	smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.sess.idHash)
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			t.Fatalf("loading the session record: %v", err)
		}
		return
	}
	if err := e.asm.jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true); err != nil {
		t.Fatalf("deleting the session record: %v", err)
	}
}

// testMustJSON encodes a record the way the broker stores it.
func testMustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// setGraces scopes the sweep's age policies to THIS account manager. Package-level
// knobs cannot be used from a test: the manager's own sweep goroutine reads them
// concurrently, so swapping one is a data race regardless of how it is restored.
func (e *testOrphanEnv) setGraces(t *testing.T, hold, release time.Duration) {
	t.Helper()
	e.asm.mu.Lock()
	e.asm.testOrphanGrace, e.asm.testQoS2ReleaseGrace = &hold, &release
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testOrphanGrace, e.asm.testQoS2ReleaseGrace = nil, nil
		e.asm.mu.Unlock()
	})
}

func (e *testOrphanEnv) setByteLimit(t *testing.T, n int64) {
	t.Helper()
	e.asm.mu.Lock()
	e.asm.testQoS2SweepByteLimit = &n
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testQoS2SweepByteLimit = nil
		e.asm.mu.Unlock()
	})
}

func (e *testOrphanEnv) setRecordLimit(t *testing.T, n int) {
	t.Helper()
	e.asm.mu.Lock()
	e.asm.testQoS2SweepRecordLimit = &n
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testQoS2SweepRecordLimit = nil
		e.asm.mu.Unlock()
	})
}

// testCollectCandidateSubjects runs one bounded discovery pass and returns the hold
// subjects it reported, so a test can watch the cursor advance across passes.
func testCollectCandidateSubjects(t *testing.T, e *testOrphanEnv) map[string]bool {
	t.Helper()
	cands, err := e.asm.collectInboundQoS2Candidates(e.s)
	if err != nil {
		t.Fatalf("collectInboundQoS2Candidates: %v", err)
	}
	out := make(map[string]bool, len(cands))
	for _, c := range cands {
		out[c.name.hold] = true
	}
	return out
}

// hold writes a held inbound QoS 2 PUBLISH on the session's own incarnation.
func (e *testOrphanEnv) hold(t *testing.T, pi uint16, gen, payload string) string {
	t.Helper()
	subject := mqttQoS2HoldSubject(e.sess.idHash, e.sess.gen, pi)
	pp := &mqttPublish{
		topic:   []byte("foo/bar"),
		subject: []byte("foo.bar"),
		msg:     []byte(payload),
		sz:      len(payload),
		pi:      pi,
		flags:   2 << 1,
	}
	msg, hdrLen := mqttNewDeliverableMessage(pp, true, 0, _EMPTY_, false, _EMPTY_, gen)
	if _, err := e.asm.storeQoS2HoldCAS(subject, 0, hdrLen, msg); err != nil {
		t.Fatalf("store hold record for pi %d: %v", pi, err)
	}
	return subject
}

func (e *testOrphanEnv) putClaim(t *testing.T, holdSubject string, c *mqttQoS2RelClaim) uint64 {
	t.Helper()
	seq, err := e.asm.jsa.storeQoS2RelClaimCAS(mqttQoS2ClaimSubjectFor(holdSubject), 0, c)
	if err != nil {
		t.Fatalf("store claim on %q: %v", holdSubject, err)
	}
	return seq
}

// putDiscardMarker writes a `discarded` marker fenced at the hold's OWN sequence,
// which is the shape a real discard of that hold leaves.
//
// The fence has to be a real one. A fence-less marker is refused by the identity rule
// and classifies UNREADABLE, and the sweep's default arm accepts an unreadable record
// as a fence too — so a test staging one would still see the hold destroyed, while
// having exercised the unreadable path instead of the discarded one it names.
func (e *testOrphanEnv) putDiscardMarker(t *testing.T, holdSubject string) uint64 {
	t.Helper()
	_, holdSeq, err := e.asm.jsa.loadQoS2Record(holdSubject)
	if err != nil || holdSeq == 0 {
		t.Fatalf("read the hold's sequence on %q to fence its marker: seq=%d err=%v", holdSubject, holdSeq, err)
	}
	return e.putClaim(t, holdSubject, mqttNewQoS2RelClaim(mqttQoS2RelStateDiscarded, _EMPTY_, "node1", holdSeq))
}

func (e *testOrphanEnv) holdPresent(t *testing.T, holdSubject string) bool {
	t.Helper()
	rec, _, err := e.asm.jsa.loadQoS2Record(holdSubject)
	if err != nil {
		t.Fatalf("load hold record on %q: %v", holdSubject, err)
	}
	return rec != nil
}

func (e *testOrphanEnv) claimPresent(t *testing.T, holdSubject string) bool {
	t.Helper()
	_, smsg, err := e.asm.jsa.loadQoS2RelClaim(mqttQoS2ClaimSubjectFor(holdSubject))
	if err != nil {
		t.Fatalf("load claim on %q: %v", holdSubject, err)
	}
	return smsg != nil
}

// sweepInbound runs one inbound pass: collect the candidates, build the session
// references, reconcile. A grace is a stable-observation span on this broker's
// monotonic clock, not a record age (orphan_qos2_sweep.go), so a test shortens it
// with setGraces rather than aging a record.
func (e *testOrphanEnv) sweepInbound(t *testing.T) {
	t.Helper()
	cands, err := e.asm.collectInboundQoS2Candidates(e.s)
	if err != nil {
		t.Fatalf("collectInboundQoS2Candidates: %v", err)
	}
	refs, _, err := e.asm.buildSessionRefs()
	if err != nil {
		t.Fatalf("buildSessionRefs: %v", err)
	}
	e.asm.reconcileInboundQoS2(e.s, cands, refs)
}

// settle runs the two inbound passes eligibility requires. The first records each
// candidate's identity in quarantine and authorizes nothing; only a later
// authoritative pass over an unchanged identity may act. Tests that assert a single
// pass does NOTHING call sweepInbound directly.
func (e *testOrphanEnv) settle(t *testing.T) {
	t.Helper()
	e.sweepInbound(t)
	e.sweepInbound(t)
}

// ---------------------------------------------------------------------------
// Parsers and age policy
// ---------------------------------------------------------------------------

func TestOrphanSweepParsesInboundSubjectsStrictly(t *testing.T) {
	t.Parallel()
	const hash = "abcd1234"
	gen := nuid.Next()
	prefix := mqttQoS2IncomingMsgsStreamSubjectPrefix

	for _, tc := range []struct {
		name    string
		subject string
		ok      bool
		isClaim bool
	}{
		{"hold", prefix + hash + "." + gen + ".7", true, false},
		{"claim", prefix + hash + "." + gen + ".7.rel", true, true},
		{"max packet identifier", prefix + hash + "." + gen + ".65535", true, false},
		{"foreign prefix", "$MQTT.other." + hash + "." + gen + ".7", false, false},
		{"too few tokens", prefix + hash + "." + gen, false, false},
		{"too many tokens", prefix + hash + "." + gen + ".7.8", false, false},
		{"four tokens not ending in rel", prefix + hash + "." + gen + ".7.x", false, false},
		{"short hash", prefix + "abc." + gen + ".7", false, false},
		{"hash out of alphabet", prefix + "abcd123-" + "." + gen + ".7", false, false},
		{"malformed generation", prefix + hash + ".short.7", false, false},
		{"packet identifier zero", prefix + hash + "." + gen + ".0", false, false},
		{"packet identifier overflows", prefix + hash + "." + gen + ".65536", false, false},
		{"packet identifier not canonical", prefix + hash + "." + gen + ".07", false, false},
		{"packet identifier not decimal", prefix + hash + "." + gen + ".x", false, false},
	} {
		n, err := mqttParseQoS2InSubject(tc.subject)
		if tc.ok != (err == nil) {
			t.Fatalf("%s: parse err = %v, want ok = %v", tc.name, err, tc.ok)
		}
		if !tc.ok {
			continue
		}
		if n.isClaim != tc.isClaim {
			t.Fatalf("%s: isClaim = %v, want %v", tc.name, n.isClaim, tc.isClaim)
		}
		// Both kinds resolve to the SAME pair of names, which is what lets one walk
		// discover an identity from either of its records.
		if n.claim != mqttQoS2ClaimSubjectFor(n.hold) {
			t.Fatalf("%s: claim %q is not the sibling of hold %q", tc.name, n.claim, n.hold)
		}
		if n.idHash != hash || n.gen != gen {
			t.Fatalf("%s: parsed identity (%q,%q), want (%q,%q)", tc.name, n.idHash, n.gen, hash, gen)
		}
	}
}

func TestOrphanSweepParsesSessionSubjects(t *testing.T) {
	t.Parallel()
	const hash = "abcd1234"

	for _, tc := range []struct {
		name, subject, domainTk string
		ok                      bool
	}{
		{"no domain", mqttSessStreamSubjectPrefix + hash, _EMPTY_, true},
		{"with domain", mqttSessStreamSubjectPrefix + "hub." + hash, "hub.", true},
		{"foreign domain", mqttSessStreamSubjectPrefix + "other." + hash, "hub.", false},
		{"malformed hash", mqttSessStreamSubjectPrefix + "xyz", _EMPTY_, false},
		{"extra token", mqttSessStreamSubjectPrefix + hash + ".more", _EMPTY_, false},
		{"foreign prefix", "$MQTT.other." + hash, _EMPTY_, false},
	} {
		got, err := mqttSessIDHashFromSubject(tc.subject, tc.domainTk)
		if tc.ok != (err == nil) {
			t.Fatalf("%s: err = %v, want ok = %v", tc.name, err, tc.ok)
		}
		if tc.ok && got != hash {
			t.Fatalf("%s: hash = %q, want %q", tc.name, got, hash)
		}
	}
}

// TestOrphanSweepQuarantineRule pins the rule that replaced age arithmetic.
//
// There is no clock to subtract against. A JetStream store time comes from whichever
// server led that stream's Raft group at that moment; four streams are four groups,
// and one stream spans several clocks across a leadership change. So the grace is a
// STABLE-OBSERVATION requirement measured on this process's monotonic clock, and a
// stored timestamp is never arithmetic — only identity is.
func TestOrphanSweepQuarantineRule(t *testing.T) {
	t.Parallel()
	t.Run("one observation never authorizes, even at zero grace", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		if q.observedOrphanFor("k", "fp", 0) {
			t.Fatal("a first sighting authorized a mutation; observation and authorization " +
				"must never collapse into one pass, or a resource glimpsed mid-construction is acted on")
		}
		if !q.observedOrphanFor("k", "fp", 0) {
			t.Fatal("a second sighting of an unchanged identity past a zero grace must qualify")
		}
	})

	t.Run("the wait is monotonic elapsed time, not an age", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		q.observedOrphanFor("k", "fp", time.Hour)
		if q.observedOrphanFor("k", "fp", time.Hour) {
			t.Fatal("a second sighting qualified before the grace elapsed")
		}
		// Rewind the observation rather than sleeping: what is being pinned is that the
		// span is measured locally, so a test can move only the local endpoint.
		q.mu.Lock()
		q.entries["k"].since = time.Now().Add(-2 * time.Hour)
		q.mu.Unlock()
		if !q.observedOrphanFor("k", "fp", time.Hour) {
			t.Fatal("an unchanged identity observed for longer than the grace did not qualify")
		}
	})

	t.Run("any identity change restarts the wait", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		q.observedOrphanFor("k", "seq-1", 0)
		if q.observedOrphanFor("k", "seq-2", 0) {
			t.Fatal("a replaced record inherited the previous record's quarantine")
		}
		if !q.observedOrphanFor("k", "seq-2", 0) {
			t.Fatal("the new identity never accumulated its own wait")
		}
	})

	t.Run("becoming referenced again restarts the wait", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		q.observedOrphanFor("k", "fp", 0)
		q.forget("k") // the session came back
		if q.observedOrphanFor("k", "fp", 0) {
			t.Fatal("a resource that was referenced again inherited the wait accumulated while it looked absent")
		}
	})

	t.Run("the table is bounded", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		q.max = 4
		for i := 0; i < 50; i++ {
			q.observedOrphanFor(fmt.Sprintf("k%d", i), "fp", 0)
		}
		q.mu.Lock()
		n := len(q.entries)
		q.mu.Unlock()
		if n > q.max {
			t.Fatalf("the quarantine table grew to %d entries, past its %d cap", n, q.max)
		}
	})

	t.Run("a backlog larger than the cap still makes progress", func(t *testing.T) {
		// The eviction trap: a deterministic scan revisits keys in the same order, so
		// evicting to admit each new key would evict the one due next, every call would
		// look like a first sighting, and NOTHING past the cap could ever qualify.
		q := newMQTTSweepQuarantine()
		q.max = 4
		keys := make([]string, 20)
		for i := range keys {
			keys[i] = fmt.Sprintf("k%d", i)
		}
		scan := func() int {
			qualified := 0
			for _, k := range keys {
				if q.observedOrphanFor(k, "fp", 0) {
					qualified++
					q.forget(k) // acted on: its slot is released
				}
			}
			return qualified
		}
		scan() // first sighting of the resident cohort; nothing qualifies yet
		if got := scan(); got == 0 {
			t.Fatal("no candidate ever qualified in a backlog larger than the cap; " +
				"the resident cohort is being evicted before it can be observed twice")
		}
		// And the whole backlog drains rather than a fixed prefix monopolizing the table.
		seen := 0
		for i := 0; i < 20 && seen < len(keys); i++ {
			seen += scan()
		}
		if seen < len(keys) {
			t.Fatalf("only %d of %d candidates ever qualified; the backlog does not drain", seen, len(keys))
		}
	})

	t.Run("a stale entry does not hold its slot forever", func(t *testing.T) {
		q := newMQTTSweepQuarantine()
		q.max, q.stale = 2, time.Hour
		q.observedOrphanFor("gone-a", "fp", 0)
		q.observedOrphanFor("gone-b", "fp", 0)
		if q.observedOrphanFor("newcomer", "fp", 0) {
			t.Fatal("a first sighting qualified")
		}
		q.mu.Lock()
		_, admitted := q.entries["newcomer"]
		for _, k := range []string{"gone-a", "gone-b"} {
			q.entries[k].lastSeen = time.Now().Add(-2 * time.Hour)
		}
		q.mu.Unlock()
		if admitted {
			t.Fatal("this test needs the table to be full before the stale prune")
		}
		q.observedOrphanFor("newcomer", "fp", 0)
		q.mu.Lock()
		_, admitted = q.entries["newcomer"]
		q.mu.Unlock()
		if !admitted {
			t.Fatal("entries for resources nobody has revisited in ages held their slots forever")
		}
	})
}

// TestOrphanSweepAdoptionValidatesEveryDeletionTarget pins that adoption checks every
// durable field a teardown would delete.
//
// mqttTeardownTargetFromRecord copies Cons, Drains and PubRel durables verbatim, and the
// adoption deletes every one of them, so validating a single field would leave the others open.
func TestOrphanSweepAdoptionValidatesEveryDeletionTarget(t *testing.T) {
	victimHash := getHash("target-victim")
	for _, tc := range []struct {
		name    string
		corrupt func(ps *mqttPersistedSession)
	}{
		{"a plain subscription consumer belonging to another session", func(ps *mqttPersistedSession) {
			ps.Cons = map[string]*ConsumerConfig{"1": {Durable: victimHash + "_" + nuid.Next()}}
		}},
		{"a drain consumer belonging to another session", func(ps *mqttPersistedSession) {
			ps.Drains = map[string]*mqttPersistedDrain{"1": {Cons: &ConsumerConfig{Durable: victimHash + "_" + nuid.Next()}}}
		}},
		{"a PUBREL consumer belonging to another session", func(ps *mqttPersistedSession) {
			_, _, dur := mqttPubRelNames(victimHash, mqttNewSessGen())
			ps.PubRel = &ConsumerConfig{Durable: dur}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewOrphanEnv(t, "targets-"+strings.ReplaceAll(tc.name, " ", "-"))
			e.setGraces(t, 0, 0)
			ps := &mqttPersistedSession{
				ID: e.sess.id, Gen: e.sess.gen,
				Teardown: &mqttSessTeardown{Origin: "corrupt", Nonce: nuid.Next(), StartedAt: time.Now().Unix()},
			}
			tc.corrupt(ps)
			subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + e.sess.idHash
			if _, err := e.asm.jsa.storeMsg(subject, 0, testMustJSON(t, ps)); err != nil {
				t.Fatalf("writing the corrupt marked record: %v", err)
			}
			e.dropLocalSession()

			e.asm.adoptAbandonedTeardowns(e.s)
			e.asm.adoptAbandonedTeardowns(e.s)

			cur, _, err := e.asm.loadFenceSession(e.sess.idHash)
			if err != nil {
				t.Fatalf("loading the record: %v", err)
			}
			if cur == nil || cur.Teardown == nil {
				t.Fatal("a record naming a durable that is not this session's was adopted, " +
					"so the teardown deleted a consumer belonging to somebody else")
			}
		})
	}
}

// Nothing ever removes a refused record, so a walk of every session record must not end at one. Its
// own generation stays protected, and another session's orphaned inbound hold is still reclaimed.
func TestARefusedRecordDoesNotStopTheOrphanedQoS2Sweep(t *testing.T) {
	e := testNewOrphanEnv(t, "refused-record-holds")
	e.setGraces(t, 0, 0)
	hold := e.hold(t, 1, nuid.Next(), "payload")
	e.forget(t)

	const refusedID = "refused-membership"
	refusedHash, refusedGen := getHash(refusedID), mqttNewSessGen()
	key := (&mqttFilter{shared: true, group: "g", filter: "refused/topic"}).sessionKey()
	m := testSharedMembership(key, 1)
	m.Main.Acq = "not-an-acquisition"
	body := testMustJSON(t, &mqttPersistedSession{ID: refusedID, Gen: refusedGen, ExpiryInterval: mqttSessionNeverExpire,
		SharedSubs: map[string]mqttSharedMembership{key: m}})
	subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + refusedHash
	if _, err := e.asm.jsa.storeMsg(subject, 0, body); err != nil {
		t.Fatal(err)
	}
	refs, refused, err := e.asm.buildSessionRefs()
	if err != nil || refs == nil {
		t.Fatalf("a refused record ended the walk: %v", err)
	}
	if refused == nil || !strings.Contains(refused.Error(), "unsupported shared membership") {
		t.Fatalf("the walk reported %v, want the refusal", refused)
	}
	if _, ok := refs.inbound[mqttSessRefKey(refusedHash, refusedGen)]; !ok {
		t.Fatal("the refused record's own generation is not protected")
	}
	// The inbound half needs its quarantine pass first.
	for i := 0; i < 3; i++ {
		e.asm.sweepOrphanedQoS2State(e.s)
	}
	if e.holdPresent(t, hold) {
		t.Fatal("another session's orphaned hold stopped being reclaimed because of a refused record")
	}
	smsg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err != nil || smsg == nil || string(smsg.Data) != string(body) {
		t.Fatalf("the sweep changed the refused record: %+v (%v)", smsg, err)
	}
}

// TestOrphanSweepNoStoredTimestampDecidesEligibility is the regression guard for the
// bug this rule replaced.
//
// A single pass must never mutate anything, however old the records look, because
// "how old they look" is a number from a clock this process cannot vouch for. Only
// the second authoritative pass over an unchanged identity may act.
func TestOrphanSweepNoStoredTimestampDecidesEligibility(t *testing.T) {
	e := testNewOrphanEnv(t, "no-timestamp-arithmetic")
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	e.forget(t)
	e.setGraces(t, 0, 0)

	// Pass one: observation only.
	e.sweepInbound(t)
	if !e.holdPresent(t, holdSubject) {
		t.Fatal("a single sweep pass destroyed a payload; observation and authorization " +
			"must be separate passes so a stale or skewed timestamp cannot license a deletion")
	}
	// Pass two: the identity is unchanged and the (zero) grace has elapsed.
	e.sweepInbound(t)
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the second authoritative pass did not act on a stable orphan")
	}

	// A record whose identity changes between passes starts over.
	other := e.hold(t, 2, nuid.Next(), "payload")
	e.sweepInbound(t)
	if _, err := e.asm.jsa.storeMsg(other, 0, []byte("rewritten")); err != nil {
		t.Fatalf("rewriting the record: %v", err)
	}
	e.sweepInbound(t)
	if !e.holdPresent(t, other) {
		t.Fatal("a record rewritten between passes was acted on with the previous record's quarantine")
	}
}

// ---------------------------------------------------------------------------
// The two grace policies stay independent
// ---------------------------------------------------------------------------

// TestOrphanSweepAppliesTheTwoGracesToTheirOwnClasses pins that a hold is aged by
// the construction grace while a release claim is aged by the much longer one. A
// claim arbitrates against a process that may be paused mid-release, which is not
// the timescale of a consumer created just before its record save.
func TestOrphanSweepAppliesTheTwoGracesToTheirOwnClasses(t *testing.T) {
	e := testNewOrphanEnv(t, "two-graces")
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	e.putDiscardMarker(t, holdSubject)
	e.forget(t)

	// The hold's quarantine is satisfied; the claim's is nowhere near. The claim still
	// fences, so nothing is destroyed however long the hold has been settled.
	e.setGraces(t, 0, time.Hour)
	e.settle(t)
	if !e.holdPresent(t, holdSubject) {
		t.Fatal("the hold was destroyed while its claim was still inside the release-claim grace")
	}
	if !e.claimPresent(t, holdSubject) {
		t.Fatal("the claim was retired on the construction grace, not its own")
	}

	// Both satisfied.
	e.setGraces(t, 0, 0)
	e.settle(t)
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the hold survived a fully aged discarded claim")
	}
	if e.claimPresent(t, holdSubject) {
		t.Fatal("the claim survived once its hold was gone")
	}
}

// ---------------------------------------------------------------------------
// Inbound dispositions
// ---------------------------------------------------------------------------

// TestOrphanSweepFencesAnUnclaimedHoldBeforeDestroyingIt pins the discard-before-
// purge ordering for a hold nobody claimed, and that the marker it leaves behind
// survives its own, longer grace.
func TestOrphanSweepFencesAnUnclaimedHoldBeforeDestroyingIt(t *testing.T) {
	e := testNewOrphanEnv(t, "unclaimed-hold")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	e.forget(t)

	e.settle(t)
	if e.holdPresent(t, holdSubject) {
		t.Fatal("an aged unclaimed orphan hold was not destroyed")
	}
	claim, _ := func() (*mqttQoS2RelClaim, *StoredMsg) {
		c, smsg, err := e.asm.jsa.loadQoS2RelClaim(mqttQoS2ClaimSubjectFor(holdSubject))
		if err != nil {
			t.Fatalf("load claim: %v", err)
		}
		return c, smsg
	}()
	if claim == nil || claim.State != mqttQoS2RelStateDiscarded {
		t.Fatalf("the hold must be fenced by a discarded marker before being purged, got %+v", claim)
	}

	// The marker is NOT reaped in the same pass: it answers to the release-claim
	// grace, which has not elapsed.
	if !e.claimPresent(t, holdSubject) {
		t.Fatal("the fresh discard marker was reaped before its own grace elapsed")
	}
	e.settle(t)
	if e.claimPresent(t, holdSubject) {
		t.Fatal("the aged discard marker was never reaped")
	}
}

// TestOrphanSweepRetiresAnAgedReleasingClaim covers the dead-releaser case: the
// claim keeps fencing while the payload is destroyed, and only then is it removed.
func TestOrphanSweepRetiresAnAgedReleasingClaim(t *testing.T) {
	e := testNewOrphanEnv(t, "dead-releaser")
	e.setGraces(t, 0, 0)
	gen := nuid.Next()
	holdSubject := e.hold(t, 1, gen, "payload")
	e.putClaim(t, holdSubject, mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, gen, "node2", 0))
	e.forget(t)

	e.settle(t)
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the hold of a dead releaser was retained forever")
	}
	if e.claimPresent(t, holdSubject) {
		t.Fatal("the aged releasing claim was retained forever")
	}
}

// TestOrphanSweepRemovesAClaimWithNoHold covers the leftover a completed exchange
// can leave when its broker died between the terminal commit and the claim reap.
func TestOrphanSweepRemovesAClaimWithNoHold(t *testing.T) {
	e := testNewOrphanEnv(t, "claim-no-hold")
	e.setGraces(t, 0, 0)
	holdSubject := mqttQoS2HoldSubject(e.sess.idHash, e.sess.gen, 3)
	e.putClaim(t, holdSubject, mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, nuid.Next(), "node2", 0))
	e.forget(t)

	e.settle(t)
	if e.claimPresent(t, holdSubject) {
		t.Fatal("an aged orphan claim with no hold was retained forever")
	}
}

// TestOrphanSweepRetiresAnAgedUnreadableClaim pins the one explicit corrupt-record
// disposition: the unreadable record is removed at its exact sequence, and the hold
// it was standing in front of gets a fresh, READABLE fence before it is purged —
// never a purge with nothing in front of it.
func TestOrphanSweepRetiresAnAgedUnreadableClaim(t *testing.T) {
	e := testNewOrphanEnv(t, "unreadable-claim")
	e.setGraces(t, 0, time.Hour)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	claimSubject := mqttQoS2ClaimSubjectFor(holdSubject)
	if _, err := e.asm.jsa.storeMsg(claimSubject, 0, []byte("{not json")); err != nil {
		t.Fatalf("store an unreadable claim: %v", err)
	}
	e.forget(t)

	// Inside the release-claim grace: an unreadable record is not a licence to hurry.
	e.settle(t)
	if !e.claimPresent(t, holdSubject) {
		t.Fatal("a young unreadable claim was retired on the construction grace")
	}
	if !e.holdPresent(t, holdSubject) {
		t.Fatal("the hold was destroyed behind a young unreadable claim")
	}

	e.setGraces(t, 0, 0)
	// Past it, the pair retires the same way every other claimed pair does: the
	// unreadable record fences the purge, and is then removed at its exact sequence.
	// It is deliberately NOT replaced by a fresh marker first — see
	// TestOrphanSweepUnreadableClaimNeverLeavesTheHoldUnfenced for why.
	e.settle(t)
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the hold behind an aged unreadable claim was never destroyed")
	}
	if _, smsg, err := e.asm.jsa.loadQoS2RelClaim(claimSubject); err != nil || smsg != nil {
		t.Fatalf("the aged unreadable claim was not retired at its exact sequence (smsg=%v err=%v)", smsg, err)
	}
}

// TestOrphanSweepUnreadableClaimNeverLeavesTheHoldUnfenced is the ordering pin for
// the corrupt-record disposition.
//
// An unreadable record is still a FENCE: the claim write is a create-only CAS, which
// fails while any record occupies the subject. Deleting it first and creating a
// replacement marker would empty the subject while the payload is still there, and a
// releaser that preloaded that payload could win a claim in the gap and read its hold
// as still Held. So the hold is destroyed behind the unreadable record, and only then
// is that exact sequence removed.
func TestOrphanSweepUnreadableClaimNeverLeavesTheHoldUnfenced(t *testing.T) {
	e := testNewOrphanEnv(t, "unreadable-ordering")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	claimSubject := mqttQoS2ClaimSubjectFor(holdSubject)
	if _, err := e.asm.jsa.storeMsg(claimSubject, 0, []byte("{not json")); err != nil {
		t.Fatalf("store an unreadable claim: %v", err)
	}
	e.forget(t)

	// Observe the state of the hold at the instant the claim record is deleted. The
	// purge goes through STREAM.PURGE, so this hook sees the claim delete only.
	sawClaimDelete, holdGoneAtClaimDelete := false, true
	restore := setMQTTTestDeleteMsgHook(func(stream string, _ uint64) error {
		if stream == mqttQoS2IncomingMsgsStreamName {
			sawClaimDelete = true
			holdGoneAtClaimDelete = holdGoneAtClaimDelete && !e.holdPresent(t, holdSubject)
		}
		return nil
	})
	defer restore()

	e.settle(t)

	// The ordering assertion comes first, so a regression reports the reason rather
	// than one of its symptoms.
	if !sawClaimDelete {
		t.Fatal("the claim delete never happened, so this test asserted nothing about its ordering")
	}
	if !holdGoneAtClaimDelete {
		t.Fatal("the claim subject was emptied while the hold record still existed, " +
			"which lets a stalled releaser re-claim and fan out from an orphaned session")
	}
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the hold behind an aged unreadable claim was never destroyed")
	}
	if e.claimPresent(t, holdSubject) {
		t.Fatal("the aged unreadable claim was never retired")
	}
}

// TestOrphanSweepKeepsEverythingForALiveGeneration is the guard the whole file
// rests on: a session whose record is present owns its subjects, however old they
// are.
func TestOrphanSweepKeepsEverythingForALiveGeneration(t *testing.T) {
	e := testNewOrphanEnv(t, "live-generation")
	e.setGraces(t, 0, 0)
	gen := nuid.Next()
	holdSubject := e.hold(t, 1, gen, "payload")
	e.putClaim(t, holdSubject, mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, gen, "node2", 0))

	e.settle(t)
	if !e.holdPresent(t, holdSubject) || !e.claimPresent(t, holdSubject) {
		t.Fatal("the sweep destroyed state belonging to a live session generation")
	}

	// Still live when only the in-memory session knows about it: a record save may be
	// in flight, and the local reference is what covers that window.
	e.dropSessionRecord(t)
	e.settle(t)
	if !e.holdPresent(t, holdSubject) || !e.claimPresent(t, holdSubject) {
		t.Fatal("the sweep destroyed state a local in-memory session still referenced")
	}
}

// TestOrphanSweepHoldDiesBeforeItsFence is the mutation-sensitive statement of
// invariant 10, and the sole licence for ever retiring a `discarded` marker.
//
// A releaser that preloaded a hold record and resumes after the sweep re-takes a
// create-only claim against the now-empty subject. What decides whether it delivers
// is its mandatory authoritative re-read: with the hold destroyed first it reads
// Gone and answers the client; with the marker removed while the hold survived it
// reads Held and fans the message out a second time, out of a session that no
// longer exists.
func TestOrphanSweepHoldDiesBeforeItsFence(t *testing.T) {
	t.Run("sweep order: the stalled releaser delivers nothing", func(t *testing.T) {
		e := testNewOrphanEnv(t, "fence-order-ok")
		e.setGraces(t, 0, 0)
		gen := nuid.Next()
		holdSubject := e.hold(t, 1, gen, "payload")
		// What a releaser paused between loading the hold and delivering it holds.
		_, preloadedSeq, err := e.asm.jsa.loadQoS2Record(holdSubject)
		if err != nil {
			t.Fatalf("preload the hold: %v", err)
		}
		e.putDiscardMarker(t, holdSubject)
		e.forget(t)

		e.settle(t)
		if e.holdPresent(t, holdSubject) || e.claimPresent(t, holdSubject) {
			t.Fatal("the aged discarded pair was not reconciled")
		}
		// The releaser wakes: its claim succeeds against the empty subject...
		if _, err := e.asm.jsa.storeQoS2RelClaimCAS(mqttQoS2ClaimSubjectFor(holdSubject), 0,
			mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, gen, "node2", 0)); err != nil {
			t.Fatalf("the stalled releaser could not re-claim: %v", err)
		}
		// ...and its authoritative re-read refuses to authorize a delivery.
		st, _, err := e.asm.verifyQoS2HoldForRelease(holdSubject, gen, preloadedSeq)
		if err != nil {
			t.Fatalf("verifyQoS2HoldForRelease: %v", err)
		}
		if st != mqttQoS2VerifyGone {
			t.Fatalf("the stalled releaser saw %v; only Gone keeps it from delivering", st)
		}
	})

	t.Run("mutation: reaping the fence first re-exposes the payload", func(t *testing.T) {
		e := testNewOrphanEnv(t, "fence-order-broken")
		e.setGraces(t, 0, 0)
		gen := nuid.Next()
		holdSubject := e.hold(t, 1, gen, "payload")
		_, preloadedSeq, err := e.asm.jsa.loadQoS2Record(holdSubject)
		if err != nil {
			t.Fatalf("preload the hold: %v", err)
		}
		claimSeq := e.putDiscardMarker(t, holdSubject)
		e.forget(t)

		// The forbidden order, performed by hand: the fence goes first.
		if st, err := e.asm.releaseQoS2Record(claimSeq); st != mqttQoS2Released {
			t.Fatalf("removing the marker: %v", err)
		}
		if _, err := e.asm.jsa.storeQoS2RelClaimCAS(mqttQoS2ClaimSubjectFor(holdSubject), 0,
			mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, gen, "node2", 0)); err != nil {
			t.Fatalf("the stalled releaser could not re-claim: %v", err)
		}
		st, _, err := e.asm.verifyQoS2HoldForRelease(holdSubject, gen, preloadedSeq)
		if err != nil {
			t.Fatalf("verifyQoS2HoldForRelease: %v", err)
		}
		if st != mqttQoS2VerifyHeld {
			t.Fatalf("this mutation is supposed to re-authorize a delivery; verify returned %v. "+
				"If the protocol changed so that it no longer does, the ordering test above is no longer proving anything.", st)
		}
	})
}

// TestOrphanSweepClaimReapTargetsTheExactSequence pins that a pass reasoning about
// one claim cannot delete the record that replaced it — the reused-packet-identifier
// hazard scope rule 2 exists for.
func TestOrphanSweepClaimReapTargetsTheExactSequence(t *testing.T) {
	e := testNewOrphanEnv(t, "exact-sequence")
	e.setGraces(t, 0, 0)
	gen := nuid.Next()
	holdSubject := e.hold(t, 1, gen, "payload")
	_, holdSeq, err := e.asm.jsa.loadQoS2Record(holdSubject)
	if err != nil || holdSeq == 0 {
		t.Fatalf("read the hold's sequence to fence its marker: seq=%d err=%v", holdSeq, err)
	}
	stale := mqttNewQoS2RelClaim(mqttQoS2RelStateDiscarded, _EMPTY_, "node1", holdSeq)
	staleSeq := e.putClaim(t, holdSubject, stale)
	e.forget(t)

	// Between the sweep's read and its delete, the exchange completes and a LATER one
	// claims the same identifier.
	if err := e.asm.jsa.deleteMsg(mqttQoS2IncomingMsgsStreamName, staleSeq, true); err != nil {
		t.Fatalf("removing the first claim: %v", err)
	}
	newerGen := nuid.Next()
	newerSeq := e.putClaim(t, holdSubject, mqttNewQoS2RelClaim(mqttQoS2RelStateReleasing, newerGen, "node2", 0))
	if newerSeq == staleSeq {
		t.Fatal("this test needs the replacement claim to sit at a different sequence")
	}

	if e.asm.qos2ClaimUnchanged(mqttQoS2ClaimSubjectFor(holdSubject), stale, staleSeq) {
		t.Fatal("a replacement claim was accepted as the record the sweep reasoned about")
	}
	cur, smsg, err := e.asm.jsa.loadQoS2RelClaim(mqttQoS2ClaimSubjectFor(holdSubject))
	if err != nil || smsg == nil || cur == nil || cur.Gen != newerGen {
		t.Fatalf("the later exchange's claim must be untouched, got %+v", cur)
	}
}

// TestOrphanSweepLoadsACounterpartTheBatchMissed pins that the bounded walk is
// DISCOVERY, never proof.
//
// With a budget that cannot fit both records of a pair, a pass sees only one of
// them. Reading "the batch contained no claim" as "there is no claim" would purge a
// payload with nothing fencing it. Every disposition therefore re-reads both
// subjects directly, so the pair still reconciles correctly in that pass.
func TestOrphanSweepLoadsACounterpartTheBatchMissed(t *testing.T) {
	e := testNewOrphanEnv(t, "split-batch")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	e.putDiscardMarker(t, holdSubject)
	e.forget(t)

	// One record per pass: whichever half the walk lands on, the other must be
	// fetched directly before anything is destroyed.
	e.setRecordLimit(t, 1)
	e.asm.mu.Lock()
	e.asm.testQoS2SweepSeed = func(firstSeq, _ uint64) uint64 { return firstSeq }
	e.asm.mu.Unlock()

	if cands := testCollectCandidateSubjects(t, e); len(cands) != 1 {
		t.Fatalf("this test needs a budget that splits the pair, got %d candidate(s)", len(cands))
	}
	// A one-record budget means a given record is re-observed only once the cursor
	// wraps back to it, so quarantine needs more than the usual two passes here.
	for i := 0; i < 6; i++ {
		e.sweepInbound(t)
	}
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the pair was not reconciled from a batch that contained only one of its records")
	}
	if e.claimPresent(t, holdSubject) {
		t.Fatal("the claim survived once its hold was gone")
	}
}

// TestOrphanSweepRetainsUnattributableInboundState pins that a subject the parser
// cannot attribute is left exactly where it is. It has no provable owner, and
// guessing one means guessing about somebody's payload.
func TestOrphanSweepRetainsUnattributableInboundState(t *testing.T) {
	e := testNewOrphanEnv(t, "unattributable")
	e.setGraces(t, 0, 0)
	bad := mqttQoS2IncomingMsgsStreamSubjectPrefix + "nothash.short.0"
	if _, err := e.asm.jsa.storeMsg(bad, 0, []byte("payload")); err != nil {
		t.Fatalf("store an unattributable record: %v", err)
	}
	e.forget(t)

	e.settle(t)
	smsg, err := e.asm.jsa.loadLastMsgFor(mqttQoS2IncomingMsgsStreamName, bad)
	if err != nil || smsg == nil {
		t.Fatalf("an unattributable record must be retained, got %v (err %v)", smsg, err)
	}
}

// ---------------------------------------------------------------------------
// The session-reference snapshot fails closed
// ---------------------------------------------------------------------------

// TestOrphanSweepReferenceSnapshotFailsClosed pins the FATAL class: a record that does not
// decode, or whose IDENTITY cannot be established, hides references in EVERY class — the inbound and
// PUBREL references are derived from the id hash and the generation — so it aborts
// the whole destructive pass. A hidden reference is a deleted live resource.
//
// A record refused for state of the removed shared QoS 2 experiment is a different case: its
// identity is sound, so it keeps its references and the sweep continues
// (TestARefusedRecordDoesNotStopTheOrphanedQoS2Sweep).
func TestOrphanSweepReferenceSnapshotFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, e *testOrphanEnv)
	}{
		{"undecodable record", func(t *testing.T, e *testOrphanEnv) {
			subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + "aaaabbbb"
			if _, err := e.asm.jsa.storeMsg(subject, 0, []byte("{not json")); err != nil {
				t.Fatalf("store: %v", err)
			}
		}},
		{"record with no incarnation generation", func(t *testing.T, e *testOrphanEnv) {
			testStoreRawSession(t, e, "legacy", &mqttPersistedSession{ID: "legacy"})
		}},
		{"record with a malformed incarnation generation", func(t *testing.T, e *testOrphanEnv) {
			testStoreRawSession(t, e, "badgen", &mqttPersistedSession{ID: "badgen", Gen: "short"})
		}},
		{"record whose client ID does not hash back", func(t *testing.T, e *testOrphanEnv) {
			testStoreRawSession(t, e, "impostor", &mqttPersistedSession{ID: "somebody-else", Gen: nuid.Next()})
		}},
		// A shape the record decode refuses hides its references like an undecodable record.
		{"record with a null consumer entry", func(t *testing.T, e *testOrphanEnv) {
			testStoreRawSession(t, e, "nullcons", &mqttPersistedSession{ID: "nullcons", Gen: mqttNewSessGen(),
				Cons: map[string]*ConsumerConfig{"a/b": nil}})
		}},
		{"record with a shared consumer entry", func(t *testing.T, e *testOrphanEnv) {
			testStoreRawSession(t, e, "sharedcons", &mqttPersistedSession{ID: "sharedcons", Gen: mqttNewSessGen(),
				Cons: map[string]*ConsumerConfig{"a/b": {Durable: "d", DeliverGroup: "q"}}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewOrphanEnv(t, "refs-"+strings.ReplaceAll(tc.name, " ", "-"))
			holdSubject := e.hold(t, 1, nuid.Next(), "payload")
			e.forget(t)
			tc.write(t, e)

			if _, _, err := e.asm.buildSessionRefs(); err == nil {
				t.Fatal("the reference snapshot reported success on a record whose identity it could not establish")
			}
			// And the pass that depends on it destroys nothing.
			e.asm.sweepOrphanedQoS2State(e.s)
			if !e.holdPresent(t, holdSubject) {
				t.Fatal("an orphan was destroyed on an incomplete reference snapshot")
			}
		})
	}
}

func testStoreRawSession(t *testing.T, e *testOrphanEnv, clientID string, ps *mqttPersistedSession) {
	t.Helper()
	subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + getHash(clientID)
	b := testMustJSON(t, ps)
	if _, err := e.asm.jsa.storeMsg(subject, 0, b); err != nil {
		t.Fatalf("store session record: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Cursor
// ---------------------------------------------------------------------------

// TestOrphanSweepCursorSeedsOnceThenAdvancesSequentially pins the bounded walk's
// scheduling: a random seed per process (so a restart loop does not rescan the same
// prefix forever) and sequential advance from there (so coverage inside one process
// is linear rather than a coupon collector's).
func TestOrphanSweepCursorSeedsOnceThenAdvancesSequentially(t *testing.T) {
	e := testNewOrphanEnv(t, "cursor")
	e.setGraces(t, 0, 0)
	const n = 8
	for pi := uint16(1); pi <= n; pi++ {
		e.hold(t, pi, nuid.Next(), "payload")
	}
	e.forget(t)

	// A deterministic seed, and a budget that forces several passes. Reseeding is
	// explicit: the startup sweep has already run (and seeded the cursor against an
	// empty stream), and this test is about what happens from a known start.
	e.asm.mu.Lock()
	e.asm.testQoS2SweepSeed = func(firstSeq, _ uint64) uint64 { return firstSeq }
	e.asm.qos2SweepSeeded = false
	e.asm.mu.Unlock()
	e.setRecordLimit(t, 3)

	first := testCollectCandidateSubjects(t, e)
	if len(first) != 3 {
		t.Fatalf("the record budget was not enforced: %d candidate(s)", len(first))
	}
	second := testCollectCandidateSubjects(t, e)
	if len(second) != 3 {
		t.Fatalf("the second pass returned %d candidate(s), want 3", len(second))
	}
	for subject := range second {
		if first[subject] {
			t.Fatalf("pass 2 revisited %q instead of resuming where pass 1 stopped", subject)
		}
	}

	// Keep going until the walk wraps and starts repeating: coverage must be complete.
	seen := map[string]bool{}
	for k := range first {
		seen[k] = true
	}
	for k := range second {
		seen[k] = true
	}
	for i := 0; i < 6 && len(seen) < n; i++ {
		for k := range testCollectCandidateSubjects(t, e) {
			seen[k] = true
		}
	}
	if len(seen) != n {
		t.Fatalf("sequential passes covered %d of %d hold subjects", len(seen), n)
	}
}

// TestOrphanSweepByteBudgetStopsAfterTheRecordThatCrossesIt pins the bound the byte
// budget actually claims.
//
// The message-get API returns whole records, so a hold's PUBLISH payload crosses
// the wire just to discover who owns it. The budget is checked AFTER a record is
// accounted, so it can be exceeded by at most one record — never by a whole pass.
func TestOrphanSweepByteBudgetStopsAfterTheRecordThatCrossesIt(t *testing.T) {
	e := testNewOrphanEnv(t, "byte-budget")
	e.setGraces(t, 0, 0)
	const n = 6
	const payload = 4096
	for pi := uint16(1); pi <= n; pi++ {
		e.hold(t, pi, nuid.Next(), strings.Repeat("x", payload))
	}
	e.forget(t)

	e.asm.mu.Lock()
	e.asm.testQoS2SweepSeed = func(firstSeq, _ uint64) uint64 { return firstSeq }
	e.asm.mu.Unlock()

	// A budget smaller than one record: the walk must still make progress (one
	// record), and must stop immediately after it.
	e.asm.mu.Lock()
	e.asm.qos2SweepSeeded = false
	e.asm.mu.Unlock()
	e.setByteLimit(t, 1)
	if got := len(testCollectCandidateSubjects(t, e)); got != 1 {
		t.Fatalf("a sub-record byte budget fetched %d record(s), want exactly 1 "+
			"(no progress at all would stall the sweep; more than one is an unbounded pass)", got)
	}

	// A budget that sits between the second and third record stops after the third —
	// the one that crosses it. (A record is its payload plus subject and headers, so
	// the limit is set at two and a half payloads rather than exactly two.)
	e.asm.mu.Lock()
	e.asm.qos2SweepSeeded = false
	e.asm.mu.Unlock()
	e.setByteLimit(t, payload*5/2)
	if got := len(testCollectCandidateSubjects(t, e)); got != 3 {
		t.Fatalf("a two-record byte budget fetched %d record(s), want 3 "+
			"(the budget is exceeded by at most the one record that crosses it)", got)
	}
}

// TestOrphanSweepCursorNormalizesWhenRetentionAdvances pins the one case that is
// ordinary progress rather than an unusable cursor: retention moving FirstSeq past
// us walks forward from the new floor, and does NOT reseed.
func TestOrphanSweepCursorNormalizesWhenRetentionAdvances(t *testing.T) {
	e := testNewOrphanEnv(t, "cursor-retention")
	e.setGraces(t, 0, 0)
	var seeds int
	e.asm.mu.Lock()
	e.asm.testQoS2SweepSeed = func(firstSeq, _ uint64) uint64 { seeds++; return firstSeq }
	e.asm.qos2SweepCursor, e.asm.qos2SweepSeeded = 5, true
	e.asm.mu.Unlock()

	if got := e.asm.qos2SweepStart(100, 200); got != 100 {
		t.Fatalf("a cursor behind FirstSeq must normalize forward to it, got %d", got)
	}
	if seeds != 0 {
		t.Fatal("retention advancing FirstSeq must not reseed the cursor")
	}

	// A cursor the stream can no longer contain at all IS unusable, and reseeds.
	e.asm.mu.Lock()
	e.asm.qos2SweepCursor = 9999
	e.asm.mu.Unlock()
	if got := e.asm.qos2SweepStart(100, 200); got != 100 || seeds != 1 {
		t.Fatalf("an out-of-range cursor must reseed (start %d, seeds %d)", got, seeds)
	}
}

func (e *testOrphanEnv) consumerExists(t *testing.T, durable string) bool {
	t.Helper()
	ci, err := e.asm.jsa.lookupConsumer(mqttOutStreamName, durable)
	if err != nil {
		if isErrorOtherThan(err, JSConsumerNotFoundErr) {
			t.Fatalf("lookup consumer %q: %v", durable, err)
		}
		return false
	}
	return ci != nil
}

// ---------------------------------------------------------------------------
// Teardown marker adoption
// ---------------------------------------------------------------------------

// claimLikeADeadOwner commits the session's teardown claim batch as an owner that then died
// leaves it (issue #133): the marker with its generation's Outstanding entry, binding record and
// discarding closure, and nothing deleted.
func (e *testOrphanEnv) claimLikeADeadOwner(t *testing.T) {
	t.Helper()
	prev, prevSeq, err := e.asm.jsa.requireAuthority(e.sess.id, e.asm.sessStreamEpoch)
	if err != nil || prev == nil {
		t.Fatalf("no authority to claim under: %v", err)
	}
	if err := testCommitTeardownClaim(e.asm, e.sess.id, prev, prevSeq); err != nil {
		t.Fatalf("committing the teardown claim: %v", err)
	}
}

// TestOrphanSweepAdoptsAnAbandonedTeardown pins that a marked record does not pin
// its resources forever, and that a marker inside the grace still does.
func TestOrphanSweepAdoptsAnAbandonedTeardown(t *testing.T) {
	e := testNewOrphanEnv(t, "adopt-teardown")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")

	// Mark the record as a broker that claimed the teardown and then died.
	e.claimLikeADeadOwner(t)
	e.dropLocalSession()

	// Inside the grace: the marked record still protects everything it names. The
	// reference is the real cluster clock, so the marker is genuinely young.
	e.setGraces(t, time.Hour, time.Hour)
	e.asm.adoptAbandonedTeardowns(e.s)
	cur, _, err := e.asm.loadFenceSession(e.sess.idHash)
	if err != nil || cur == nil || cur.Teardown == nil {
		t.Fatal("a teardown marker inside the grace was adopted early")
	}
	if !e.holdPresent(t, holdSubject) {
		t.Fatal("resources named by a young marked record were destroyed")
	}

	// Past it: the teardown is finished and the record released.
	e.setGraces(t, 0, 0)
	e.asm.adoptAbandonedTeardowns(e.s)
	e.asm.adoptAbandonedTeardowns(e.s)
	cur, _, err = e.asm.loadFenceSession(e.sess.idHash)
	if err != nil {
		t.Fatalf("loading the session record: %v", err)
	}
	if cur != nil {
		t.Fatalf("an aged abandoned teardown was not finished: %+v", cur.Teardown)
	}
	if e.holdPresent(t, holdSubject) {
		t.Fatal("the adopted teardown did not destroy the retired incarnation's inbound QoS 2 state")
	}
}

// TestOrphanSweepFailedAdoptionKeepsReferencesLive pins the fail-closed half: an
// adoption that could not complete leaves the marked record in place, and the
// reference snapshot then still counts it.
func TestOrphanSweepFailedAdoptionKeepsReferencesLive(t *testing.T) {
	e := testNewOrphanEnv(t, "failed-adoption")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")

	e.claimLikeADeadOwner(t)
	e.dropLocalSession()
	e.setGraces(t, 0, 0)

	// A record whose re-read cannot be resolved is never adopted. The seam stays
	// installed across the whole sweep: the point is that a sweep which CANNOT finish
	// the teardown must still treat everything the marker names as referenced.
	e.asm.mu.Lock()
	e.asm.testSessionLoad = func(string) (*mqttPersistedSession, uint64, error) {
		return nil, 0, fmt.Errorf("injected")
	}
	e.asm.mu.Unlock()
	e.asm.sweepOrphanedQoS2State(e.s)
	if !e.holdPresent(t, holdSubject) {
		t.Fatal("resources preserved by an unfinished teardown were classified as orphans")
	}
	e.asm.mu.Lock()
	e.asm.testSessionLoad = nil
	e.asm.mu.Unlock()

	cur, _, err := e.asm.loadFenceSession(e.sess.idHash)
	if err != nil || cur == nil || cur.Teardown == nil {
		t.Fatal("a failed adoption removed or altered the marker")
	}
	// And the still-marked record is what counted as the reference.
	refs, _, err := e.asm.buildSessionRefs()
	if err != nil {
		t.Fatalf("buildSessionRefs: %v", err)
	}
	if !refs.hasInbound(e.sess.idHash, cur.Gen) {
		t.Fatal("a teardown-marked record stopped counting as a reference after a failed adoption")
	}
}

// ---------------------------------------------------------------------------
// Wiring
// ---------------------------------------------------------------------------

// TestOrphanSweepRunsAtAccountManagerStartup pins the OTHER call site.
//
// The periodic ticker is the obvious one, but the startup pass is what converges a
// leak left by a broker that died while this one was down — and a broker that
// restarts more often than the tick interval would otherwise never sweep at all. It
// has to be observed through a package-level counter, because a fresh account
// manager starts sweeping before a test can reach into it.
func TestOrphanSweepRunsAtAccountManagerStartup(t *testing.T) {
	before := mqttOrphanSweepRuns.Load()
	testNewOrphanEnv(t, "startup-sweep")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if mqttOrphanSweepRuns.Load() > before {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("creating an account manager did not run the orphan sweep at startup")
}

// TestOrphanSweepRunsFromTheAccountSweepLoop pins that the reconciliation is
// actually reached from the account manager's periodic ticker, not merely callable.
func TestOrphanSweepRunsFromTheAccountSweepLoop(t *testing.T) {
	// The ticker interval is read once, when the account manager starts its sweep
	// goroutine, so it has to be in place before the env exists.
	defer setMQTTSessionExpirySweepInterval(100 * time.Millisecond)()

	e := testNewOrphanEnv(t, "sweep-loop")
	e.setGraces(t, 0, 0)
	holdSubject := e.hold(t, 1, nuid.Next(), "payload")
	e.forget(t)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if !e.holdPresent(t, holdSubject) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the periodic account sweep never reconciled an orphaned inbound QoS 2 hold")
}

// ---------------------------------------------------------------------------
// The PUBREL orphan class
// ---------------------------------------------------------------------------

// testCreatePubRelConsumer provisions a session incarnation's PUBREL consumer with
// exactly the three names mqttPubRelNames derives, as the broker does.
func testCreatePubRelConsumer(t *testing.T, e *testOrphanEnv, idHash, gen string) string {
	t.Helper()
	subject, deliver, durable := mqttPubRelNames(idHash, gen)
	if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{
		Stream: mqttOutStreamName,
		Config: ConsumerConfig{
			Durable:        durable,
			FilterSubject:  subject,
			DeliverSubject: deliver,
			AckPolicy:      AckExplicit,
			DeliverPolicy:  DeliverNew,
			MaxAckPending:  1024,
		},
	}); err != nil {
		t.Fatalf("create PUBREL consumer %q: %v", durable, err)
	}
	return durable
}

// testOwnedPubRel is a PUBREL consumer whose name its production op claimed LIVE.
type testOwnedPubRel struct {
	durable, idHash, gen, inc string
	first                     *mqttOutboundAuthority
}

// liveOwnedPubRelConsumer persists a client's session, claims its generation's PUBREL name LIVE
// with opProvisionResource, as ensurePubRelConsumerSubscription does, and creates the consumer.
// The session is neither registered nor left resident.
func (e *testOrphanEnv) liveOwnedPubRelConsumer(t *testing.T, clientID string) testOwnedPubRel {
	t.Helper()
	sess, _, err := e.asm.createOrRestoreSession(clientID, e.s.getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession %q: %v", clientID, err)
	}
	testAcceptRigConnection(t, e.asm, sess, e.s.createInternalAccountClient())
	tok := sess.beginRecordTx()
	serr := sess.save(tok)
	if terr := sess.endRecordTx(tok); terr != nil && serr == nil {
		serr = terr
	}
	if serr != nil {
		t.Fatalf("persisting the session record of %q: %v", clientID, serr)
	}
	jsa, epoch := &e.asm.jsa, e.asm.sessStreamEpoch
	al := jsa.loadOutboundAuthority(clientID, epoch)
	if al.status != mqttOutboundValid || al.rec == nil || al.rec.State != mqttAuthorityServing {
		t.Fatalf("fixture: %q has no serving authority: %v", clientID, al.status)
	}
	first := al.rec
	idHash, gen := sess.idHash, first.Gen
	_, _, durable := mqttPubRelNames(idHash, gen)
	inc := mqttNewInflightNonce()
	if _, err := jsa.opProvisionResource(clientID, epoch, mqttNewInflightNonce(), "op-provision-pubrel",
		first.Gen, first.Tenure, inc, durable, mqttResourcePubRelConsumer); err != nil {
		t.Fatalf("claiming PUBREL name %q: %v", durable, err)
	}
	testCreatePubRelConsumer(t, e, idHash, gen)
	return testOwnedPubRel{durable: durable, idHash: idHash, gen: gen, inc: inc, first: first}
}

// retiredPubRelConsumer leaves a client's PUBREL consumer standing under a RETIRED name: the
// state between its deletion's authorization and the physical delete (a crash there), and the
// state a delayed CREATE after that delete reproduces. It is the orphan the PUBREL sweep exists
// to reap (issue #107 §5.1 points 5-6).
//
// Every record on the way is produced by its production op, never planted. The name is claimed
// LIVE by opProvisionResource before the CREATE, as ensurePubRelConsumerSubscription claims it.
// A clean start then DISCARDS the generation — prepare, metadata commit, finalize, the three
// steps a clean-start CONNECT drives — which closes it discarding and replaces the session
// record with the successor generation's. From there the fixture drives the two ops the
// discarded generation's recovery executor drives on a PUBREL consumer
// (TestDiscardedGenerationRetiresItsPubRelConsumer runs that executor end to end under the fulltests tag):
// opDisposeDiscarded records the decision, and opAuthorizeDeletion — the SOLE producer of a
// RETIRED name ownership — retires the name in the same batch that authorizes the resource's
// deletion. It stops before the executor's delete.
//
// The session is neither registered nor left resident, so nothing but its successor's record
// speaks for the client, and that record names a different generation: the consumer is a
// candidate exactly as a crashed broker's would be.
func (e *testOrphanEnv) retiredPubRelConsumer(t *testing.T, clientID string) (durable, idHash, gen string) {
	t.Helper()
	o := e.liveOwnedPubRelConsumer(t, clientID)
	e.retireOwnedPubRel(t, clientID, o)
	return o.durable, o.idHash, o.gen
}

// retireOwnedPubRel drives a LIVE-owned PUBREL name to RETIRED the way production does:
// a discarding clean start, then the recovery executor's two ops. See retiredPubRelConsumer.
func (e *testOrphanEnv) retireOwnedPubRel(t *testing.T, clientID string, o testOwnedPubRel) {
	t.Helper()
	jsa, epoch := &e.asm.jsa, e.asm.sessStreamEpoch
	first, inc := o.first, o.inc
	durable, idHash, gen := o.durable, o.idHash, o.gen

	// The clean start that discards the generation.
	_, _ = idHash, first
	testAcceptAndBind(t, jsa, e.asm.domainTk, clientID, epoch, "txn-clean-"+mqttNewInflightNonce(), _EMPTY_,
		mqttNewInflightNonce(), true)
	if err := jsa.requireDiscardingClosure(clientID, epoch, gen); err != nil {
		t.Fatalf("fixture: generation %q of %q was not closed discarding: %v", gen, clientID, err)
	}

	// The executor's two ops on the discarded generation's PUBREL consumer.
	if _, err := jsa.opDisposeDiscarded(clientID, epoch, mqttNewInflightNonce(), gen, inc); err != nil {
		t.Fatalf("recording the discard of PUBREL consumer %q: %v", durable, err)
	}
	if _, err := jsa.opAuthorizeDeletion(clientID, epoch, mqttNewInflightNonce(), "op-authorize-pubrel",
		gen, inc); err != nil {
		t.Fatalf("authorizing the deletion of PUBREL consumer %q: %v", durable, err)
	}
	// The fixture reached its route: both halves of the pair stand, for this owner.
	own, _, oerr := jsa.loadNameOwnershipPhysical(epoch, mqttOwnedStreamOut, durable)
	if oerr != nil || own == nil || own.State != mqttNameOwnRetired || own.OwnerGen != gen || own.OwnerInc != inc {
		t.Fatalf("fixture: PUBREL name %q is not RETIRED for %q/%q: %+v (%v)", durable, gen, inc, own, oerr)
	}
	r, _, rerr := jsa.loadOutboundResource(clientID, epoch, gen, inc)
	if rerr != nil || r == nil || r.State != mqttResourceDeleteAuthorized {
		t.Fatalf("fixture: PUBREL resource %q is not DeleteAuthorized: %+v (%v)", inc, r, rerr)
	}
}

// unownedPubRelConsumer creates a PUBREL consumer whose name no ownership record claims, and
// plants the retirement watermark for its generation: everything the pre-ownership sweep took
// as its licence — no record, no resident, a matching watermark — and nothing the converted
// sweep accepts. A missing ownership record is WITHHELD, never read as permission.
func (e *testOrphanEnv) unownedPubRelConsumer(t *testing.T, clientID string) string {
	t.Helper()
	// A generation of a lifecycle this client's registry records as retired: the client has no
	// authority, as a crashed broker's leaves none it can reach.
	gen := testLifecycleGen(t, 1, 0)
	durable := testCreatePubRelConsumer(t, e, getHash(clientID), gen)
	e.retireClient(t, clientID, gen)
	return durable
}

// sweepPubRelConsumers runs one PUBREL pass in production's order — the in-flight walk that
// discovers RETIRED names, then the arm — and returns what the walk discovered, so a test can
// assert on admission itself rather than only on what survived.
func (e *testOrphanEnv) sweepPubRelConsumers(t *testing.T) []*mqttPubRelCandidate {
	t.Helper()
	_, _, cands, err := e.asm.collectInflightCandidates(e.s)
	if err != nil {
		t.Fatalf("collectInflightCandidates: %v", err)
	}
	e.asm.deleteOrphanPubRelConsumers(e.s, cands)
	return cands
}

// testPubRelDiscovered reports whether durable is among the discovered candidates.
func testPubRelDiscovered(cands []*mqttPubRelCandidate, durable string) bool {
	for _, c := range cands {
		if c.durable == durable {
			return true
		}
	}
	return false
}

// TestOrphanSweepReapsAnOrphanedPubRelDurable is test 9: the companion half. A PUBREL
// durable on $MQTT_out under a spent name was referenced by NOTHING before this class
// existed — sweepOrphanedConsumers lists $MQTT_msgs only — so it held its interest-retained PUBRELs forever.
//
// What licenses the delete is the name's RETIRED ownership (issue #107 §5.1 point 5), and it is
// also what DISCOVERS the candidate: the in-flight walk reads the ownership record, and no
// $MQTT_out listing is taken. A LIVE-owned or ownerless consumer is never a candidate.
func TestOrphanSweepReapsAnOrphanedPubRelDurable(t *testing.T) {
	t.Run("a RETIRED durable is reaped on the first pass; an unowned one is withheld", func(t *testing.T) {
		// The PRODUCTION graces, deliberately: a spent name has no construction window, so
		// nothing here waits for a second sighting.
		e := testNewOrphanEnv(t, "pubrel-orphan")
		durable, _, _ := e.retiredPubRelConsumer(t, "pubrel-gone")
		// The missing-ownership arm, in the same pass: its generation proven retired, and
		// claimed by no ownership record.
		unowned := e.unownedPubRelConsumer(t, "pubrel-unowned")

		cands := e.sweepPubRelConsumers(t)
		if !testPubRelDiscovered(cands, durable) {
			t.Fatalf("the RETIRED name %q was not discovered from its ownership record", durable)
		}
		if e.consumerExists(t, durable) {
			t.Fatal("a PUBREL durable under a RETIRED name survived the pass that discovered it")
		}
		if testPubRelDiscovered(cands, unowned) || !e.consumerExists(t, unowned) {
			t.Fatal("a PUBREL durable whose name no ownership record claims was a candidate or was deleted: " +
				"a missing record is withheld, never read as permission")
		}
	})

	t.Run("a LIVE name is never discovered", func(t *testing.T) {
		e := testNewOrphanEnv(t, "pubrel-live")
		o := e.liveOwnedPubRelConsumer(t, "pubrel-live-owner")
		// Its record still names its generation, which would veto the delete anyway; so the
		// assertion is on admission, where admitting a LIVE name would otherwise hide.
		for i := 0; i < 2; i++ {
			if testPubRelDiscovered(e.sweepPubRelConsumers(t), o.durable) {
				t.Fatalf("PUBREL name %q was admitted while its ownership stands LIVE", o.durable)
			}
		}
		if !e.consumerExists(t, o.durable) {
			t.Fatal("a PUBREL durable under a LIVE name was deleted")
		}
	})

	t.Run("one only a local session references is untouched", func(t *testing.T) {
		e := testNewOrphanEnv(t, "pubrel-local")
		idHash, gen := e.sess.idHash, e.sess.gen
		durable := testCreatePubRelConsumer(t, e, idHash, gen)
		// The create-before-save window: the consumer exists, the record naming it does
		// not, and no ownership record claims the name either.
		e.dropSessionRecord(t)

		e.sweepPubRelConsumers(t)
		e.sweepPubRelConsumers(t)
		if !e.consumerExists(t, durable) {
			t.Fatal("a PUBREL durable created by a live local session was reaped inside the " +
				"create-before-save window")
		}
	})

	t.Run("a record naming the generation vetoes the delete", func(t *testing.T) {
		e := testNewOrphanEnv(t, "pubrel-late-save")
		durable, idHash, gen := e.retiredPubRelConsumer(t, "pubrel-late-saver")
		// A record that names the retired generation: RETIRED rules out a legitimate use, but
		// the arm declines to argue with a record that still names the generation.
		e.asm.mu.Lock()
		e.asm.testSessionLoad = func(hash string) (*mqttPersistedSession, uint64, error) {
			if hash != idHash {
				return nil, 0, nil
			}
			return &mqttPersistedSession{ID: "pubrel-late-saver", Gen: gen}, 7, nil
		}
		e.asm.mu.Unlock()
		t.Cleanup(func() {
			e.asm.mu.Lock()
			e.asm.testSessionLoad = nil
			e.asm.mu.Unlock()
		})

		if !testPubRelDiscovered(e.sweepPubRelConsumers(t), durable) {
			t.Fatalf("fixture: the RETIRED name %q was not discovered, so its survival proves nothing", durable)
		}
		if !e.consumerExists(t, durable) {
			t.Fatal("a PUBREL durable was deleted although the session record still names its generation")
		}
	})

	t.Run("a consumer a delayed CREATE resurrects is reaped on a later pass", func(t *testing.T) {
		e := testNewOrphanEnv(t, "pubrel-resurrected")
		durable, idHash, gen := e.retiredPubRelConsumer(t, "pubrel-resurrected-owner")
		if _, derr := e.asm.jsa.deleteConsumer(mqttOutStreamName, durable, false, mqttDeleteForeground); derr != nil {
			t.Fatalf("deleting the consumer: %v", derr)
		}
		// A pass that finds nothing standing under the name: nothing to do, nothing cached.
		if !testPubRelDiscovered(e.sweepPubRelConsumers(t), durable) {
			t.Fatalf("fixture: the RETIRED name %q was not discovered", durable)
		}
		// A queued CREATE lands after the delete, under the spent name. Nothing may adopt
		// the consumer it makes, so it is as much an orphan as the first one was.
		testCreatePubRelConsumer(t, e, idHash, gen)
		e.sweepPubRelConsumers(t)
		if e.consumerExists(t, durable) {
			t.Fatal("a consumer resurrected under a RETIRED name after a NotFound pass was never reaped")
		}
	})
}

// TestOrphanSweepPubRelValidatesTheConsumerConfig is test 15. The durable NAME is what
// attributes a consumer to a delivery path, so a consumer standing under a RETIRED name whose
// config disagrees with that name cannot be attributed at all, and the pre-delete lookup
// refuses it.
func TestOrphanSweepPubRelValidatesTheConsumerConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mangle func(cfg *ConsumerConfig, idHash string)
	}{
		{"another generation's filter", func(cfg *ConsumerConfig, idHash string) {
			cfg.FilterSubject = mqttPubRelSubjectPrefix + idHash + mqttSessGenTk(mqttNewSessGen(), ".")
		}},
		{"another generation's delivery subject", func(cfg *ConsumerConfig, idHash string) {
			cfg.DeliverSubject = mqttPubRelDeliverySubjectPrefix + idHash + mqttSessGenTk(mqttNewSessGen(), ".")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewOrphanEnv(t, "pubrel-badcfg")
			durable, idHash, gen := e.retiredPubRelConsumer(t, "pubrel-badcfg-owner")
			// Replace the fixture's consumer with a mismatched one under the same RETIRED name.
			if _, derr := e.asm.jsa.deleteConsumer(mqttOutStreamName, durable, false, mqttDeleteForeground); derr != nil {
				t.Fatalf("deleting the fixture's consumer: %v", derr)
			}
			subject, deliver, _ := mqttPubRelNames(idHash, gen)
			cfg := ConsumerConfig{
				Durable:        durable,
				FilterSubject:  subject,
				DeliverSubject: deliver,
				AckPolicy:      AckExplicit,
				DeliverPolicy:  DeliverNew,
				MaxAckPending:  1024,
			}
			tc.mangle(&cfg, idHash)
			if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttOutStreamName, Config: cfg}); err != nil {
				t.Fatalf("create mismatched PUBREL consumer: %v", err)
			}

			if !testPubRelDiscovered(e.sweepPubRelConsumers(t), durable) {
				t.Fatalf("fixture: the RETIRED name %q was not discovered", durable)
			}
			if !e.consumerExists(t, durable) {
				t.Fatal("a consumer whose live config does not match its name was deleted")
			}
		})
	}
}
