package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// What the record-watch eviction and the uncertain-write resolver log before their 0x89
// disposal (issue #190).
//
// Both routes used to print only the vocabulary line every route shares, so an occurrence
// could not say which route ran, what triggered it or what the store answered. Each now
// logs its observations first, at Warn. These tests assert the CONTENT and LEVEL of those
// lines, and that the eviction's line precedes the vocabulary line: a line naming the
// wrong trigger or the wrong read is worse than none.
//
// None of these tests is parallel: they replace the server's logger, and some install
// process-global hooks.

// levelCapture records each log line with its level.
type levelCapture struct {
	mu    sync.Mutex
	lines []string
}

func (lc *levelCapture) Enabled(context.Context, slog.Level) bool { return true }

func (lc *levelCapture) Handle(_ context.Context, r slog.Record) error {
	lc.mu.Lock()
	lc.lines = append(lc.lines, r.Level.String()+" "+r.Message)
	lc.mu.Unlock()
	return nil
}

func (lc *levelCapture) WithAttrs([]slog.Attr) slog.Handler { return lc }
func (lc *levelCapture) WithGroup(string) slog.Handler      { return lc }

func (lc *levelCapture) snapshot() []string {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	return append([]string(nil), lc.lines...)
}

// find returns the indexes of the lines containing every part.
func (lc *levelCapture) find(parts ...string) []int {
	var out []int
	for i, line := range lc.snapshot() {
		ok := true
		for _, p := range parts {
			if !strings.Contains(line, p) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, i)
		}
	}
	return out
}

func captureLevels(s *Server) *levelCapture {
	lc := &levelCapture{}
	s.log.Store(slog.New(lc))
	return lc
}

// onlyWarn returns the single line containing every part, failing unless there is exactly
// one and it was logged at Warn.
func onlyWarn(t *testing.T, lc *levelCapture, parts ...string) (string, int) {
	t.Helper()
	idx := lc.find(parts...)
	if len(idx) != 1 {
		t.Fatalf("want exactly one line carrying %q, got %d: %q", parts, len(idx), lc.snapshot())
	}
	line := lc.snapshot()[idx[0]]
	if !strings.HasPrefix(line, slog.LevelWarn.String()+" ") {
		t.Fatalf("the line must be logged at Warn: %q", line)
	}
	return line, idx[0]
}

func requireParts(t *testing.T, line string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(line, p) {
			t.Fatalf("the line must carry %q: %q", p, line)
		}
	}
}

// evictionLine is the eviction's diagnostic line for clientID, failing unless there is
// exactly one, at Warn, and it precedes the vocabulary line.
func evictionLine(t *testing.T, lc *levelCapture, clientID string) string {
	t.Helper()
	line, diag := onlyWarn(t, lc, `session "`+clientID+`": its record moved past acknowledged sequence`)
	voc := lc.find(`session "`+clientID+`" `, mqttDisposalOwnershipUnsettled.logReason)
	if len(voc) == 0 {
		voc = lc.find(`session "`+clientID+`" `, mqttDisposalForked.logReason)
	}
	if len(voc) != 1 || diag > voc[0] {
		t.Fatalf("the observation line must precede the one vocabulary line: %q", lc.snapshot())
	}
	return line
}

func seqStr(n uint64) string { return strconv.FormatUint(n, 10) }

// TestAWatchEvictionReportsItsTriggerAndTheReload: a delivered peer record that moved past
// our acknowledged sequence evicts, and the line names the trigger, the Origin the
// delivered record states, our position, generation and lineage, and the reloaded
// record's sequence, Origin and lineage.
//
// Mutation: deleting the line must fail this test.
func TestAWatchEvictionReportsItsTriggerAndTheReload(t *testing.T) {
	e := testNewEvictEnv(t, "evictreport")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	e.sess.mu.Lock()
	ourSeq, gen, wid, pwid := e.sess.seq, e.sess.gen, e.sess.wid, e.sess.pwid
	e.sess.mu.Unlock()
	done := e.armEvictObserver()
	lc := captureLevels(e.s)

	var landed mqttPersistedSession
	seq := e.landRecord(t, func(ps *mqttPersistedSession) {
		ps.Origin = "nodeB"
		landed = *ps
	})
	e.deliverRecordObservation(t, seq, &mqttPersistedSession{ID: e.clientID, Origin: "nodeB"})
	if !testAwaitEvictDone(t, done) {
		t.Fatal("a moved record must evict")
	}

	line := evictionLine(t, lc, "evictreport")
	requireParts(t, line,
		"acknowledged sequence "+seqStr(ourSeq)+` of generation "`+gen+`"`,
		"trigger at sequence "+seqStr(seq)+` from a delivered record with Origin "nodeB"`,
		"decided at sequence "+seqStr(seq),
		"the reload read a record at sequence "+seqStr(seq)+` with Origin "nodeB" and lineage "`+
			landed.WID+`"/"`+landed.PWID+`"`,
		`our lineage "`+wid+`"/"`+pwid+`"`)
}

// TestAnEvictionKeepsItsTriggerApartFromTheReload: node A's delivery wakes the worker,
// node B's record lands before the reload and is never delivered. The worker decides at
// B's sequence, and the line must still name A's delivery as the trigger, at A's sequence.
//
// Mutation: logging the decision sequence as the trigger must fail this test.
func TestAnEvictionKeepsItsTriggerApartFromTheReload(t *testing.T) {
	e := testNewEvictEnv(t, "evictapart")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, false)
	lc := captureLevels(e.s)

	first := e.landRecord(t, func(ps *mqttPersistedSession) { ps.Origin = "nodeA" })
	e.deliverRecordObservation(t, first, &mqttPersistedSession{ID: e.clientID, Origin: "nodeA"})
	<-parked
	second := e.landRecord(t, func(ps *mqttPersistedSession) { ps.Origin = "nodeB" })
	if second <= first {
		t.Fatalf("fixture: the second record (%d) must land past the first (%d)", second, first)
	}
	close(release)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("a moved record must evict")
	}

	line := evictionLine(t, lc, "evictapart")
	requireParts(t, line,
		"trigger at sequence "+seqStr(first)+` from a delivered record with Origin "nodeA"`,
		"decided at sequence "+seqStr(second),
		"the reload read a record at sequence "+seqStr(second)+` with Origin "nodeB"`)
}

// TestAnEvictionWhoseReloadReadsNothingSaysSo: the record is gone when the worker reloads,
// so it concedes at the observation level and the line says the reload read no record.
func TestAnEvictionWhoseReloadReadsNothingSaysSo(t *testing.T) {
	e := testNewEvictEnv(t, "evictnorecord")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	e.sess.mu.Lock()
	ourSeq := e.sess.seq
	e.sess.mu.Unlock()
	done := e.armEvictObserver()
	lc := captureLevels(e.s)

	e.deleteRecordRemotely(t)
	trigger := ourSeq + 5
	e.deliverPersistObservation(t, trigger)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("an observation past our sequence must evict on an absent reload")
	}

	line := evictionLine(t, lc, "evictnorecord")
	requireParts(t, line,
		"trigger at sequence "+seqStr(trigger)+` from a delivered record with Origin "remoteid"`,
		"the reload read no record;")
}

// TestAnEvictionWhoseReloadFailsSaysSo: a reload that fails with an error other than "no
// message" is reported as a failed read with its error, not as an absent record. The
// decision is unchanged: the observation licenses the eviction either way.
//
// Mutation: reporting every reload error as "no record" must fail this test.
func TestAnEvictionWhoseReloadFailsSaysSo(t *testing.T) {
	e := testNewEvictEnv(t, "evictfailedread")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	e.sess.mu.Lock()
	ourSeq := e.sess.seq
	e.sess.mu.Unlock()
	done := e.armEvictObserver()
	lc := captureLevels(e.s)

	subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + e.idHash
	hook := func(_, subj string) error {
		if subj == subject {
			return errors.New("simulated reload timeout")
		}
		return nil
	}
	prev := mqttTestLoadLastMsgHookV.Load()
	mqttTestLoadLastMsgHookV.Store(&hook)
	t.Cleanup(func() { mqttTestLoadLastMsgHookV.Store(prev) })

	trigger := ourSeq + 5
	e.deliverPersistObservation(t, trigger)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the observation licenses the eviction even when the reload fails")
	}
	mqttTestLoadLastMsgHookV.Store(prev)

	line := evictionLine(t, lc, "evictfailedread")
	requireParts(t, line, "the reload read a failed read (simulated reload timeout)")
}

// TestAnEvictionOnTheOwnershipCheckNamesTheCheck: with the watch silent, the periodic
// ownership check finds the record moved and triggers the same eviction; the line names
// the check, not a delivery.
//
// Mutation: ignoring byCheck in mqttEvictTriggerSource must fail this test.
func TestAnEvictionOnTheOwnershipCheckNamesTheCheck(t *testing.T) {
	e := testNewEvictEnv(t, "evictbycheck")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	done := e.armEvictObserver()
	lc := captureLevels(e.s)

	seq := e.landRecord(t, func(ps *mqttPersistedSession) { ps.Origin = "nodeB" })
	e.asm.mu.Lock()
	e.asm.testSessRecordBackstopOff = false
	e.asm.mu.Unlock()
	e.asm.reconcileResidentRecordState(e.s)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the ownership check must evict a moved record")
	}

	line := evictionLine(t, lc, "evictbycheck")
	requireParts(t, line, "trigger at sequence "+seqStr(seq)+" from the periodic ownership check")
}

// TestAnEvictionNamesTheTriggerItDecided: a newer observation delivered while the worker
// is parked advances the trigger the worker then decides on, and the line names THAT
// observation's Origin, not the one that spawned the worker.
//
// Mutation: not updating the source when a running worker's trigger advances must fail
// this test.
func TestAnEvictionNamesTheTriggerItDecided(t *testing.T) {
	e := testNewEvictEnv(t, "evictfresher")
	e.bindSocketAttemptLog(t, mqttProtoLevel5)
	done := e.armEvictObserver()
	parked, release := e.parkEvictWorker(t, true)
	lc := captureLevels(e.s)

	resp, err := e.sess.jsa.storeSessionMsg(e.asm.domainTk, e.idHash, 0, []byte("{not-a-record"))
	if err != nil {
		t.Fatalf("land the undecodable record: %v", err)
	}
	e.deliverRecordObservation(t, resp.Sequence, &mqttPersistedSession{ID: e.clientID, Origin: "nodeA"})
	<-parked

	sib := e.landRecord(t, func(ps *mqttPersistedSession) { ps.Origin = "nodeB" })
	e.deliverRecordObservation(t, sib, &mqttPersistedSession{ID: e.clientID, Origin: "nodeB"})
	close(release)
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the eviction must apply from the freshest knowledge")
	}

	line := evictionLine(t, lc, "evictfresher")
	requireParts(t, line, "trigger at sequence "+seqStr(sib)+` from a delivered record with Origin "nodeB"`)
}

// TestADiagnosticTruncatesRecordSuppliedValues: Origin, WID and PWID come from whatever a
// record says, so each is bounded in the line.
func TestADiagnosticTruncatesRecordSuppliedValues(t *testing.T) {
	long := strings.Repeat("x", 10*mqttDiagFieldMax)
	body, err := json.Marshal(&mqttPersistedSession{Origin: long, WID: long, PWID: long})
	if err != nil {
		t.Fatal(err)
	}
	sm := &StoredMsg{Sequence: 7, Data: body}
	got := mqttDescribeRecordRead(sm, mqttDecodeSessionRecord(sm), nil)
	if strings.Contains(got, strings.Repeat("x", mqttDiagFieldMax+1)) {
		t.Fatalf("a record-supplied value must be truncated to %d bytes: %q", mqttDiagFieldMax, got)
	}
	if !strings.Contains(got, `"`+strings.Repeat("x", mqttDiagFieldMax)+`"...`) {
		t.Fatalf("a truncated value must say so: %q", got)
	}
	if src := mqttEvictTriggerSource(&mqttPersistedSession{Origin: long}, false); len(src) > 3*mqttDiagFieldMax {
		t.Fatalf("the trigger source must be bounded too: %d bytes", len(src))
	}
	empty := &StoredMsg{Sequence: 7, Data: []byte(`{}`)}
	if got := mqttDescribeRecordRead(empty, mqttDecodeSessionRecord(empty), nil); !strings.Contains(got, `Origin "" and lineage ""/""`) {
		t.Fatalf("missing values must read as empty: %q", got)
	}
}

// TestADiagnosticTellsTheReadOutcomesApart: only the store's explicit "no message" reads
// as no record; another error is a failed read, a reply with neither a message nor an
// error is an incomplete reply, and a body that does not decode says so.
//
// Mutations: reporting (nil, nil) as "no record", or any error as "no record", must fail
// this test.
func TestADiagnosticTellsTheReadOutcomesApart(t *testing.T) {
	for _, tc := range []struct {
		name string
		smsg *StoredMsg
		err  error
		want string
	}{
		{"explicit absence", nil, ApiErrors[JSNoMessageFoundErr], "no record"},
		{"failed read", nil, errors.New("timeout"), "a failed read (timeout)"},
		{"incomplete reply", nil, nil, "an incomplete reply (no message and no error)"},
		{"undecodable", &StoredMsg{Sequence: 9, Data: []byte("{not")}, nil, "an undecodable record at sequence 9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mqttDescribeRecordRead(tc.smsg, mqttDecodeSessionRecord(tc.smsg), tc.err); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// resolverLine is the resolver's diagnostic line for clientID, at Warn, exactly once.
func resolverLine(t *testing.T, lc *levelCapture, clientID string, base uint64) string {
	t.Helper()
	line, _ := onlyWarn(t, lc, `session "`+clientID+`": its unresolved record write on base sequence `+
		seqStr(base)+" is not ours")
	return line
}

// holdResolverGate claims broker A's session gate for the rest of the test, as the
// resolver's production callers do, so a record-watch eviction worker woken by the peer
// write below cannot take the record fence first.
func (e *testUncertainEnv) holdResolverGate(t *testing.T) {
	t.Helper()
	if err := e.a.asm.lockSession(e.sess, nil); err != nil {
		t.Fatalf("claim the session gate: %v", err)
	}
	t.Cleanup(func() { e.a.asm.unlockSession(e.sess) })
}

// TestAForeignResolutionReportsItsReadback: an unresolved write whose readback finds a
// peer's record resolves foreign, and the resolver logs the base it wrote on, what it read
// and our lineage.
//
// Mutation: deleting the line from the first readback's foreign arm must fail this test.
func TestAForeignResolutionReportsItsReadback(t *testing.T) {
	e := testNewUncertainEnv(t, "resolveforeign")
	lc := captureLevels(e.a.s)
	e.holdResolverGate(t)
	foreignBody, err := json.Marshal(&mqttPersistedSession{Origin: "nodeB", Subs: map[string]byte{"theirs": 2}})
	if err != nil {
		t.Fatal(err)
	}
	foreignSeq, err := mqttStoreSessionRecordCASBody(&e.b.asm.jsa, e.b.asm.domainTk, foreignBody, e.sess.idHash, e.base)
	if err != nil {
		t.Fatalf("competing write: %v", err)
	}

	if res, rerr := e.sess.resolveUncertainWrite(); res != mqttUncertainForeign {
		t.Fatalf("resolution = %v (err=%v), want foreign", res, rerr)
	}
	line := resolverLine(t, lc, "resolveforeign", e.base)
	requireParts(t, line, ": the readback read a record at sequence "+seqStr(foreignSeq)+` with Origin "nodeB"`,
		"; our lineage ")
}

// TestAForkedResolutionReportsItsReadback: a sibling of our acknowledged record (same
// parent, another WID) resolves forked, and the resolver logs it the same way.
//
// Mutation: deleting the line from the first readback's forked arm must fail this test.
func TestAForkedResolutionReportsItsReadback(t *testing.T) {
	e := testNewUncertainEnv(t, "resolveforked")
	lc := captureLevels(e.a.s)
	e.holdResolverGate(t)
	// The acknowledged pair {a,p}: a first record carries no parent, so the fixture states
	// one, as any later acknowledged write would have left it.
	ackWID, ackPWID := mqttNewRecordWID(), mqttNewRecordWID()
	e.sess.mu.Lock()
	e.sess.wid, e.sess.pwid = ackWID, ackPWID
	e.sess.mu.Unlock()
	sibWID := mqttNewRecordWID()
	siblingBody, err := json.Marshal(&mqttPersistedSession{Origin: "nodeB", WID: sibWID, PWID: ackPWID})
	if err != nil {
		t.Fatal(err)
	}
	sibSeq, err := mqttStoreSessionRecordCASBody(&e.b.asm.jsa, e.b.asm.domainTk, siblingBody, e.sess.idHash, e.base)
	if err != nil {
		t.Fatalf("sibling write: %v", err)
	}

	if res, rerr := e.sess.resolveUncertainWrite(); res != mqttUncertainForked {
		t.Fatalf("resolution = %v (err=%v), want forked", res, rerr)
	}
	line := resolverLine(t, lc, "resolveforked", e.base)
	requireParts(t, line, ": the readback read a record at sequence "+seqStr(sibSeq)+
		` with Origin "nodeB" and lineage "`+sibWID+`"/"`+ackPWID+`"`,
		`our lineage "`+ackWID+`"/"`+ackPWID+`"`)
}

// TestARejectedReattemptReportsItsRejection: a peer's write lands between the at-base
// readback and the re-attempt, so the re-attempt is CAS-rejected and the second readback
// finds the peer's record; the line carries the rejection's text and that readback.
//
// Mutation: deleting the re-attempt's foreign-arm line must fail this test.
func TestARejectedReattemptReportsItsRejection(t *testing.T) {
	e := testNewUncertainEnv(t, "resolvereattempt")
	lc := captureLevels(e.a.s)
	foreignBody := []byte(`{"origin":"nodeB","subs":{"theirs":2}}`)
	var foreignSeq uint64
	restore := setMQTTTestResolveReattemptHook(func(sess *mqttSession) {
		if sess != e.sess || foreignSeq != 0 {
			return
		}
		seq, err := mqttStoreSessionRecordCASBody(&e.b.asm.jsa, e.b.asm.domainTk, foreignBody, e.sess.idHash, e.base)
		if err != nil {
			t.Errorf("simulate the competing write: %v", err)
			return
		}
		foreignSeq = seq
	})
	defer restore()

	res, err := e.sess.resolveUncertainWrite()
	restore()
	if foreignSeq == 0 {
		t.Fatal("the seam never fired; the test proved nothing")
	}
	if res != mqttUncertainForeign {
		t.Fatalf("resolution = %v (err=%v), want foreign", res, err)
	}
	line := resolverLine(t, lc, "resolvereattempt", e.base)
	requireParts(t, line, "the re-attempt was rejected (", "wrong last sequence",
		") and the readback read a record at sequence "+seqStr(foreignSeq)+` with Origin "nodeB"`)
}

// TestAReattemptOnAVanishedRecordReportsIt: the record is deleted between the at-base
// readback and the re-attempt, so the re-attempt is rejected with wrong-last-sequence
// (10071), the readback finds nothing, and the resolver concludes foreign: the line says
// the readback read no record.
//
// Mutation: deleting the line from the re-attempt's Gone arm must fail this test.
func TestAReattemptOnAVanishedRecordReportsIt(t *testing.T) {
	e := testNewUncertainEnv(t, "resolvegone")
	lc := captureLevels(e.a.s)
	deleted := false
	restore := setMQTTTestResolveReattemptHook(func(sess *mqttSession) {
		if sess != e.sess || deleted {
			return
		}
		if err := e.b.asm.jsa.deleteMsg(mqttSessStreamName, e.base, true); err != nil {
			t.Errorf("delete the record: %v", err)
			return
		}
		deleted = true
	})
	defer restore()

	res, err := e.sess.resolveUncertainWrite()
	restore()
	if !deleted {
		t.Fatal("the seam never fired; the test proved nothing")
	}
	if res != mqttUncertainForeign {
		t.Fatalf("resolution = %v (err=%v), want foreign", res, err)
	}
	line := resolverLine(t, lc, "resolvegone", e.base)
	requireParts(t, line, "the re-attempt was rejected (", ") and the readback read no record;")
}
