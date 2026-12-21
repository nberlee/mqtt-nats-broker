package mqtt

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A parked disconnect action holds the only copy of its closing connection's Will, on the
// resident session alone (issue #238). So every route that takes a resident out of the maps
// either takes the action with it or is one at which none can be present, and a new route
// must be put here with its reason. A resumed session holds none: a settled action is re-driven
// through its owner before the bind, and the bind refuses one parked since (mqttProcessConnect, whose
// refusals remove through abandonAndRemove),
// so the removals that only ever see a bound or re-minted object are listed as such.
func TestEveryResidentRemovalAccountsForAParkedAction(t *testing.T) {
	want := map[string]string{
		// mqttProcessConnect's four refusals after the bind, which a parked action refuses (a settled
		// one was re-driven through its owner first), or a clean-start retirement, whose capsule took
		// it; the removal that also abandons the object (session_abandon.go) is theirs.
		"abandonAndRemove": "bound or re-minted: re-driven before the bind, or the capsule took it",
		// A bound connection's own close: the session was bound, so it carried none.
		"mqttHandleClosedClient": "bound until this close: nothing parked",
		// Takes the action in the critical section that detaches.
		"disposeForeignStateFenced": "takes it with the detach",
		// Its caller took the action it applies.
		"applyDeferredDisconnect": "the caller took it",
		// The superseded hand-off takes it; the overdue clear takes it on every final exit.
		"expireSessionFired": "takes it (both branches)",
		// Inherits the session of a bound clean close: nothing parked.
		"finishPendingDiscard": "the discard of a bound close: nothing parked",
		// Takes it in the removal's own critical section.
		"evictDecideOnce": "takes it with the removal",
		// The re-drive detaches the CONNECT's own bound object.
		"detachConnectingClientForReDrive": "bound to this CONNECT: the bind took it",
		// The capsule took it at the detach.
		"disposeCaptured": "the capsule took it",
	}
	got := map[string]int{}
	fset := token.NewFileSet()
	for _, file := range censusProductionFiles(t) {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		f, err := parser.ParseFile(fset, file, src, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if ok && (sel.Sel.Name == "removeSession" || sel.Sel.Name == "removeSessionIfCurrent") {
					got[fd.Name.Name]++
				}
				return true
			})
		}
	}
	var unlisted, gone []string
	for fn := range got {
		if _, ok := want[fn]; !ok {
			unlisted = append(unlisted, fn)
		}
	}
	for fn := range want {
		if got[fn] == 0 {
			gone = append(gone, fn)
		}
	}
	sort.Strings(unlisted)
	sort.Strings(gone)
	if len(unlisted) > 0 {
		t.Errorf("resident removals in %v are not accounted for: a parked action's Will is lost with "+
			"the resident unless the removal takes it or none can be present; list each here with its reason",
			unlisted)
	}
	if len(gone) > 0 {
		t.Errorf("listed removals %v no longer remove a resident: drop them from the census", gone)
	}
}

// shutdown's parked-Will discharge is wired after Phase 3, when no admitted worker can still
// hold an action, and before Phase 3b's owed-Will discards and Phase 4's JetStream stop.
func TestShutdownDischargesParkedWillsBetweenPhaseThreeAndPhaseThreeB(t *testing.T) {
	src, err := os.ReadFile("shim_public.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	start := strings.Index(body, "func (s *Server) runShutdown() {")
	if start < 0 {
		t.Fatal("runShutdown not found")
	}
	body = body[start:]
	wait := strings.Index(body, "s.willWorkerWG.Wait()")
	drain := strings.Index(body, "s.dischargeParkedWillsAtShutdown()")
	discard := strings.Index(body, "s.discardOwedImmediateWills()")
	if wait < 0 || drain < 0 || discard < 0 || !(wait < drain && drain < discard) {
		t.Fatalf("runShutdown must discharge parked Wills after its worker wait and before the owed-Will "+
			"discards (wait %d, discharge %d, discard %d)", wait, drain, discard)
	}
}

// testArmOverdueFire makes the env's resident overdue and installs the expiry entry a fire
// claims, returning that fire's token.
func testArmOverdueFire(t *testing.T, e *testRejectionEnv) uint64 {
	t.Helper()
	e.sess.mu.Lock()
	e.sess.disconnectedAt, e.sess.expiryInterval = time.Now().Add(-2*time.Minute).Unix(), 60
	e.sess.mu.Unlock()
	e.asm.mu.Lock()
	defer e.asm.mu.Unlock()
	e.asm.scheduleSessionExpiryLocked(e.s, e.idHash, time.Hour)
	return e.asm.pendingExpiries[e.idHash].token
}

// The overdue clear removes the resident PROVISIONALLY: a drain timeout puts it back, with its
// parked action, for a later fire; a clear that completes is final, and the action's Will is
// discharged exactly once (issue #238).
//
// A boundary that reads no claimable authority deleted nothing either, so it restores the same way.
//
// Mutation: drop the final-exit take and the completed arm never sees the Will. Take on the
// drain-timeout exit too and the restored arm sees it, and loses the action. Treat the
// unclaimable boundary as final and its arm loses the resident and the action.
func TestOverdueExpiryDischargesAParkedWillOnlyWhenTheRemovalIsFinal(t *testing.T) {
	// A refused fire schedules a real retry after mqttExpiryFireRetry; pushed out of every arm's
	// reach, so only the fires each arm drives itself act (testArmOverdueFire re-installs the
	// entry, which also voids an earlier timer's token).
	prevRetry := mqttExpiryFireRetry.Get()
	mqttExpiryFireRetry.Set(time.Hour)
	t.Cleanup(func() { mqttExpiryFireRetry.Set(prevRetry) })
	t.Run("a completed clear discharges it", func(t *testing.T) {
		e := testNewEvictEnv(t, "overdue-parked-final")
		watch := e.watchDelivery(t, "will/topic")
		testPlantDeferredAction(t, e, false)
		fire := testArmOverdueFire(t, e)
		e.asm.expireSessionFired(e.s, e.idHash, fire)
		if e.resident(e.sess) {
			t.Fatal("fixture: the overdue clear must complete and remove the resident")
		}
		first, err := watch.NextMsg(testRejectionWait)
		if err != nil || string(first.Data) != "parked-will" {
			t.Fatalf("the final removal must discharge the parked Will: %v %v", first, err)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
		}
	})
	t.Run("an unclaimable discard boundary restores it with the resident", func(t *testing.T) {
		e := testNewEvictEnv(t, "overdue-parked-unclaimable")
		watch := e.watchDelivery(t, "will/topic")
		action := testPlantDeferredAction(t, e, false)
		var reads atomic.Int32
		e.asm.mu.Lock()
		e.asm.testBoundaryAuthority = func(id string, load mqttAuthorityLoad) mqttAuthorityLoad {
			if id != e.clientID {
				return load
			}
			reads.Add(1)
			return mqttAuthorityLoad{status: mqttOutboundIndeterminate}
		}
		e.asm.mu.Unlock()
		t.Cleanup(func() {
			e.asm.mu.Lock()
			e.asm.testBoundaryAuthority = nil
			e.asm.mu.Unlock()
		})
		// Twice: each fire PROMOTES its own lease before the refused boundary, and the reopened
		// tracker must carry none of that debt.
		e.asm.expireSessionFired(e.s, e.idHash, testArmOverdueFire(t, e))
		e.asm.expireSessionFired(e.s, e.idHash, testArmOverdueFire(t, e))
		if reads.Load() < 2 {
			t.Fatal("fixture: the overdue clears never read their boundary authority")
		}
		e.sess.mu.Lock()
		tr := e.sess.leases
		e.sess.mu.Unlock()
		tr.mu.Lock()
		owners, promoted := tr.owners, tr.promoted
		tr.mu.Unlock()
		if owners != 0 || promoted != 0 {
			t.Fatalf("refused discards left lease debt on the reopened tracker: owners %d, promoted %d", owners, promoted)
		}
		// The re-arm backs off as a failed record load does: the entry carries the backoff, and
		// firing its own token again advances it rather than retrying at a fixed interval.
		entry := func() (uint64, time.Duration) {
			e.asm.mu.Lock()
			defer e.asm.mu.Unlock()
			p, ok := e.asm.pendingExpiries[e.idHash]
			if !ok {
				return 0, 0
			}
			return p.token, p.loadRetry
		}
		tok, first := entry()
		if tok == 0 || first == 0 {
			t.Fatalf("a refused discard must re-arm with a backoff: token %d, backoff %v", tok, first)
		}
		e.asm.expireSessionFired(e.s, e.idHash, tok)
		if _, second := entry(); second != mqttNextExpiryLoadRetry(first) {
			t.Fatalf("a second refused discard must advance the backoff to %v, got %v", mqttNextExpiryLoadRetry(first), second)
		}
		if !e.resident(e.sess) {
			t.Fatal("an unclaimable boundary deleted nothing, so the resident must be restored")
		}
		e.sess.mu.Lock()
		left := e.sess.deferredDisconnect
		e.sess.mu.Unlock()
		if left != action {
			t.Fatalf("the restored resident lost its parked action: %+v", left)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("a refused discard discharged the parked Will: %q", msg.Data)
		}
	})
	t.Run("a claim that cannot be established restores it, and the next fire completes", func(t *testing.T) {
		e := testNewEvictEnv(t, "overdue-parked-claim")
		watch := e.watchDelivery(t, "will/topic")
		action := testPlantDeferredAction(t, e, false)
		e.sess.mu.Lock()
		ledgerSubj := mqttGenLedgerSubject(e.sess.idHash, e.sess.gen)
		e.sess.mu.Unlock()
		var failing atomic.Bool
		var failed atomic.Int32
		failing.Store(true)
		load := func(_, subject string) error {
			if failing.Load() && subject == ledgerSubj {
				failed.Add(1)
				return errors.New("test: the store did not answer")
			}
			return nil
		}
		mqttTestLoadLastMsgHookV.Store(&load)
		t.Cleanup(func() { mqttTestLoadLastMsgHookV.Store(nil) })
		// The fire holds and PROMOTES its own lease, so this also proves the abandoned
		// retirement left the tracker's accounting able to drain again.
		e.asm.expireSessionFired(e.s, e.idHash, testArmOverdueFire(t, e))
		if failed.Load() == 0 {
			t.Fatal("fixture: the claim never read its generation ledger")
		}
		e.sess.mu.Lock()
		left := e.sess.deferredDisconnect
		e.sess.mu.Unlock()
		if !e.resident(e.sess) || left != action {
			t.Fatalf("a claim that could not be established must restore the resident and its action: resident %v, action %+v",
				e.resident(e.sess), left)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("a refused discard discharged the parked Will: %q", msg.Data)
		}
		failing.Store(false)
		e.asm.expireSessionFired(e.s, e.idHash, testArmOverdueFire(t, e))
		if e.resident(e.sess) {
			t.Fatal("the next fire, with the store answering, must complete the discard")
		}
		first, err := watch.NextMsg(testRejectionWait)
		if err != nil || string(first.Data) != "parked-will" {
			t.Fatalf("the completed discard must discharge the parked Will: %v %v", first, err)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
		}
	})
	t.Run("a drain timeout restores it with the resident", func(t *testing.T) {
		prev := mqttIncarnationDrainTimeout.Get()
		mqttIncarnationDrainTimeout.Set(300 * time.Millisecond)
		t.Cleanup(func() { mqttIncarnationDrainTimeout.Set(prev) })
		e := testNewEvictEnv(t, "overdue-parked-restored")
		watch := e.watchDelivery(t, "will/topic")
		action := testPlantDeferredAction(t, e, false)
		e.sess.mu.Lock()
		tr := e.sess.leases
		e.sess.mu.Unlock()
		held, ok := tr.acquire()
		if !ok {
			t.Fatal("fixture: an outstanding lease must be acquirable")
		}
		fire := testArmOverdueFire(t, e)
		e.asm.expireSessionFired(e.s, e.idHash, fire)
		held.release()
		if !e.resident(e.sess) {
			t.Fatal("fixture: the drain timeout must restore the resident")
		}
		e.sess.mu.Lock()
		left := e.sess.deferredDisconnect
		e.sess.mu.Unlock()
		if left != action {
			t.Fatalf("the restored resident lost its parked action: %+v", left)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("a provisional removal discharged the parked Will: %q", msg.Data)
		}
	})
}

// A fire refused Will-worker admission (shutdown has closed dispatch) touches nothing: the
// action stays parked on the resident for shutdown's own discharge.
//
// Mutation: drop the admission and the fire removes the resident and takes the action after
// shutdown stopped waiting for workers.
func TestExpiryFireRefusedAdmissionLeavesTheParkedAction(t *testing.T) {
	e := testNewEvictEnv(t, "overdue-parked-refused")
	action := testPlantDeferredAction(t, e, false)
	fire := testArmOverdueFire(t, e)
	e.s.closeWillDispatch()
	t.Cleanup(func() { e.s.willWorkerWG.Wait() })
	e.asm.expireSessionFired(e.s, e.idHash, fire)
	if !e.resident(e.sess) {
		t.Fatal("a fire refused admission removed the resident")
	}
	e.sess.mu.Lock()
	left := e.sess.deferredDisconnect
	e.sess.mu.Unlock()
	if left != action {
		t.Fatalf("a fire refused admission took the parked action: %+v", left)
	}
}

// Graceful shutdown discharges the Will still parked on a resident, and only the Will: the
// action's lifetime terms (here a DISCONNECT that ended the session, possibly not yet on the
// record) stay parked as they were.
//
// Mutation: take the whole action and the lifetime terms are gone.
func TestShutdownDischargesAWillStillParkedOnAResident(t *testing.T) {
	t.Run("parked", func(t *testing.T) {
		e := testNewEvictEnv(t, "shutdown-parked")
		watch := e.watchDelivery(t, "will/topic")
		action := testPlantDeferredAction(t, e, false)
		e.sess.mu.Lock()
		action.expiryInterval = 0
		e.sess.mu.Unlock()
		// Where production runs it: Will dispatch closed, timers, claim loops and workers
		// joined (Phases 2 and 3), so a discharge that needed fresh admission would fail here.
		e.s.closeWillDispatch()
		e.s.willTimerWG.Wait()
		e.s.willClaimWG.Wait()
		e.s.willWorkerWG.Wait()
		e.s.dischargeParkedWillsAtShutdown()
		first, err := watch.NextMsg(testRejectionWait)
		if err != nil || string(first.Data) != "parked-will" {
			t.Fatalf("shutdown must discharge the parked Will: %v %v", first, err)
		}
		if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
			t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
		}
		e.sess.mu.Lock()
		left := e.sess.deferredDisconnect
		e.sess.mu.Unlock()
		if left != action || left.will != nil || left.expiryInterval != 0 {
			t.Fatalf("shutdown must leave the lifetime terms parked and take only the Will: %+v", left)
		}
	})
}

// Resolution and the sweep's rejection settlement may take a parked action, so each is admitted
// as a Will worker and shutdown's Phase 3 joins it; once shutdown closed Will dispatch, neither
// touches the action. Each route is driven for real (an uncertain write that resolves as ours;
// a rejected save over a peer's record, settled foreign), and its open-dispatch control proves
// the fixture reaches the take.
//
// Mutation: drop any of the three admissions and its refused arm takes the action after
// shutdown stopped waiting for workers.
func TestResolutionRefusedAdmissionLeavesTheParkedAction(t *testing.T) {
	for _, route := range []struct {
		name  string
		setup func(t *testing.T, e *testRejectionEnv, action *mqttDeferredDisconnect)
		drive func(e *testRejectionEnv)
	}{
		{
			name: "resolution",
			setup: func(t *testing.T, e *testRejectionEnv, action *mqttDeferredDisconnect) {
				e.sess.mu.Lock()
				seq := e.sess.seq
				e.sess.mu.Unlock()
				testMarkUncertain(e.sess, seq, testRecordBody(t, e.sess))
				if !e.sess.deferDisconnect(action) {
					t.Fatal("fixture: park the action on the unresolved write")
				}
			},
			drive: func(e *testRejectionEnv) {
				if err := e.asm.lockSession(e.sess, nil); err != nil {
					return
				}
				e.s.resolveUncertainSession(e.asm, e.sess)
				e.asm.unlockSession(e.sess)
			},
		},
		{
			// The route a delivery callback or a drain finalizer takes, with a client in hand.
			name: "a delivery path's resolution",
			setup: func(t *testing.T, e *testRejectionEnv, action *mqttDeferredDisconnect) {
				e.sess.mu.Lock()
				seq := e.sess.seq
				e.sess.mu.Unlock()
				testMarkUncertain(e.sess, seq, testRecordBody(t, e.sess))
				if !e.sess.deferDisconnect(action) {
					t.Fatal("fixture: park the action on the unresolved write")
				}
			},
			drive: func(e *testRejectionEnv) { e.sess.resolveUncertainNow(e.c) },
		},
		{
			name: "the sweep's rejection settlement",
			setup: func(t *testing.T, e *testRejectionEnv, action *mqttDeferredDisconnect) {
				e.dropPersistObservations(t, e.idHash)
				e.remoteRecordWrite(t, "node2", e.clientID)
				e.rejectSave(t, e.sess)
				e.sess.mu.Lock()
				e.sess.deferredDisconnect = action
				e.sess.mu.Unlock()
			},
			drive: func(e *testRejectionEnv) { e.asm.settleRejectionFromSweep(e.s, e.sess) },
		},
	} {
		for _, refused := range []bool{false, true} {
			name := route.name + "/control: dispatch open"
			if refused {
				name = route.name + "/dispatch closed"
			}
			t.Run(name, func(t *testing.T) {
				e := testNewRejectionEnv(t, "resolve-admission")
				action := &mqttDeferredDisconnect{
					disconnectedAt: time.Now().Add(-time.Minute).Unix(),
					expiryInterval: mqttSessionNeverExpire,
					willDeadline:   time.Now().Add(-time.Minute).UnixNano(),
					will:           &mqttWill{topic: []byte("will/topic"), message: []byte("parked-will")},
				}
				route.setup(t, e, action)
				if refused {
					e.s.closeWillDispatch()
					t.Cleanup(func() { e.s.willWorkerWG.Wait() })
				}
				route.drive(e)
				e.sess.mu.Lock()
				left := e.sess.deferredDisconnect
				e.sess.mu.Unlock()
				if !refused {
					if left == action {
						t.Fatal("fixture: the route never took the parked action, so its refusal proves nothing")
					}
					return
				}
				if left != action {
					t.Fatalf("a party refused admission took the parked action: %+v", left)
				}
			})
		}
	}
}

// Every take of a parked action is joined by graceful shutdown before it discharges what is
// still parked: the party runs on a client's goroutine (joined in Phase 1), or inside a unit
// admitted as a Will worker (joined in Phase 3), or provably takes nothing. A new taker must be
// put here with its join.
func TestEveryParkedActionTakerIsJoinedByShutdown(t *testing.T) {
	want := map[string]string{
		"mqttProcessConnect":             "CONNECT's re-drive, on the client's goroutine: Phase 1",
		"retireBoundIncarnationChecked":  "the CONNECT capsule (Phase 1); the gone retirement proves no action",
		"expireSessionFired":             "admitted",
		"evictDecideOnce":                "inside the admitted eviction worker",
		"resolveUncertainSession":        "admitted",
		"dischargeDeferredIfUnbound":     "inside resolveUncertainNow (admitted) or a client's goroutine",
		"disposeForeignStateFenced":      "under the gate of an admitted unit or a client's goroutine",
		"takeDeferredDisconnect":         "the locked take's wrapper",
		"redriveSettledPark":             "admitted",
		"dischargeParkedWillsAtShutdown": "shutdown's own walk",
	}
	takes := map[string]bool{"takeDeferredDisconnectLocked": true, "takeDeferredDisconnect": true, "takeParkedWillLocked": true}
	got := map[string]int{}
	fset := token.NewFileSet()
	for _, file := range censusProductionFiles(t) {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		f, err := parser.ParseFile(fset, file, src, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok && takes[sel.Sel.Name] {
						got[fd.Name.Name]++
					}
				}
				return true
			})
		}
	}
	var unlisted, gone []string
	for fn := range got {
		if _, ok := want[fn]; !ok {
			unlisted = append(unlisted, fn)
		}
	}
	for fn := range want {
		if got[fn] == 0 {
			gone = append(gone, fn)
		}
	}
	sort.Strings(unlisted)
	sort.Strings(gone)
	if len(unlisted) > 0 {
		t.Errorf("parked-action takes in %v are not accounted for: shutdown discharges what is still "+
			"parked only after every taker is joined; list each here with its join", unlisted)
	}
	if len(gone) > 0 {
		t.Errorf("listed takers %v no longer take a parked action: drop them from the census", gone)
	}
}

// A settled parked discard that could not complete (here: no claimable authority at its boundary)
// is re-driven by the periodic resident reconciliation, not left for a CONNECT that may never come:
// nothing else retries it, since resolution acts only on an unresolved write and the expiry sweep
// skips an expiry-zero record. The first pass re-parks it with the Will still owed; once the store
// answers, the next pass discards the session and delivers the Will exactly once.
//
// Mutation: skip the sweep's re-drive and the second pass leaves the session and its Will parked.
func TestTheSweepRedrivesASettledParkedDiscard(t *testing.T) {
	e := testNewRejectionEnv(t, "sweep-redrive")
	watch := e.watchDelivery(t, "will/topic")
	action := testPlantDeferredAction(t, e, false)
	e.sess.mu.Lock()
	action.expiryInterval = 0
	e.sess.mu.Unlock()
	var failed atomic.Bool
	e.asm.mu.Lock()
	e.asm.testBoundaryAuthority = func(id string, load mqttAuthorityLoad) mqttAuthorityLoad {
		if id == e.clientID && failed.CompareAndSwap(false, true) {
			return mqttAuthorityLoad{status: mqttOutboundIndeterminate}
		}
		return load
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testBoundaryAuthority = nil
		e.asm.mu.Unlock()
	})

	e.asm.reconcileResidentRecordState(e.s)
	if !failed.Load() {
		t.Fatal("fixture: the first pass never reached the discard boundary")
	}
	e.sess.mu.Lock()
	left := e.sess.deferredDisconnect
	e.sess.mu.Unlock()
	if !e.resident(e.sess) || left != action {
		t.Fatalf("a refused discard must leave the resident and its action: resident %v, action %+v", e.resident(e.sess), left)
	}
	if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
		t.Fatalf("a refused discard discharged the parked Will: %q", msg.Data)
	}

	e.asm.reconcileResidentRecordState(e.s)
	if e.resident(e.sess) {
		t.Fatal("the sweep's re-drive, with the store answering, must complete the discard")
	}
	if smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.idHash); err == nil && smsg != nil {
		t.Fatalf("the re-driven discard left the record at sequence %d", smsg.Sequence)
	}
	first, err := watch.NextMsg(testRejectionWait)
	if err != nil || string(first.Data) != "parked-will" {
		t.Fatalf("the re-driven discard must deliver the parked Will: %v %v", first, err)
	}
	if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
		t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
	}
}

// A re-drive that re-parks (the incarnation keeps failing to drain) does not hide the resident from
// the ownership check: a peer that took the client ID with a newer record, whose watch eviction was
// missed, is found in the same pass, and the eviction discharges the parked Will once while the
// peer's record stands.
//
// Mutation: skip the ownership check after a re-drive and the stale resident keeps the Will.
func TestARedriveThatReparksStillReachesTheOwnershipCheck(t *testing.T) {
	prev := mqttIncarnationDrainTimeout.Get()
	mqttIncarnationDrainTimeout.Set(200 * time.Millisecond)
	t.Cleanup(func() { mqttIncarnationDrainTimeout.Set(prev) })
	e := testNewRejectionEnv(t, "redrive-ownership")
	e.dropPersistObservations(t, e.idHash)
	e.setBackstop(true)
	watch := e.watchDelivery(t, "will/topic")
	action := testPlantDeferredAction(t, e, false)
	e.sess.mu.Lock()
	action.expiryInterval = 0
	tr := e.sess.leases
	e.sess.mu.Unlock()
	held, ok := tr.acquire()
	if !ok {
		t.Fatal("fixture: an outstanding lease must be acquirable")
	}
	t.Cleanup(held.release)
	peerSeq := e.remoteRecordWrite(t, "node2", e.clientID)

	done := e.armEvictObserver()
	e.asm.reconcileResidentRecordState(e.s)
	if !testAwaitEvictDone(t, done) || e.resident(e.sess) {
		t.Fatal("the pass must still evict the resident a peer's newer record displaced")
	}
	first, err := watch.NextMsg(testRejectionWait)
	if err != nil || string(first.Data) != "parked-will" {
		t.Fatalf("the eviction must discharge the parked Will: %v %v", first, err)
	}
	if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
		t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
	}
	if smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.idHash); err != nil || smsg == nil || smsg.Sequence != peerSeq {
		t.Fatalf("the peer's record must stand at %d: %v %v", peerSeq, smsg, err)
	}
}

// The re-drive's gate claim checks residency and binding in the critical section that claims the
// gate (lockUnboundResident): a stale snapshot pointer whose client ID a CONNECT has since given a
// replacement object never claims the gate that replacement needs, so its SUBSCRIBE or
// UNSUBSCRIBE is not refused by a sweep acting on an object that is gone.
func TestTheRedrivesGateClaimNeverTakesAReplacementsGate(t *testing.T) {
	e := testNewRejectionEnv(t, "redrive-stale")
	stale := e.sess
	replacement, _, err := e.asm.createOrRestoreSession(e.clientID, e.s.getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	e.asm.addSession(replacement, true)
	if err := e.asm.lockUnboundResident(stale, "test"); err == nil {
		e.asm.unlockSession(stale)
		t.Fatal("a replaced object claimed the client ID's gate")
	}
	e.asm.mu.RLock()
	_, held := e.asm.sessLocked[e.clientID]
	e.asm.mu.RUnlock()
	if held {
		t.Fatal("a refused claim left the client ID's gate held")
	}
	if err := e.asm.lockUnboundResident(replacement, "test"); err != nil {
		t.Fatalf("the unbound resident must claim its gate: %v", err)
	}
	e.asm.unlockSession(replacement)
	replacement.mu.Lock()
	replacement.c = e.c
	replacement.mu.Unlock()
	t.Cleanup(func() {
		replacement.mu.Lock()
		replacement.c = nil
		replacement.mu.Unlock()
	})
	if err := e.asm.lockUnboundResident(replacement, "test"); err == nil {
		e.asm.unlockSession(replacement)
		t.Fatal("a bound resident's gate was claimed as unbound")
	}
}

// The pending-discard finisher claims the gate only for its own object: still the client ID's
// resident, unbound, and on the tracker that owes the discard, checked in the critical section
// that claims it (lockPendingDiscard). A finisher that outlived its object (a CONNECT finished the
// discard and installed a replacement) resolves its retirement and exits without ever holding
// the replacement's gate.
//
// Mutation: drop the residency check and a replaced object's finisher claims the replacement's
// gate.
func TestThePendingDiscardFinisherNeverTakesAReplacementsGate(t *testing.T) {
	e := testNewRejectionEnv(t, "finisher-stale")
	stale := e.sess
	stale.mu.Lock()
	tr := stale.leases
	stale.mu.Unlock()
	tr.close()
	if _, armed := tr.armRetirementPending(func() {}); !armed {
		t.Fatal("fixture: a closing tracker must accept the obligation")
	}
	if got := e.asm.lockPendingDiscard(stale, tr); got != mqttPendingDiscardLockClaimed {
		t.Fatalf("the current object must claim its gate, got %v", got)
	}
	if got := e.asm.lockPendingDiscard(stale, tr); got != mqttPendingDiscardLockBusy {
		t.Fatalf("a held gate must read busy, got %v", got)
	}
	e.asm.unlockSession(stale)
	if got := e.asm.lockPendingDiscard(stale, newIncarnationTracker()); got != mqttPendingDiscardLockSuperseded {
		t.Fatalf("another tracker must read superseded, got %v", got)
	}

	replacement, _, err := e.asm.createOrRestoreSession(e.clientID, e.s.getOpts())
	if err != nil {
		t.Fatalf("createOrRestoreSession: %v", err)
	}
	e.asm.addSession(replacement, true)
	if got := e.asm.lockPendingDiscard(stale, tr); got != mqttPendingDiscardLockGone {
		t.Fatalf("a replaced object must read gone, got %v", got)
	}
	e.asm.mu.RLock()
	_, held := e.asm.sessLocked[e.clientID]
	e.asm.mu.RUnlock()
	if held {
		t.Fatal("a replaced object's claim left the replacement's gate held")
	}
	e.s.pendingDiscardFinisher(e.asm, stale, tr)()
	if tr.isRetirementPending() {
		t.Fatal("a finisher whose object is gone must resolve its pending mark")
	}
	e.asm.mu.RLock()
	_, held = e.asm.sessLocked[e.clientID]
	e.asm.mu.RUnlock()
	if held || !e.resident(replacement) {
		t.Fatalf("the stale finisher touched the replacement: gate held %v, resident %v", held, e.resident(replacement))
	}
}
