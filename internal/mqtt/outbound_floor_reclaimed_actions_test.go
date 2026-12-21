package mqtt

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Reclaiming an exchange's actions (issue #208): one listing of the exchange's action filter, each
// listed action read and deleted at its exact sequence, and done only when every listed action was
// handled within the budget. Every action here is a real one, written by the production acquisition
// (acquire, drain, acquire again on one admitted exchange).

// testActionsOnOneExchange admits one ordinary delivery and acquires k actions for its exchange,
// draining each token before the next acquisition, and returns the env, the generation and the
// exchange's nonce. It checks the k actions stand under the exchange's action filter.
func testActionsOnOneExchange(t *testing.T, clientID string, k int) (*testInflightEnv, string, string) {
	t.Helper()
	e, subject, tok, pi := testAcquireEnv(t, clientID)
	for i := 0; i < k; i++ {
		next := mqttSendToken{token: mqttNewInflightNonce(), slot: tok.slot}
		if i == 0 {
			next = tok
		}
		if !e.sess.acquirePublishAction(e.c, pi, &next) {
			t.Fatalf("acquisition %d of %d did not succeed", i+1, k)
		}
		if !e.sess.drainPublishAction(e.c, next) {
			t.Fatalf("draining acquisition %d of %d did not succeed", i+1, k)
		}
	}
	cur, _, err := e.asm.loadInflightRecord(subject)
	if err != nil || cur == nil {
		t.Fatalf("loading the admitted slot: %+v %v", cur, err)
	}
	gen := testGenOf(e)
	if got := testStandingActions(t, e, gen, cur.Lin); len(got) != k {
		t.Fatalf("the fixture must stand %d actions on exchange %q, found %d: %v", k, cur.Lin, len(got), got)
	}
	return e, gen, cur.Lin
}

// testStandingActions lists the action subjects standing under one exchange's filter.
func testStandingActions(t *testing.T, e *testInflightEnv, gen, nonce string) []string {
	t.Helper()
	subs, _, err := e.asm.jsa.streamSubjects(mqttSessStreamName, mqttActionWalkFilter(e.sess.idHash, gen, nonce))
	if err != nil {
		t.Fatalf("listing the actions of %q: %v", nonce, err)
	}
	out := make([]string, 0, len(subs))
	for s := range subs {
		out = append(out, s)
	}
	return out
}

// testReclaimRequests counts what one reclamation sent since a mark: the listings of the
// exchange's action filter, the reads of its action subjects and the message deletes.
type testReclaimRequests struct{ listings, reads, deletes int }

func testCountReclaimRequests(o *testJSAObserver, m int, filter string) testReclaimRequests {
	var n testReclaimRequests
	info := fmt.Sprintf(JSApiStreamInfoT, mqttSessStreamName)
	del := fmt.Sprintf(JSApiMsgDeleteT, mqttSessStreamName)
	prefix := strings.TrimSuffix(filter, "*")
	for _, ev := range o.since(m) {
		if ev.Kind != mqttJSARequestSent || ev.Reply == _EMPTY_ {
			continue
		}
		switch {
		case ev.Subject == info:
			var req JSApiStreamInfoRequest
			if json.Unmarshal(ev.Body, &req) == nil && req.SubjectsFilter == filter {
				n.listings++
			}
		case strings.HasPrefix(ev.Subject, prefix):
			n.reads++
		case ev.Subject == del:
			n.deletes++
		}
	}
	return n
}

// Every action of an exchange goes in one call, and the call lists the filter exactly once: no
// confirming listing after the complete one was handled.
func TestReclaimingAnExchangesActionsListsItsFilterOnce(t *testing.T) {
	const k = 3
	e, gen, nonce := testActionsOnOneExchange(t, "reclaim-actions-once", k)
	filter := mqttActionWalkFilter(e.sess.idHash, gen, nonce)
	o := testObserveJSA(t, &e.asm.jsa)
	m := o.mark()
	done, err := e.asm.jsa.deleteReclaimedActions(e.sess.id, gen, nonce, mqttFloorBatchPositions)
	got := testCountReclaimRequests(o, m, filter)
	if err != nil || !done {
		t.Fatalf("reclaiming %d actions within the budget: done %v err %v", k, done, err)
	}
	if want := (testReclaimRequests{listings: 1, reads: k, deletes: k}); got != want {
		t.Fatalf("reclaiming %d actions sent %+v, want %+v", k, got, want)
	}
	if left := testStandingActions(t, e, gen, nonce); len(left) != 0 {
		t.Fatalf("a reclamation reported done with actions standing: %v", left)
	}
	// AN EMPTY FILTER is done after its one listing.
	m = o.mark()
	if done, err := e.asm.jsa.deleteReclaimedActions(e.sess.id, gen, nonce, mqttFloorBatchPositions); err != nil || !done {
		t.Fatalf("an exchange with no action left: done %v err %v", done, err)
	}
	if got := testCountReclaimRequests(o, m, filter); got != (testReclaimRequests{listings: 1}) {
		t.Fatalf("an exchange with no action left sent %+v, want one listing", got)
	}
	// A ZERO BUDGET reads nothing and reports nothing done.
	m = o.mark()
	if done, err := e.asm.jsa.deleteReclaimedActions(e.sess.id, gen, nonce, 0); err != nil || done {
		t.Fatalf("a zero budget: done %v err %v", done, err)
	}
	if got := testCountReclaimRequests(o, m, filter); got != (testReclaimRequests{}) {
		t.Fatalf("a zero budget sent %+v", got)
	}
}

// A listing larger than the budget is not done: the duty must stand while an action does. The next
// call finishes it, and a budget exactly the listing's size is done in one call.
func TestReclaimingActionsPastTheBudgetIsNotDone(t *testing.T) {
	const k = 5
	e, gen, nonce := testActionsOnOneExchange(t, "reclaim-actions-budget", k)
	done, err := e.asm.jsa.deleteReclaimedActions(e.sess.id, gen, nonce, 2)
	if err != nil || done {
		t.Fatalf("reclaiming %d actions at budget 2: done %v err %v, want not done", k, done, err)
	}
	if left := testStandingActions(t, e, gen, nonce); len(left) != k-2 {
		t.Fatalf("budget 2 left %d of %d actions standing, want %d", len(left), k, k-2)
	}
	if done, err := e.asm.jsa.deleteReclaimedActions(e.sess.id, gen, nonce, k-2); err != nil || !done {
		t.Fatalf("a budget exactly the remaining %d actions: done %v err %v", k-2, done, err)
	}
	if left := testStandingActions(t, e, gen, nonce); len(left) != 0 {
		t.Fatalf("a reclamation reported done with actions standing: %v", left)
	}
}

// A peer reclaiming the same exchange deletes an action after this broker listed it and before it
// read it: the read finds nothing, which is handled, and the call is still done after one listing.
func TestAnActionAPeerDeletesBeforeItsReadIsHandled(t *testing.T) {
	const k = 3
	e, gen, nonce := testActionsOnOneExchange(t, "reclaim-actions-peer", k)
	filter := mqttActionWalkFilter(e.sess.idHash, gen, nonce)
	jsa := &e.asm.jsa
	// What stands is read BEFORE the hold is armed: the hold parks every listing of the stream.
	standing := testStandingActions(t, e, gen, nonce)
	if len(standing) != k {
		t.Fatalf("before the peer's delete %d actions stand, want %d", len(standing), k)
	}
	o := testObserveJSA(t, jsa)
	m := o.mark()
	h := o.hold(testSubjectIs(fmt.Sprintf(JSApiStreamInfoT, mqttSessStreamName)))
	type result struct {
		done bool
		err  error
	}
	res := make(chan result, 1)
	go func() {
		done, err := jsa.deleteReclaimedActions(e.sess.id, gen, nonce, mqttFloorBatchPositions)
		res <- result{done, err}
	}()
	if !h.waitParked(1, 10*time.Second) {
		o.release(h, nil)
		t.Fatal("the listing's reply was never parked")
	}
	// THE PEER'S DELETE, while the listing is parked: from this goroutine, never from inside the send
	// observer, whose caller is the send loop the delete needs.
	gone := standing[0]
	smsg, lerr := jsa.loadLastMsgFor(mqttSessStreamName, gone)
	if lerr != nil {
		o.release(h, nil)
		t.Fatalf("reading the action the peer deletes: %v", lerr)
	}
	if derr := jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true); derr != nil {
		o.release(h, nil)
		t.Fatalf("the peer's delete: %v", derr)
	}
	if again, aerr := jsa.loadLastMsgFor(mqttSessStreamName, gone); aerr == nil || again != nil {
		o.release(h, nil)
		t.Fatalf("the peer's delete left the action readable: %v %v", again, aerr)
	}
	m2 := o.mark()
	o.release(h, nil)
	var r result
	select {
	case r = <-res:
	case <-time.After(10 * time.Second):
		t.Fatal("the reclamation did not return after its listing was released")
	}
	if r.err != nil || !r.done {
		t.Fatalf("a peer's delete before the read: done %v err %v", r.done, r.err)
	}
	// The listing counted before the peer's requests; the reclamation's own reads and deletes after
	// the release.
	if got := testCountReclaimRequests(o, m, filter); got.listings != 1 {
		t.Fatalf("the reclamation listed %d times, want once", got.listings)
	}
	if got := testCountReclaimRequests(o, m2, filter); got != (testReclaimRequests{reads: k, deletes: k - 1}) {
		t.Fatalf("after the release the reclamation sent %+v, want %d reads and %d deletes", got, k, k-1)
	}
	if left := testStandingActions(t, e, gen, nonce); len(left) != 0 {
		t.Fatalf("a reclamation reported done with actions standing: %v", left)
	}
}
