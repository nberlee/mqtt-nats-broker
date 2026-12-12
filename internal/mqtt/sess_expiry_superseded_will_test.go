package mqtt

import (
	"testing"
	"time"
)

// A resident expiry fire that finds its record superseded removes the resident and hands the
// record decision to a fresh timer. A disconnect parked on that resident (its write was
// unresolved at close, and its discard was put back) carries the closing connection's Will,
// which nothing else holds: the record route reads the record, not the parked action, and the
// eviction that would otherwise have taken the action finds no resident. So the hand-off takes
// the action with the resident and discharges its Will, as the eviction does (issue #238).
//
// The Will is a DELAYED one, so its discharge is a durable enqueue the test can observe at the
// store without racing a publication. The control parks no Will and must enqueue nothing.
//
// Mutation: drop the take from the hand-off and the parked Will is never enqueued.
func TestSupersededExpiryFireDischargesAParkedWill(t *testing.T) {
	for _, tc := range []struct {
		name string
		will bool
	}{
		{name: "a parked Will is discharged", will: true},
		{name: "control: a parked action with no Will enqueues nothing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewRecordExpiryEnv(t)
			cid, h := e.sess.id, e.sess.idHash
			// The Will is captured under the service account the enqueue's fence compares
			// against, whatever this env establishes it as.
			account, ok := e.s.serviceAccountForWill()
			if !ok {
				t.Fatal("fixture: the service account must be established for a delayed Will to enqueue")
			}
			enqueued := make(chan *mqttWillOutbox, 4)
			e.asm.mu.Lock()
			e.asm.testEnqueueStore = func(subject string, expectSeq uint64, rec *mqttWillOutbox) (uint64, error) {
				enqueued <- rec
				return e.asm.jsa.storeWillOutboxCAS(subject, expectSeq, rec)
			}
			e.asm.mu.Unlock()
			t.Cleanup(func() {
				e.asm.mu.Lock()
				e.asm.testEnqueueStore = nil
				e.asm.mu.Unlock()
			})
			handedOff := make(chan struct{}, 1)
			hh := func(x string, _ uint64) {
				if x == h {
					select {
					case handedOff <- struct{}{}:
					default:
					}
				}
			}
			mqttTestExpiryHandoffHookV.Store(&hh)
			t.Cleanup(func() { mqttTestExpiryHandoffHookV.Store(nil) })
			// The hand-off is signalled BEFORE the Will is discharged, and it schedules a fresh
			// record-route fire for the same client, so every assertion joins the ORIGINAL fire by
			// its own install token.
			exits := testWatchExpiryExits(t)

			// A peer's newer record moves the subject past the resident's sequence (planting
			// it stands up the client's serving authority), and the fire meets it before any
			// eviction: the record watch is quiet.
			e.plant(t, cid, time.Now().Unix()-10, 3600)

			// The resident as a parked close leaves it: unbound, its action parked, its own
			// write resolved. A delayed Will carries the anchor its delay-capable acceptance
			// allocated; without one the outbox publishes it immediately instead.
			action := &mqttDeferredDisconnect{disconnectedAt: time.Now().Unix() - 10, expiryInterval: 3600}
			if tc.will {
				action.will = testDelayedWill("superseded/parked")
				action.willUser, action.willAccount, action.willDelayed = "alice", account, true
				action.willDeadline = time.Now().Add(10 * time.Minute).UnixNano()
				action.willGen, action.willSessEpoch, action.willSessionSeq = e.sess.gen, e.asm.sessStreamEpoch, 1
				action.willAnchor = testArmWillAnchor(t, e.asm, cid)
			}
			e.sess.mu.Lock()
			e.sess.c = nil
			e.sess.deferredDisconnect = action
			e.sess.mu.Unlock()
			e.asm.addSession(e.sess, true)

			// The Will phase runs with no lock, no record token and no ownership gate held,
			// as the eviction's tail does: the discharge does JetStream work.
			// Every call must find both free, so a call made too early is not masked by a
			// later one.
			var fired, fenceHeld, gateHeld bool
			restore := setMQTTTestWillPhaseProbe(func(sess *mqttSession, asm *mqttAccountSessionManager) {
				fired = true
				if tok, ok := sess.tryBeginRecordTx(); ok {
					if terr := sess.endRecordTx(tok); terr != nil {
						t.Errorf("release the probe's fence: %v", terr)
					}
				} else {
					fenceHeld = true
				}
				if err := asm.lockSession(sess, nil); err == nil {
					asm.unlockSession(sess)
				} else {
					gateHeld = true
				}
			})
			t.Cleanup(restore)
			_, fire := e.arm(h, 0)
			select {
			case <-handedOff:
			case <-time.After(testRecordExpiryTimeout):
				t.Fatal("the fire did not take the superseded hand-off")
			}
			exits.mustExit(t, h, fire)

			e.sess.mu.Lock()
			left := e.sess.deferredDisconnect
			e.sess.mu.Unlock()
			if left != nil {
				t.Fatal("the hand-off removed the resident and left its parked action behind")
			}
			if !tc.will {
				select {
				case rec := <-enqueued:
					t.Fatalf("a parked action with no Will enqueued one: %+v", rec)
				default:
				}
				return
			}
			select {
			case rec := <-enqueued:
				if rec.Topic != "superseded/parked" {
					t.Fatalf("enqueued the wrong Will: %+v", rec)
				}
			default:
				t.Fatal("the superseded hand-off took the parked action and never discharged its Will")
			}
			if !fired || fenceHeld || gateHeld {
				t.Fatalf("the Will phase must run ungated with the record transaction closed: "+
					"fired=%v fenceHeld=%v gateHeld=%v", fired, fenceHeld, gateHeld)
			}
		})
	}
}

// When the eviction removes the resident first, it takes the parked action and discharges its
// Will, and the expiry fire armed before it finds nothing of its own to act on: the Will is
// delivered exactly once.
func TestEvictionFirstLeavesTheLateExpiryFireNoParkedWill(t *testing.T) {
	e := testNewEvictEnv(t, "superseded-evict-first")
	watch := e.watchDelivery(t, "will/topic")
	testPlantDeferredAction(t, e, false)
	h := e.sess.idHash
	e.asm.mu.Lock()
	e.asm.scheduleSessionExpiryLocked(e.s, h, time.Hour)
	fire := e.asm.pendingExpiries[h].token
	e.asm.mu.Unlock()

	done := e.armEvictObserver()
	e.remoteRecordWrite(t, "node2", "superseded-evict-first")
	if !testAwaitEvictDone(t, done) {
		t.Fatal("the persist observation must evict the displaced session")
	}
	e.asm.expireSessionFired(e.s, h, fire)

	first, err := watch.NextMsg(testRejectionWait)
	if err != nil || string(first.Data) != "parked-will" {
		t.Fatalf("the eviction must discharge the parked Will: %v %v", first, err)
	}
	if msg := e.deliveryBarrier(t, watch, "will/topic"); string(msg.Data) != "barrier" {
		t.Fatalf("the parked Will was delivered twice: then %q", msg.Data)
	}
}
