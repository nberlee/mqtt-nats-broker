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

//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The issue #107 PUBCOMP arm: a register-backed QoS 2 exchange ends, durably, with the client's PUBCOMP —
// the exchange and its slot in one batch — and a live PUBREL action makes that ending
// pending-drain until the holder's own drain completes both records.

// testSharedQoS2Delivered connects a persistent subscriber of a shared subscription and delivers one
// QoS 2 message to it, unanswered: the register-backed QoS 2 delivery of a live client. An ordinary
// subscription's is the session window's and has no slot. It returns the exchange's lineage.
func testSharedQoS2Delivered(t *testing.T, o *Options, s *Server, clientID string) (net.Conn, *mqttReader,
	*mqttSession, uint16, string) {
	t.Helper()
	sub, subr := testMQTTConnectFor(t, "$share/pubcomp/foo", &mqttConnInfo{clientID: clientID}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { sub.Close() })
	testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "$share/pubcomp/foo", qos: 2}}, []byte{2})
	testMQTTFlush(t, sub, nil, subr)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: clientID + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { pub.Close() })
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))

	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatal("no resident session for the subscriber")
	}
	reg, _, err := asm.loadInflightRecord(testSlotSubject(sess, pi))
	if err != nil || reg == nil || !reg.selfContained() {
		t.Fatalf("the delivery's register is %+v (%v), want a self-contained one", reg, err)
	}
	testExchangePhaseIs(t, sess, reg.Lin, mqttExchangePublish)
	return sub, subr, sess, pi, reg.Lin
}

// testPubRelReady drives a register-backed QoS 2 delivery to the state PUBCOMP answers: the client
// PUBREC'd, the PUBREL was written, and the slot stands at pubrel_ready with no action live.
func testPubRelReady(t *testing.T, o *Options, s *Server, clientID string) (net.Conn, *mqttReader,
	*mqttSession, *client, uint16, string, mqttInflightSlotRef) {
	t.Helper()
	sub, subr, sess, pi, nonce := testSharedQoS2Delivered(t, o, s, clientID)
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testExchangePhaseIs(t, sess, nonce, mqttExchangePubRecObserved)
	ref := testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, false)
	sess.mu.Lock()
	c := sess.c
	sess.mu.Unlock()
	return sub, subr, sess, c, pi, nonce, ref
}

// testSlotSubject is the session's in-flight subject for pi.
func testSlotSubject(sess *mqttSession, pi uint16) string {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return mqttInflightSubject(getHash(sess.id), sess.gen, pi)
}

// testSlotRefAt waits for the slot to stand at want (with a live token or not) and returns a
// reference captured from it.
func testSlotRefAt(t *testing.T, sess *mqttSession, pi uint16, want mqttInflightState, token bool) mqttInflightSlotRef {
	t.Helper()
	subj := testSlotSubject(sess, pi)
	var ref *mqttInflightSlotRef
	checkFor(t, 3*time.Second, 10*time.Millisecond, func() error {
		cur, smsg, err := sess.asm.loadInflightRecord(subj)
		if err != nil || cur == nil || smsg == nil {
			return fmt.Errorf("the slot does not load: %+v (%v)", cur, err)
		}
		if cur.State != want || (cur.ActionToken != _EMPTY_) != token {
			return fmt.Errorf("the slot stands at %q with token %q, want %q (token=%v)",
				cur.State, cur.ActionToken, want, token)
		}
		ref = mqttSlotRefFromRecord(subj, smsg.Sequence, cur)
		if ref == nil {
			return fmt.Errorf("no reference from the slot")
		}
		return nil
	})
	return *ref
}

// testSlotGone waits for the slot to be deleted.
func testSlotGone(t *testing.T, sess *mqttSession, pi uint16, within time.Duration) {
	t.Helper()
	subj := testSlotSubject(sess, pi)
	checkFor(t, within, 10*time.Millisecond, func() error {
		cur, smsg, err := sess.asm.loadInflightRecord(subj)
		if err != nil {
			return err
		}
		if smsg != nil {
			return fmt.Errorf("the slot still stands: %+v", cur)
		}
		return nil
	})
}

// testVerdict is what recovery would conclude about the exchange.
func testVerdict(sess *mqttSession, nonce string) mqttDutyVerdict {
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	return sess.jsa.classifyOutstandingDuty(sess.id, sess.asm.sessStreamEpoch, gen,
		&mqttDutyEntry{Kind: mqttDutyExchange, Ref: nonce})
}

// testPubCompSeams records what the completion worker did: its attempts, detaches and enrolments.
type testPubCompSeams struct {
	mu       sync.Mutex
	attempts int
	detached int
	enrolled int
	created  int
}

func testObservePubComp(t *testing.T, sess *mqttSession) *testPubCompSeams {
	t.Helper()
	o := &testPubCompSeams{}
	count := func(n *int) {
		o.mu.Lock()
		*n++
		o.mu.Unlock()
	}
	asm := sess.asm
	asm.mu.Lock()
	asm.testPubCompAttempt = func(*mqttPubCompOwed, bool) { count(&o.attempts) }
	asm.testPubCompDetached = func(uint16) { count(&o.detached) }
	asm.testPubCompEnrolled = func(_ uint16, created bool) {
		count(&o.enrolled)
		if created {
			count(&o.created)
		}
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testPubCompAttempt, asm.testPubCompDetached, asm.testPubCompEnrolled = nil, nil, nil
		asm.mu.Unlock()
	})
	return o
}

func (o *testPubCompSeams) counts() (attempts, detached, enrolled, created int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.attempts, o.detached, o.enrolled, o.created
}

// testSetAckAdvance installs the acknowledgement-advance seam for the test's life.
func testSetAckAdvance(t *testing.T, sess *mqttSession,
	hook func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)) {
	t.Helper()
	asm := sess.asm
	asm.mu.Lock()
	asm.testAckAdvance = hook
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testAckAdvance = nil
		asm.mu.Unlock()
	})
}

// testIsPubCompAdvance says whether an ack-advance request is THIS exchange's PUBCOMP.
func testIsPubCompAdvance(req *mqttAdvanceExchangeAckRequest, nonce string) bool {
	return req.Nonce == nonce &&
		(req.To == mqttExchangeTerminal || req.To == mqttExchangeTerminalPendingDrain) &&
		req.Register != nil && req.Register.State == mqttInflightPubRelReady
}

// T1. The client's PUBCOMP ends the exchange durably: the exchange reaches Terminal, the
// verdict is neither "release owed" nor "drain owed", the slot is disposed, and the identifier is
// free for the next delivery.
//
// Mutation M1: PUBCOMP's exchange arm back to a CAS of the slot alone -> the exchange stays at
// PUBREC-observed and the verdict is release owed. M10: the destination-only arrow map -> the
// PUBCOMP member becomes publish_terminal and is refused.
func TestOrdinaryPubCompEndsTheExchange(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr, sess, _, pi, nonce, ref := testPubRelReady(t, o, s, "f105-pubcomp-ends")
	seams := testObservePubComp(t, sess)
	ready, _, err := sess.asm.loadInflightRecord(ref.name.subject)
	if err != nil || ready == nil || ready.RelSubj == _EMPTY_ {
		t.Fatalf("the slot names no canonical PUBREL: %+v (%v)", ready, err)
	}

	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)

	testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
	if v := testVerdict(sess, nonce); v.Disposition != mqttDutyMayResolve {
		t.Fatalf("a completed exchange reads as %+v, want a durable ending (neither release nor drain owed)", v)
	}
	testSlotGone(t, sess, pi, time.Second)
	checkFor(t, time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if n := sess.receiveMaxOccupancyLocked(); n != 0 || len(sess.pendingPubRel) != 0 {
			return fmt.Errorf("capacity %d and %d pending PUBRELs remain after the PUBCOMP", n, len(sess.pendingPubRel))
		}
		return nil
	})
	if _, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, ready.RelSubj); err == nil || isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("the completed exchange's canonical PUBREL reads as %v, want it gone", err)
	}
	if attempts, _, enrolled, _ := seams.counts(); attempts != 0 || enrolled != 0 {
		t.Fatalf("an inline completion enrolled %d workers and made %d worker attempts, want none", enrolled, attempts)
	}
}

// T2. A PUBCOMP arriving while this broker's PUBREL action is still live ends the exchange
// PENDING-DRAIN, keeps the token, custody and transmission on the terminal slot, and the
// holder's own drain then completes both records INLINE.
//
// Mutation M2: OutstandingOutput hard-wired false -> the boundary refuses Terminal over a live
// token and no pending-drain is recorded. M4: the drain completion writes the slot alone -> the
// exchange stays pending-drain.
func TestPubCompOverALivePubRelActionPendsItsDrain(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-pubcomp-pending")
	seams := testObservePubComp(t, sess)

	act := sess.testAcquirePubRel(c, ref)
	if act == nil {
		t.Fatalf("the PUBREL action was not acquired")
	}
	live := testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, true)
	before, _, _ := sess.asm.loadInflightRecord(live.name.subject)

	res := sess.mqttTerminalizeOnPubComp(live)
	if !res.recorded || res.outcome != mqttTerminalHeldByAction || res.heldToken != act.token {
		t.Fatalf("PUBCOMP over a live action concluded %+v, want recorded HeldByAction naming token %q", res, act.token)
	}
	testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminalPendingDrain)
	after, _, _ := sess.asm.loadInflightRecord(live.name.subject)
	if after == nil || after.State != mqttInflightPubRelTerminal || after.ActionToken != before.ActionToken ||
		after.ActionClaim != before.ActionClaim || after.ActionClaimSeq != before.ActionClaimSeq || after.Acq != before.Acq {
		t.Fatalf("the PUBCOMP'd slot is %+v, want pubrel_terminal carrying the SAME action (%+v)", after, before)
	}
	if v := testVerdict(sess, nonce); v.Disposition != mqttDutyOwesWork || v.Work != mqttDutyWorkDrain {
		t.Fatalf("a pending-drain completion reads as %+v, want the drain owed", v)
	}

	start := time.Now()
	sess.startActionDrain(c, act)
	testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
	testSlotGone(t, sess, pi, mqttActionReconcileDelay/2)
	if time.Since(start) >= mqttActionReconcileDelay {
		t.Fatalf("the drain's cleanup waited for a reconcile timer rather than running inline")
	}
	if _, _, enrolled, _ := seams.counts(); enrolled != 0 {
		t.Fatalf("the inline drain completion enrolled %d cleanup workers, want 0", enrolled)
	}
	if v := testVerdict(sess, nonce); v.Disposition != mqttDutyMayResolve {
		t.Fatalf("the drained exchange reads as %+v, want a durable ending", v)
	}
}

// T2b. The drain's finalize needs the SLOT's sequence (the op returns the authority's), and an
// unsettled finalize goes to the completion worker even with a delivered entry standing.
//
// Mutation M16: the drain hands mqttOpOutcome.Seq to finalize -> (a)'s freshness fence refuses
// and no inline delete happens. M17: the drain's indeterminate finalize gets
// no worker -> (c) never retries over the delivered entry.
func TestDrainCompletionFinalizesFromTheSlotSequence(t *testing.T) {
	for _, tc := range []struct {
		name string
		// failReads is how many reads of the slot, after the drain's batch, fail.
		failPostBatchRead bool
		failDisposal      bool
	}{
		{name: "inline"},
		{name: "post-batch read fails", failPostBatchRead: true},
		{name: "finalize fails after a good read", failDisposal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := testMQTTDefaultOptions()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-drain-seq-"+strings.ReplaceAll(tc.name, " ", "-"))
			seams := testObservePubComp(t, sess)
			act := sess.testAcquirePubRel(c, ref)
			if act == nil {
				t.Fatalf("the PUBREL action was not acquired")
			}
			live := testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, true)
			if res := sess.mqttTerminalizeOnPubComp(live); !res.recorded || res.outcome != mqttTerminalHeldByAction {
				t.Fatalf("PUBCOMP over a live action concluded %+v", res)
			}
			// A DELIVERED entry stands for the identifier, as the PUBREL already sent left it.
			sess.mu.Lock()
			delivered := sess.pendingPubRel[pi]
			sess.mu.Unlock()
			if delivered == nil || delivered.kind != mqttPendingRetained {
				t.Fatalf("fixture: no delivered PUBREL entry stands on %d: %+v", pi, delivered)
			}

			var armed atomic.Bool
			var failed, refused atomic.Int32
			asm := sess.asm
			asm.mu.Lock()
			asm.testDrainComplete = func(req *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				out, err := write()
				armed.Store(err == nil)
				return out, err
			}
			asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
				if tc.failPostBatchRead && armed.Load() && failed.Add(1) == 1 {
					return nil, nil, errors.New("test: the post-batch read fails")
				}
				return asm.jsa.loadInflightRecord(subject)
			}
			asm.testInflightDelete = func(seq uint64) error {
				// The whole of the first finalize's delete is refused, its attempts included, so that
				// finalize is Indeterminate after a good slot read.
				if tc.failDisposal && refused.Add(1) <= mqttInflightStoreAttempts {
					return errors.New("test: the register delete is refused")
				}
				return asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
			}
			asm.mu.Unlock()
			t.Cleanup(func() {
				asm.mu.Lock()
				asm.testDrainComplete, asm.testInflightLoad, asm.testInflightDelete = nil, nil, nil
				asm.mu.Unlock()
			})

			sess.startActionDrain(c, act)
			testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
			if !tc.failPostBatchRead && !tc.failDisposal {
				testSlotGone(t, sess, pi, mqttActionReconcileDelay/2)
				if _, _, enrolled, _ := seams.counts(); enrolled != 0 {
					t.Fatalf("an inline drain completion enrolled %d workers", enrolled)
				}
				return
			}
			if _, _, enrolled, _ := seams.counts(); enrolled != 1 {
				t.Fatalf("the unsettled drain cleanup enrolled %d completion workers, want 1", enrolled)
			}
			testSlotGone(t, sess, pi, 3*mqttActionReconcileDelay)
		})
	}
}

// T3. PUBCOMP and the PUBREL drain in every commit order end the exchange at Terminal.
func TestPubCompAndTheDrainInEveryOrder(t *testing.T) {
	t.Run("the drain commits first", func(t *testing.T) {
		t.Parallel()
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-order-drain-first")
		act := sess.testAcquirePubRel(c, ref)
		if act == nil {
			t.Fatalf("the PUBREL action was not acquired")
		}
		live := testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, true)
		var calls atomic.Int32
		var firstRefused atomic.Bool
		testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			if !testIsPubCompAdvance(req, nonce) {
				return write()
			}
			if calls.Add(1) == 1 {
				if req.To != mqttExchangeTerminalPendingDrain {
					t.Errorf("the first PUBCOMP attempt derived phase %d over a live token", req.To)
				}
				// THE DRAIN LANDS FIRST, between PUBCOMP's read and its commit.
				sess.startActionDrain(c, act)
				out, err := write()
				firstRefused.Store(err != nil)
				return out, err
			}
			if req.To != mqttExchangeTerminal {
				t.Errorf("after the drain, PUBCOMP derived phase %d, want Terminal", req.To)
			}
			return write()
		})
		res := sess.mqttTerminalizeOnPubComp(live)
		if !firstRefused.Load() || calls.Load() < 2 {
			t.Fatalf("the forced order did not happen (first refused=%v, attempts=%d)", firstRefused.Load(), calls.Load())
		}
		if !res.recorded {
			t.Fatalf("PUBCOMP after the drain is unrecorded: %+v", res)
		}
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
		testSlotGone(t, sess, pi, time.Second)
	})

	t.Run("PUBCOMP commits while the drain holds a stale read", func(t *testing.T) {
		t.Parallel()
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-order-pubcomp-first")
		act := sess.testAcquirePubRel(c, ref)
		if act == nil {
			t.Fatalf("the PUBREL action was not acquired")
		}
		live := testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, true)
		var pubcompRan, drainRefused, paired atomic.Bool
		asm := sess.asm
		asm.mu.Lock()
		asm.testInflightStore = func(subject string, expectSeq uint64, r *mqttInflightRecord) (uint64, error) {
			if subject == live.name.subject && r.State == mqttInflightPubRelReady && r.ActionToken == _EMPTY_ &&
				pubcompRan.CompareAndSwap(false, true) {
				// The drain read pubrel_ready and is about to clear its token there: PUBCOMP
				// commits first.
				if res := sess.mqttTerminalizeOnPubComp(live); !res.recorded || res.outcome != mqttTerminalHeldByAction {
					t.Errorf("the interleaved PUBCOMP concluded %+v", res)
				}
				seq, err := asm.jsa.storeInflightCAS(subject, expectSeq, r)
				drainRefused.Store(err != nil)
				return seq, err
			}
			return asm.jsa.storeInflightCAS(subject, expectSeq, r)
		}
		asm.testDrainComplete = func(req *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			paired.Store(true)
			return write()
		}
		asm.mu.Unlock()
		t.Cleanup(func() {
			asm.mu.Lock()
			asm.testInflightStore, asm.testDrainComplete = nil, nil
			asm.mu.Unlock()
		})

		sess.startActionDrain(c, act)
		if !pubcompRan.Load() || !drainRefused.Load() || !paired.Load() {
			t.Fatalf("the forced order did not happen (pubcomp=%v stale drain refused=%v paired drain=%v)",
				pubcompRan.Load(), drainRefused.Load(), paired.Load())
		}
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
		testSlotGone(t, sess, pi, time.Second)
	})
}

// T3b. An acquisition racing PUBCOMP, in both commit orders.
func TestPubRelAcquisitionAgainstPubComp(t *testing.T) {
	t.Run("the acquisition commits first", func(t *testing.T) {
		t.Parallel()
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-acq-first")
		var act *mqttSendAction
		var calls atomic.Int32
		var firstRefused atomic.Bool
		testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			if !testIsPubCompAdvance(req, nonce) {
				return write()
			}
			if calls.Add(1) == 1 {
				act = sess.testAcquirePubRel(c, ref)
				out, err := write()
				firstRefused.Store(err != nil)
				return out, err
			}
			return write()
		})
		res := sess.mqttTerminalizeOnPubComp(ref)
		if act == nil || !firstRefused.Load() {
			t.Fatalf("the forced order did not happen (acquired=%v, first refused=%v)", act != nil, firstRefused.Load())
		}
		if !res.recorded || res.outcome != mqttTerminalHeldByAction || res.heldToken != act.token {
			t.Fatalf("PUBCOMP after the acquisition concluded %+v, want pending-drain over the new token", res)
		}
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminalPendingDrain)
		sess.startActionDrain(c, act)
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
		testSlotGone(t, sess, pi, time.Second)
	})

	t.Run("PUBCOMP commits first", func(t *testing.T) {
		t.Parallel()
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		_, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, "f105-pubcomp-before-acq")
		var pubcompRan, acqRefused atomic.Bool
		asm := sess.asm
		// THE ORDINARY ACQUISITION IS AN AUTHORITY BATCH (issue #107 row 2), so the PUBCOMP is forced in
		// between that batch's composition and its send: the batch was composed against the
		// pre-PUBCOMP register and must be refused once the PUBCOMP has landed.
		hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind == mqttTransitionAcquireAction && pubcompRan.CompareAndSwap(false, true) {
				if res := sess.mqttTerminalizeOnPubComp(ref); !res.recorded {
					t.Errorf("the interleaved PUBCOMP is unrecorded: %+v", res)
				}
				seq, err := send()
				acqRefused.Store(err != nil)
				return seq, err
			}
			return send()
		}
		asm.jsa.testTransitionCommit.Store(&hook)
		t.Cleanup(func() { asm.jsa.testTransitionCommit.Store(nil) })
		if act := sess.testAcquirePubRel(c, ref); act != nil {
			t.Fatalf("a PUBREL action was acquired over a completed exchange")
		}
		if !pubcompRan.Load() || !acqRefused.Load() {
			t.Fatalf("the forced order did not happen (pubcomp=%v acquisition refused=%v)", pubcompRan.Load(), acqRefused.Load())
		}
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
		testSlotGone(t, sess, pi, time.Second)
		sess.mu.Lock()
		h := sess.sendsInFlight[pi]
		liveHolder := h != nil && h.action != nil && !h.action.drained
		sess.mu.Unlock()
		if liveHolder {
			t.Fatalf("the refused acquisition left a live local holder")
		}
	})
}

// T3c. Two completers of one exchange: exactly one transition lands, the other re-reads the
// terminal slot and reports the completion recorded.
func TestTwoCompletersOfOneExchange(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	_, _, sess, _, pi, nonce, ref := testPubRelReady(t, o, s, "f105-two-completers")
	var calls, landed atomic.Int32
	var nested atomic.Bool
	testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if !testIsPubCompAdvance(req, nonce) {
			return write()
		}
		if calls.Add(1) == 1 {
			// THE SECOND COMPLETER runs to completion between the first one's read and commit.
			nested.Store(true)
			if res := sess.mqttTerminalizeOnPubComp(ref); !res.recorded {
				t.Errorf("the second completer is unrecorded: %+v", res)
			}
		}
		out, err := write()
		if err == nil {
			landed.Add(1)
		}
		return out, err
	})
	res := sess.mqttTerminalizeOnPubComp(ref)
	if !nested.Load() {
		t.Fatalf("the second completer never ran")
	}
	if !res.recorded {
		t.Fatalf("the first completer, having lost, is unrecorded: %+v", res)
	}
	if n := landed.Load(); n != 1 {
		t.Fatalf("%d PUBCOMP transitions landed for one exchange, want exactly 1", n)
	}
	testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
	testSlotGone(t, sess, pi, time.Second)
}

// T4. A lost response — on the first attempt, or on the final one — is resolved INLINE; the
// foreground budget completes inline when only its last attempt lands.
//
// Mutation M12: the exhaustion re-read deleted -> "final attempt lost" enrols a worker. M9: a
// single attempt -> "last attempt lands" is unrecorded inline and enrols a worker.
func TestPubCompResolvesALostResponseInline(t *testing.T) {
	refusals := func(n int) []string {
		plan := make([]string, n)
		for i := range plan {
			plan[i] = "refuse"
		}
		return plan
	}
	for _, tc := range []struct {
		name string
		// plan per attempt: "refuse" (no write), "lost" (write, then report an error), "ok".
		plan []string
	}{
		{"first attempt lost", []string{"lost"}},
		{"final attempt lost", append(refusals(mqttForegroundAcquireAttempts-1), "lost")},
		{"last attempt lands", append(refusals(mqttForegroundAcquireAttempts-1), "ok")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := testMQTTDefaultOptions()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			_, _, sess, _, pi, nonce, ref := testPubRelReady(t, o, s, "f105-lost-"+strings.ReplaceAll(tc.name, " ", "-"))
			seams := testObservePubComp(t, sess)
			var calls atomic.Int32
			testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if !testIsPubCompAdvance(req, nonce) {
					return write()
				}
				n := int(calls.Add(1))
				step := "ok"
				if n <= len(tc.plan) {
					step = tc.plan[n-1]
				}
				switch step {
				case "refuse":
					return mqttOpOutcome{}, errors.New("test: refused without writing")
				case "lost":
					if _, err := write(); err != nil {
						t.Errorf("the write behind the lost response failed: %v", err)
					}
					return mqttOpOutcome{}, errors.New("test: response lost")
				}
				return write()
			})
			res := sess.mqttTerminalizeOnPubComp(ref)
			if int(calls.Load()) != len(tc.plan) {
				t.Fatalf("PUBCOMP made %d attempts, want %d", calls.Load(), len(tc.plan))
			}
			if !res.recorded {
				t.Fatalf("the completion is unrecorded inline: %+v", res)
			}
			if _, _, enrolled, _ := seams.counts(); enrolled != 0 {
				t.Fatalf("an inline completion enrolled %d workers", enrolled)
			}
			testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
			testSlotGone(t, sess, pi, time.Second)
		})
	}
}

// T8. The retired PUBREL-owed phase value is refused, never read as PUBREC-observed.
//
// Mutation M7: re-admit 3 to mqttValidExchangePhase and the raw record decodes.
func TestRetiredPubRelOwedPhaseIsRefused(t *testing.T) {
	x := &mqttOutboundExchange{
		ID: "c", Epoch: "e", Gen: "g1", Nonce: "n1", PI: 7, QoS: 2,
		Phase: mqttExchangePubRecObserved, AdmitTxn: "t1", Tenure: "ten1",
	}
	good, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if _, derr := mqttDecodeOutboundExchange(good, "c", "e", "g1", "n1"); derr != nil {
		t.Skipf("the fixture exchange is not otherwise valid, so the refusal below would prove nothing: %v", derr)
	}
	x.Phase = mqttExchangePhase(3)
	bad, _ := json.Marshal(x)
	if _, derr := mqttDecodeOutboundExchange(bad, "c", "e", "g1", "n1"); derr == nil {
		t.Fatalf("a persisted exchange at the retired phase 3 decoded")
	}
	if mqttValidExchangePhase(mqttExchangePhase(3)) {
		t.Fatalf("the retired phase 3 is a valid phase")
	}
	if err := mqttActionPermittedAtPhase(2, mqttExchangePhase(3), mqttActionPubRel); err == nil {
		t.Fatalf("the retired phase 3 permits a release")
	}
}
