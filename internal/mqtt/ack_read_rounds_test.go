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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The read rounds of a PUBREC and a PUBCOMP (ackAttemptReads, phaseSlotToPubRelReady,
// terminalCleanupReads): what is read together, and that no answer of a round is taken for more than
// it proves. Real store; the register seam stays nil, because a hooked register read would bypass the
// round under test.

// testAckRound is one ordinary QoS 2 exchange about to be answered by the packet under test.
type testAckRound struct {
	e       *testInflightEnv
	pubComp bool
	pi      uint16
	ref     mqttInflightSlotRef
	lin     string
	// The records an attempt is composed from.
	reg, xch, auth string

	mu       sync.Mutex
	attempts []testAckAttempt
	// at, when set, runs inside attempt n (1-based), after the attempt's reads and around its op.
	at func(n int, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)
	// between, when set, runs in the place of the n-th contention wait.
	between func(n int)
	waits   int
}

type testAckAttempt struct {
	sent bool
	err  error
}

var testAckRoundPackets = []string{"PUBREC", "PUBCOMP"}

func testNewAckRound(t *testing.T, packet, id string) *testAckRound {
	t.Helper()
	r := &testAckRound{e: testNewInflightEnv(t, id), pubComp: packet == "PUBCOMP"}
	e := r.e
	testReadyForRealPubRelDelivery(t, e)
	testWireInflightEnv(t, e)
	if r.pubComp {
		r.pi = testSeedRealPubRelReady(t, e).pi
	} else {
		r.pi = e.trackAdmitted(t, testRealPubRelSrcDur, testRealPubRelSrcSeq, 2)
	}
	e.sess.mu.Lock()
	gen := e.sess.gen
	e.sess.mu.Unlock()
	idHash := getHash(e.sess.id)
	r.reg = mqttInflightSubject(idHash, gen, r.pi)
	r.auth = mqttOutboundAuthoritySubject(idHash)
	r.rebind(t)
	// Every advance hints the custody dispatcher, whose reads of the same records are not the
	// packet's.
	testHoldCustodyDispatcher(t, e.sess)
	e.asm.mu.Lock()
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.Nonce != r.lin {
			return write()
		}
		r.mu.Lock()
		n, at := len(r.attempts)+1, r.at
		r.attempts = append(r.attempts, testAckAttempt{})
		r.mu.Unlock()
		op := write
		if at != nil {
			op = func() (mqttOpOutcome, error) { return at(n, write) }
		}
		out, err := op()
		r.mu.Lock()
		r.attempts[n-1] = testAckAttempt{sent: out.Sent, err: err}
		r.mu.Unlock()
		return out, err
	}
	e.asm.testAuthorityContentionWait = func(time.Duration) {
		r.mu.Lock()
		r.waits++
		n, f := r.waits, r.between
		r.mu.Unlock()
		if f != nil {
			f(n)
		}
	}
	e.asm.mu.Unlock()
	return r
}

// rebind takes the slot and the exchange as they stand.
func (r *testAckRound) rebind(t *testing.T) {
	t.Helper()
	cur, smsg, err := r.e.asm.jsa.loadInflightRecord(r.reg)
	if err != nil || cur == nil {
		t.Fatalf("fixture: the slot: %+v %v", cur, err)
	}
	ref := mqttSlotRefFromRecord(r.reg, smsg.Sequence, cur)
	if ref == nil {
		t.Fatalf("fixture: no reference for %+v", cur)
	}
	r.ref, r.lin = *ref, cur.Lin
	r.xch = mqttExchangeSubject(getHash(r.e.sess.id), ref.name.gen, cur.Lin)
}

// answer runs the packet: the whole PUBREC handler, or PUBCOMP's durable half.
func (r *testAckRound) answer() error {
	if !r.pubComp {
		return r.e.c.mqttProcessPublishReceived(r.pi, true, mqttReasonSuccess)
	}
	if res := r.e.sess.mqttTerminalizeOnPubComp(r.ref); !res.recorded || res.outcome != mqttTerminalDone {
		return fmt.Errorf("PUBCOMP ended %+v", res)
	}
	return nil
}

func (r *testAckRound) state(t *testing.T) (*mqttInflightRecord, mqttExchangePhase) {
	t.Helper()
	cur, _, err := r.e.asm.jsa.loadInflightRecord(r.reg)
	if err != nil {
		t.Fatalf("reading the slot: %v", err)
	}
	x, _, err := r.e.asm.jsa.loadOutboundExchange(r.e.sess.id, r.e.asm.sessStreamEpoch, r.ref.name.gen, r.lin)
	if err != nil {
		t.Fatalf("reading the exchange: %v", err)
	}
	return cur, x.Phase
}

// landed requires the packet's whole durable effect, after exactly `attempts` attempts and one
// contention wait before each re-attempt that had reached its commit.
func (r *testAckRound) landed(t *testing.T, err error, attempts, waits int) {
	t.Helper()
	if err != nil {
		t.Fatalf("the packet was not completed: %v (attempts %+v)", err, r.attempts)
	}
	r.mu.Lock()
	got, waited := append([]testAckAttempt(nil), r.attempts...), r.waits
	r.mu.Unlock()
	if len(got) != attempts || waited != waits {
		t.Fatalf("%d attempt(s) and %d wait(s), want %d and %d: %+v", len(got), waited, attempts, waits, got)
	}
	for i, a := range got {
		if (a.err == nil) != (i == len(got)-1) {
			t.Fatalf("attempt %d of %d ended %v", i+1, len(got), a.err)
		}
	}
	cur, phase := r.state(t)
	if r.pubComp {
		if cur != nil || phase != mqttExchangeTerminal {
			t.Fatalf("after the PUBCOMP the slot is %+v and the exchange at phase %d", cur, phase)
		}
		return
	}
	if cur == nil || cur.State != mqttInflightPubRelReady || phase != mqttExchangePubRecObserved {
		t.Fatalf("after the PUBREC the slot is %+v and the exchange at phase %d", cur, phase)
	}
}

// move rewrites subject's record as it stands: its sequence moves, its content does not.
func (r *testAckRound) move(t *testing.T, subject string) {
	jsa := &r.e.asm.jsa
	cur, err := jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err == nil {
		_, err = jsa.storeMsg(subject, 0, cur.Data)
	}
	if err != nil {
		t.Errorf("moving %q: %v", subject, err)
	}
}

func (r *testAckRound) isComposed(target string) bool {
	return target == r.reg || target == r.xch || target == r.auth
}

// firstRound runs the packet with the replies of its first round held until all three requests were
// sent, and delivers them through shape.
func (r *testAckRound) firstRound(t *testing.T, o *testJSAObserver, shape func(target string, reply *mqttJSAResponse)) (done chan error) {
	t.Helper()
	h := o.hold(r.isComposed)
	m := o.mark()
	done = make(chan error, 1)
	go func() { done <- r.answer() }()
	ok := o.waitSends(m, 3, r.isComposed, 10*time.Second)
	sent := o.sentSubjects(m, r.isComposed)
	// A reply that arrives after the release would pass shape by.
	ok = ok && h.waitParked(3, 10*time.Second)
	o.release(h, func(reply *mqttJSAResponse) {
		if shape != nil {
			shape(o.subjectOf(reply.reply), reply)
		}
	})
	if !ok {
		err := <-done
		t.Fatalf("while its replies were held the attempt sent only %v: its reads wait for each other (the packet ended %v)", sent, err)
	}
	return done
}

// requests lists the packet's reads (or writes) of the slot, the exchange and the authority between
// two marks, and before its source's settlement, whose own work is not part of any round.
func (r *testAckRound) requests(o *testJSAObserver, from, to int, writes bool) (out []string) {
	for _, ev := range o.since(from)[:to-from] {
		if ev.Kind != mqttJSARequestSent || ev.Reply == _EMPTY_ {
			continue
		}
		if strings.HasPrefix(ev.Subject, jsAckPre) {
			break
		}
		o.mu.Lock()
		stored := o.api[ev.Reply] == ev.Subject
		o.mu.Unlock()
		if r.isComposed(ev.Subject) && stored == writes {
			out = append(out, ev.Subject)
		}
	}
	return out
}

func testCount(targets []string, want string) int {
	n := 0
	for _, s := range targets {
		if s == want {
			n++
		}
	}
	return n
}

// WHAT IS READ TOGETHER, and how often anything is read. An attempt's slot, exchange and authority are
// all requested before the first reply; so are the PUBREC handoff's canonical record and slot, and the
// PUBCOMP cleanup's source consumer and first walk read. The slot counts are the whole of each
// packet's slot reads: the round, the boundary's prefetch and its second read before the write; the
// handoff after a PUBREC; and after a PUBCOMP the read the cleanup judges, its freshness fence, the
// reap door's own and the absence proof.
//
// Mutations: a round's requests sent one after another; PUBREC's refresh or PUBCOMP's second slot read
// restored.
func TestPubRecAndPubCompReadTogether(t *testing.T) {
	for _, packet := range testAckRoundPackets {
		t.Run(packet, func(t *testing.T) {
			r := testNewAckRound(t, packet, "ack-together-"+packet)
			jsa := r.e.sess.jsa
			r.e.sess.mu.Lock()
			pubRel := r.e.sess.pubRelSubject
			r.e.sess.mu.Unlock()
			out, err := jsa.lookupStream(mqttOutStreamName)
			if err != nil {
				t.Fatal(err)
			}
			second := []string{fmt.Sprintf("seq:%d", out.State.LastSeq+1), r.reg}
			after := 1
			if r.pubComp {
				second = []string{fmt.Sprintf(JSApiConsumerInfoT, mqttStreamName, testRealPubRelSrcDur), testJSAWalkTarget + pubRel}
				after = 4
			}
			isSecond := func(target string) bool { return target == second[0] || target == second[1] }

			o := testObserveJSA(t, jsa)
			begin := o.mark()
			var h2 *mqttJSAReplyHold
			committed := make(chan int, 1)
			r.at = func(_ int, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				res, werr := write()
				h2 = o.hold(isSecond)
				committed <- o.mark()
				return res, werr
			}
			done := r.firstRound(t, o, nil)
			var m int
			select {
			case m = <-committed:
			case err := <-done:
				t.Fatalf("the packet ended without an attempt: %v", err)
			}
			ok := o.waitSends(m, 2, isSecond, 10*time.Second)
			sent := o.sentSubjects(m, isSecond)
			o.release(h2, nil)
			err = <-done
			if !ok || testCount(sent, second[0]) != 1 || testCount(sent, second[1]) != 1 {
				t.Fatalf("while the replies after the write were held the packet sent %v, want %v together", sent, second)
			}
			before, rest := r.requests(o, begin, m, false), r.requests(o, m, o.mark(), false)
			r.landed(t, err, 1, 0)
			if n := []int{testCount(before, r.reg), testCount(before, r.xch), testCount(before, r.auth)}; n[0] != 3 || n[1] != 2 || n[2] != 1 {
				t.Errorf("up to the write the slot, exchange and authority were read %v times, want [3 2 1]", n)
			}
			if n := testCount(rest, r.reg); n != after {
				t.Errorf("after the write the slot was read %d times, want %d", n, after)
			}
		})
	}
}

// EVERY ATTEMPT TAKES ITS OWN ROUND, after its contention wait. A writer that moves the slot between an
// attempt's round and its batch defeats that attempt, and the next one requests all three records
// again and lands; so it does when the exchange moved with the slot, which an answer kept from the
// first round could never overcome. A write during the wait is seen by the attempt that follows it.
//
// Mutations: the round taken once above the loop (slot: attempt 2 does not request the exchange;
// slot-and-exchange: never lands); the round taken before the wait (wait: a third attempt).
func TestAckReattemptTakesAFreshRound(t *testing.T) {
	for _, packet := range testAckRoundPackets {
		for _, what := range []string{"slot", "slot-and-exchange", "wait"} {
			t.Run(packet+"/"+what, func(t *testing.T) {
				r := testNewAckRound(t, packet, "ack-fresh-"+packet+"-"+what)
				o := testObserveJSA(t, r.e.sess.jsa)
				var lost, retried int
				r.at = func(n int, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
					if n != 1 {
						if n == 2 {
							retried = o.mark()
						}
						return write()
					}
					if what == "wait" {
						lost = o.mark()
						return mqttOpOutcome{Sent: true}, errors.New("test: the attempt lost its CAS")
					}
					r.move(t, r.reg)
					if what == "slot-and-exchange" {
						r.move(t, r.xch)
					}
					res, err := write()
					lost = o.mark()
					return res, err
				}
				if what == "wait" {
					r.between = func(n int) {
						if n == 1 {
							r.move(t, r.reg)
							lost = o.mark()
						}
					}
				}
				r.landed(t, r.answer(), 2, 1)
				sent := r.requests(o, lost, retried, false)
				for _, s := range []string{r.reg, r.xch, r.auth} {
					if testCount(sent, s) != 1 {
						t.Errorf("the second attempt requested %q %d time(s) before its op, want 1: %v", s, testCount(sent, s), sent)
					}
				}
			})
		}
	}
}

// A MISSING REPLY PROVES NOTHING, and what follows it decides. Without the slot's, a PUBCOMP is not
// recorded (an absent slot would be: "already gone") and a PUBREC is decided by its resolving read.
// Without the exchange's the gate reads it from the store and the first attempt lands; without the
// authority's the attempt ends before its batch and the next one lands.
//
// Mutation: an unanswered read answered as "no message found" reports the PUBCOMP done.
func TestAckRoundMissingReplyIsNoAbsence(t *testing.T) {
	for _, packet := range testAckRoundPackets {
		for _, what := range []string{"slot", "exchange", "authority"} {
			t.Run(packet+"/"+what, func(t *testing.T) {
				r := testNewAckRound(t, packet, "ack-missing-"+packet+"-"+what)
				lost := map[string]string{"slot": r.reg, "exchange": r.xch, "authority": r.auth}[what]
				o := testObserveJSA(t, r.e.sess.jsa)
				err := <-r.firstRound(t, o, func(target string, reply *mqttJSAResponse) {
					if target == lost {
						reply.value = nil // no reply was decoded: what the round knows of a lost one
					}
				})
				switch {
				case what == "exchange":
					r.landed(t, err, 1, 0)
				case what == "authority" && r.pubComp:
					r.landed(t, err, 2, 0) // nothing was sent, so nothing contended
				case what == "authority":
					r.landed(t, err, 2, 1)
				case r.pubComp:
					if cur, phase := r.state(t); err == nil || cur == nil || cur.State != mqttInflightPubRelReady || phase != mqttExchangePubRecObserved {
						t.Fatalf("a PUBCOMP whose slot read got no reply ended %v with the slot %+v, exchange phase %d", err, cur, phase)
					}
				default:
					if cur, _ := r.state(t); !errors.Is(err, errMQTTPubRelIntentNotRecorded) || cur == nil || cur.State != mqttInflightPublish {
						t.Fatalf("the PUBREC was answered %v with the slot %+v, want the resolving read's NotRecorded", err, cur)
					}
				}
			})
		}
	}
}

// SUSTAINED UNCERTAINTY STAYS UNCERTAIN: no reply to any read of the slot. The PUBCOMP is
// indeterminate and unrecorded, the PUBREC unresolved: nothing stored, nothing rolled back.
func TestAckRoundUnreadableSlotStaysUnresolved(t *testing.T) {
	for _, packet := range testAckRoundPackets {
		t.Run(packet, func(t *testing.T) {
			t.Parallel()
			r := testNewAckRound(t, packet, "ack-unreadable-"+packet)
			var dropped atomic.Int32
			drop := func(_ string, body []byte) bool {
				var req JSApiMsgGetRequest
				if json.Unmarshal(body, &req) != nil || req.LastFor != r.reg {
					return false
				}
				dropped.Add(1)
				return true
			}
			jsa := r.e.sess.jsa
			jsa.testDropRequest.Store(&drop)
			t.Cleanup(func() { jsa.testDropRequest.Store(nil) })
			if r.pubComp {
				if res := r.e.sess.mqttTerminalizeOnPubComp(r.ref); res.recorded || res.outcome != mqttTerminalIndeterminate {
					t.Fatalf("PUBCOMP over an unreadable slot ended %+v", res)
				}
			} else {
				ack := &mqttPending{slot: r.ref, ev: mqttPendingEvidence{gen: r.ref.name.gen, lin: r.lin}}
				if out := r.e.sess.intendPubRelSlot(r.e.c, ack); out != mqttPubRelIntentUnresolved {
					t.Fatalf("PUBREC over an unreadable slot was classified %v", out)
				}
			}
			jsa.testDropRequest.Store(nil)
			if dropped.Load() == 0 || len(r.attempts) != 0 {
				t.Fatalf("fixture: %d slot read(s) dropped, %d attempt(s)", dropped.Load(), len(r.attempts))
			}
		})
	}
}

// testOlderExchange answers a round's exchange read with the record as it stood at an earlier phase.
func testOlderExchange(t *testing.T, r *testAckRound, phase mqttExchangePhase) func(string, *mqttJSAResponse) {
	t.Helper()
	x, seq, err := r.e.asm.jsa.loadOutboundExchange(r.e.sess.id, r.e.asm.sessStreamEpoch, r.ref.name.gen, r.lin)
	if err != nil {
		t.Fatal(err)
	}
	older := *x
	older.Phase = phase
	body, err := json.Marshal(&older)
	if err != nil {
		t.Fatal(err)
	}
	return func(target string, reply *mqttJSAResponse) {
		if target == r.xch {
			reply.value = &JSApiMsgGetResponse{Message: &StoredMsg{Subject: r.xch, Sequence: seq - 1, Data: body}}
		}
	}
}

// THE ROUND'S EXCHANGE CAN BE OLDER THAN ITS SLOT, because its reads are not ordered, so it never
// decides against the packet. Absent: the gate reads the store and the op composes from that same
// answer, on the first attempt. At an earlier phase, which the gate does not compare: the builder
// refuses before anything is sent and the next round lands. Beside a slot already terminal: the
// completion is judged on the store's exchange and is recorded.
//
// Mutations: the gate's refusal final (absent: the PUBREC is rolled back); the refused round kept for
// the op (absent: a second attempt); the terminal slot judged on the round (terminal: unrecorded).
func TestAckRoundOlderExchangeNeverDecides(t *testing.T) {
	for _, packet := range testAckRoundPackets {
		t.Run("absent/"+packet, func(t *testing.T) {
			r := testNewAckRound(t, packet, "ack-older-absent-"+packet)
			o := testObserveJSA(t, r.e.sess.jsa)
			absent, aerr := r.e.sess.jsa.loadLastMsgForMulti(mqttSessStreamName, []string{r.reg + "0"})
			if aerr != nil || absent[0].Error == nil {
				t.Fatalf("fixture: an absent record was answered %+v %v", absent, aerr)
			}
			err := <-r.firstRound(t, o, func(target string, reply *mqttJSAResponse) {
				if target == r.xch {
					reply.value = absent[0]
				}
			})
			r.landed(t, err, 1, 0)
		})
	}
	t.Run("earlier-phase/PUBCOMP", func(t *testing.T) {
		r := testNewAckRound(t, "PUBCOMP", "ack-older-phase")
		o := testObserveJSA(t, r.e.sess.jsa)
		err := <-r.firstRound(t, o, testOlderExchange(t, r, mqttExchangePublish))
		r.landed(t, err, 2, 0)
		if r.attempts[0].sent {
			t.Fatal("the attempt composed from the older exchange reached its commit")
		}
	})
	t.Run("terminal/PUBCOMP", func(t *testing.T) {
		r := testNewAckRound(t, "PUBCOMP", "ack-older-terminal")
		cur, smsg, err := r.e.asm.jsa.loadInflightRecord(r.reg)
		if err != nil || cur == nil {
			t.Fatal(err)
		}
		if _, err := r.e.sess.advanceExchangeAck(r.e.sess.jsa, &mqttAdvanceExchangeAckRequest{
			ID: r.e.sess.id, Epoch: r.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-ack-advance",
			Gen: r.ref.name.gen, Nonce: r.lin, To: mqttExchangeTerminal, Acq: cur.Acq, Register: cur, RegisterSeq: smsg.Sequence,
		}); err != nil {
			t.Fatalf("fixture: ending the exchange: %v", err)
		}
		o := testObserveJSA(t, r.e.sess.jsa)
		err = <-r.firstRound(t, o, testOlderExchange(t, r, mqttExchangePubRecObserved))
		r.landed(t, err, 1, 0) // the fixture's own advance is the one attempt
	})
}

// A SLOT WHOSE LINEAGE IS NOT ITS NONCE (a replacement that inherited its obligation) completes on the
// first attempt: the exchange the reference's nonce names is requested in vain, and the one the slot
// names is read from the store.
func TestPubCompCompletesAnInheritedLineage(t *testing.T) {
	r := testNewAckRound(t, "PUBCOMP", "ack-inherited")
	jsa := &r.e.asm.jsa
	cur, smsg, err := jsa.loadInflightRecord(r.reg)
	if err != nil || cur == nil {
		t.Fatal(err)
	}
	next := *cur
	next.Nonce = mqttNewInflightNonce()
	if _, err := jsa.storeInflightCAS(r.reg, smsg.Sequence, &next); err != nil {
		t.Fatal(err)
	}
	r.rebind(t)
	if r.ref.nonce == r.lin {
		t.Fatal("fixture: the lineage is the nonce")
	}
	r.landed(t, r.answer(), 1, 0)
}

// WHAT AN ATTEMPT WAS COMPOSED FROM NEVER ANSWERS THE WRITE BOUNDARY. The exchange alone moves after
// the composition, and the boundary's own prefetch gets no reply, so its reads fall to the assistant it
// was handed: the store's answer refuses the batch BEFORE it is sent. And with the prefetch answered,
// a slot moved after it is refused by the boundary's second read of it.
//
// Mutation: commitAuthorityTransition keeps the view it was called with, and the exchange's kept answer
// lets the stale batch through to the store.
func TestWriteBoundaryIsNotAnsweredByTheRound(t *testing.T) {
	for _, what := range []string{"exchange-without-prefetch", "slot-after-prefetch"} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			r := testNewAckRound(t, "PUBCOMP", "ack-boundary-"+what)
			jsa := r.e.sess.jsa
			ours := func(at *mqttAuthorityTransition) bool {
				return at.Attempt != nil && at.Attempt.ID == r.e.sess.id && at.Attempt.Kind == mqttTransitionAdvanceExchange
			}
			var first atomic.Bool
			var submitted, dropped atomic.Int32
			presend := func(at *mqttAuthorityTransition) {
				if ours(at) && first.Load() {
					submitted.Add(1)
				}
			}
			jsa.testTransitionPresend.Store(&presend)
			drop := func(_ string, body []byte) bool {
				var req JSApiMsgGetRequest
				if json.Unmarshal(body, &req) != nil || (req.LastFor != r.reg && req.LastFor != r.xch) {
					return false
				}
				return dropped.Add(1) <= 2
			}
			prefetched := func(at *mqttAuthorityTransition) {
				if ours(at) && first.Load() {
					r.move(t, r.reg)
				}
			}
			t.Cleanup(func() {
				jsa.testTransitionPresend.Store(nil)
				jsa.testDropRequest.Store(nil)
				jsa.testTransitionPrefetched.Store(nil)
			})
			if what == "slot-after-prefetch" {
				jsa.testTransitionPrefetched.Store(&prefetched)
			}
			r.at = func(n int, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if n != 1 {
					return write()
				}
				first.Store(true)
				defer first.Store(false)
				if what == "exchange-without-prefetch" {
					r.move(t, r.xch)
					// Armed at the op: the composition's reads were answered before it.
					jsa.testDropRequest.Store(&drop)
					defer jsa.testDropRequest.Store(nil)
				}
				out, err := write()
				if !mqttIsStaleExpectation(err) {
					t.Errorf("the overtaken attempt was answered %v, want a stale expectation", err)
				}
				return out, err
			}
			r.landed(t, r.answer(), 2, 1)
			if submitted.Load() != 0 {
				t.Fatal("a batch composed from a record that had moved was sent to the store")
			}
			if what == "exchange-without-prefetch" && dropped.Load() < 2 {
				t.Fatalf("fixture: %d of the prefetch's requests were dropped", dropped.Load())
			}
		})
	}
}

// THE PUBREC HANDOFF WRITES AT THE SEQUENCE ITS ROUND READ, and only over a proven record. A slot
// rewritten after the round defeats the first CAS, and the next attempt reads the store and lands. A
// record that is absent or another exchange's at the stored sequence moves nothing.
//
// Mutation: the slot's answer kept for every CAS attempt loses them all, and only the owed-record
// continuation binds the record. Serial: the read seam is package-wide.
func TestPubRecHandoffOverItsRound(t *testing.T) {
	for _, what := range []string{"slot-moved", "record-absent", "record-foreign"} {
		t.Run(what, func(t *testing.T) {
			r := testNewAckRound(t, "PUBREC", "ack-handoff-"+what)
			var once atomic.Bool
			var before, after mqttInflightState
			var handoff int
			o := testObserveJSA(t, r.e.sess.jsa)
			hook := func(stream string, seq uint64) error {
				if stream != mqttOutStreamName || !once.CompareAndSwap(false, true) {
					return nil
				}
				cur, _, _ := r.e.asm.jsa.loadInflightRecord(r.reg)
				if cur != nil {
					before = cur.State
				}
				if what == "slot-moved" {
					r.move(t, r.reg)
				}
				handoff = o.mark()
				switch what {
				case "record-absent":
					return &ApiError{Code: 404, ErrCode: uint16(JSNoMessageFoundErr), Description: "no message found"}
				}
				return nil
			}
			mqttTestLoadMsgHookV.Store(&hook)
			t.Cleanup(func() { mqttTestLoadMsgHookV.Store(nil) })
			if what == "record-foreign" {
				r.at = func(_ int, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
					res, err := write()
					h := o.hold(testSubjectHasPrefix("seq:"))
					go func() {
						h.waitParked(1, 10*time.Second)
						o.release(h, func(reply *mqttJSAResponse) {
							if v, ok := reply.value.(*JSApiMsgGetResponse); ok && v.Message != nil {
								foreign := *v.Message
								hdr, n := mqttNewCorrelatedPubRel(r.pi, mqttNewInflightNonce(), testRealPubRelSrcDur, testRealPubRelSrcSeq, _EMPTY_)
								foreign.Header = hdr[:n]
								reply.value = &JSApiMsgGetResponse{Message: &foreign}
							}
						})
					}()
					return res, err
				}
			}
			err := r.answer()
			writes := len(r.requests(o, handoff, o.mark(), true))
			if cur, _, _ := r.e.asm.jsa.loadInflightRecord(r.reg); cur != nil {
				after = cur.State
			}
			if err != nil || !once.Load() || before != mqttInflightPubRelIntended {
				t.Fatalf("fixture: the handoff was not reached from the intent: %v, slot %q", err, before)
			}
			// The owed-record continuation binds an unproven one later, on its own proof, so what
			// the handoff did is read from its writes.
			if what == "slot-moved" && (writes != 2 || after != mqttInflightPubRelReady) {
				t.Fatalf("a handoff whose slot moved after its round wrote %d time(s) and left it at %q, want a lost CAS and pubrel_ready", writes, after)
			}
			if what != "slot-moved" && writes != 0 {
				t.Fatalf("the handoff wrote the slot %d time(s) over an unproven record", writes)
			}
		})
	}
}

// THE ONE ADVANCE THAT WRITES THE AUTHORITY, an abandoned retained delivery's late PUBREC, keeps its
// fence over a round: an authority write between the round and the batch defeats the attempt, and the
// next one reads the authority as it stands. After a Discard there it stays refused, and no canonical
// PUBREL is created in the discarded generation.
func TestAbandonedRetainedPubRecRereadsTheAuthority(t *testing.T) {
	for _, what := range []string{"authority-write", "discard"} {
		t.Run(what, func(t *testing.T) {
			rig := testRetainedAbandonUp(t, "ack-fenced-"+what, 2)
			defer rig.done()
			reg, _ := rig.abandoned(t)
			rig.awaitAbandonmentApplied(t, reg)
			jsa := rig.sess.jsa
			var mu sync.Mutex
			var ended []error
			hook := func(at *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
				if at.Attempt == nil || at.Attempt.Kind != mqttTransitionAdvanceExchange || at.Auth == nil {
					return send()
				}
				mu.Lock()
				n := len(ended)
				mu.Unlock()
				if n == 0 {
					if what == "authority-write" {
						if err := testBumpSessionAuthority(rig.sess); err != nil {
							t.Errorf("moving the authority: %v", err)
						}
					} else {
						var err error
						for i := 0; i < 50; i++ { // a claim may lose to a background authority write
							prev, prevSeq, lerr := jsa.requireAuthority(rig.id, rig.epoch)
							if err = lerr; err == nil {
								err = testCommitTeardownClaim(rig.asm, rig.id, prev, prevSeq)
							}
							if err == nil {
								break
							}
						}
						if err != nil {
							t.Errorf("the discarding close: %v", err)
						}
					}
				}
				seq, err := send()
				mu.Lock()
				ended = append(ended, err)
				mu.Unlock()
				return seq, err
			}
			jsa.testTransitionCommit.Store(&hook)
			t.Cleanup(func() { jsa.testTransitionCommit.Store(nil) })
			testMQTTSendPIPacket(mqttPacketPubRec, t, rig.c, rig.pi)
			if what == "authority-write" {
				testMQTTReadPIPacket(mqttPacketPubRel, t, rig.r, rig.pi)
				mu.Lock()
				defer mu.Unlock()
				if len(ended) < 2 || ended[0] == nil || ended[len(ended)-1] != nil {
					t.Fatalf("the fenced advance ended %v, want the first attempt lost and the last landed", ended)
				}
				return
			}
			checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
				mu.Lock()
				defer mu.Unlock()
				if len(ended) == 0 {
					return errors.New("the advance was not attempted")
				}
				return nil
			})
			time.Sleep(300 * time.Millisecond) // every re-attempt of the budget
			mu.Lock()
			for i, err := range ended {
				if err == nil {
					t.Errorf("attempt %d landed in a discarded generation", i+1)
				}
			}
			mu.Unlock()
			if _, err := jsa.loadLastMsgFor(mqttSessStreamName, mqttRetainedRelSubject(rig.idHash, rig.gen, reg.Lin)); err == nil {
				t.Fatal("a canonical PUBREL was created in a discarded generation")
			}
		})
	}
}
