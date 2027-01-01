// Copyright 2025 The mqtt-nats-broker Authors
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

package mqtt

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// THE PUBREC INTENT OUTCOME IS CLASSIFIED (issue #100, holistic review round 1, finding 4; C13
// order 3). A slot's EXISTENCE proves nothing about whether the intent CAS landed, and the
// pre-fix rollback gate read it as proof: a definitely-failed intent kept its empty
// placeholder, rolled nothing back and enrolled nothing.

// testIntentEnv admits a self-contained QoS 2 exchange to the point where its PUBREC can arrive, and
// wraps the intent's write and the slot's load so a test can shape the intent's outcome.
//
// The intent is the ATOMIC exchange-and-slot advance, which also creates the canonical PUBREL — a
// write the register store seam never sees. The intent hook sits on the advance's own seam
// (testAckAdvance), and fired proves each scenario reached it.
type testIntentEnv struct {
	*testInflightEnv
	pi        uint16
	slotSubj  string
	relSubj   string // the canonical PUBREL's subject
	intentCAS func(write func() (uint64, error)) (uint64, error)
	fired     atomic.Int64
	failLoads atomic.Bool
	loadsOK   atomic.Int32
}

func testNewIntentEnv(t *testing.T, clientID string) *testIntentEnv {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	e.c.mqtt.proto = mqttProtoLevel5
	pi := e.trackStored(t, 2)
	reg, _ := e.loadRegister(t, pi)
	if reg == nil {
		t.Fatal("fixture: the admitted exchange has no register")
	}
	ie := &testIntentEnv{testInflightEnv: e, pi: pi, slotSubj: mqttInflightSubject(e.sess.idHash, e.sess.gen, pi),
		relSubj: mqttRetainedRelSubject(e.sess.idHash, e.sess.gen, reg.Lin)}
	e.asm.mu.Lock()
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.To != mqttExchangePubRecObserved || req.Register == nil ||
			mqttInflightSubject(e.sess.idHash, req.Gen, req.Register.PI) != ie.slotSubj || ie.intentCAS == nil {
			return write()
		}
		ie.fired.Add(1)
		var out mqttOpOutcome
		seq, err := ie.intentCAS(func() (uint64, error) {
			o, werr := write()
			out = o
			return o.Seq, werr
		})
		out.Seq = seq
		return out, err
	}
	e.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		if subject == ie.slotSubj && ie.failLoads.Load() {
			return nil, nil, errors.New("test: the resolving read is unavailable")
		}
		if subject == ie.slotSubj {
			ie.loadsOK.Add(1)
		}
		return e.asm.jsa.loadInflightRecord(subject)
	}
	e.asm.mu.Unlock()
	// The connection's PUBREL queue is another goroutine's, so a PUBREL the handler licenses stays in it.
	e.sess.mu.Lock()
	e.c.mqtt.order.relsOwned = true
	e.sess.mu.Unlock()
	t.Cleanup(func() {
		e.sess.mu.Lock()
		e.sess.c = nil
		e.sess.mu.Unlock()
	})
	return ie
}

func (ie *testIntentEnv) maps() (pubrel *mqttPending, published bool) {
	ie.sess.mu.Lock()
	defer ie.sess.mu.Unlock()
	_, published = ie.sess.pendingPublish[ie.pi]
	return ie.sess.pendingPubRel[ie.pi], published
}

// pubRel reports whether the exchange's canonical PUBREL is stored, and whether the PUBREC licensed its
// sending.
func (ie *testIntentEnv) pubRel(t *testing.T) (stored, licensed bool) {
	t.Helper()
	stored = testCanonicalStands(t, ie.testInflightEnv, ie.relSubj)
	ie.sess.mu.Lock()
	defer ie.sess.mu.Unlock()
	for _, q := range ie.c.mqtt.order.rels {
		licensed = licensed || q.pi == ie.pi
	}
	return stored, licensed
}

// requirePubRel requires the canonical PUBREL stored and its sending licensed.
func (ie *testIntentEnv) requirePubRel(t *testing.T) {
	t.Helper()
	if stored, licensed := ie.pubRel(t); !stored || !licensed {
		t.Fatalf("the PUBREL record must have been stored and its sending licensed: stored=%v licensed=%v", stored, licensed)
	}
}

// (a) DEFINITELY NOT RECORDED: the intent write is refused without landing. Nothing may be
// stored under a slot that still reads PUBLISH, and the PUBREC rolls back — the placeholder
// goes and the PUBLISH tracking returns. Mutation M98: key the rollback on slot existence.
func TestMQTTPubRecDefinitelyUnrecordedIntentRollsBack(t *testing.T) {
	t.Parallel()
	ie := testNewIntentEnv(t, "intent-definite")
	ie.intentCAS = func(func() (uint64, error)) (uint64, error) {
		return 0, errors.New("test: the intent CAS was rejected")
	}
	if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); !errors.Is(err, errMQTTPubRelIntentNotRecorded) {
		t.Fatalf("a definitely unrecorded intent must abort the PUBREC, got %v", err)
	}
	if ie.fired.Load() == 0 {
		t.Fatal("the fixture never reached the intent's write, so no refusal was injected")
	}
	rel, published := ie.maps()
	if rel != nil || !published {
		t.Fatalf("the PUBREC must roll back: placeholder=%+v publish-tracked=%v", rel, published)
	}
	if stored, licensed := ie.pubRel(t); stored || licensed {
		t.Fatalf("a PUBREL was stored (%v) or licensed (%v) under a slot that still reads PUBLISH", stored, licensed)
	}
	if cur, _, _ := ie.asm.jsa.loadInflightRecord(ie.slotSubj); cur == nil || cur.State != mqttInflightPublish {
		t.Fatalf("the slot must still read PUBLISH: %+v", cur)
	}
}

// (b) LANDED, RESPONSE LOST: the reread proves the intent durable, so the PUBREL is licensed and
// nothing rolls back. Mutation M99: never return Confirmed from the resolution.
func TestMQTTPubRecLandedIntentWithALostResponseProceeds(t *testing.T) {
	t.Parallel()
	ie := testNewIntentEnv(t, "intent-landed")
	var lost atomic.Bool
	ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
		seq, err := write()
		if err == nil && lost.CompareAndSwap(false, true) {
			return 0, errors.New("test: the intent landed but its response was lost")
		}
		return seq, err
	}
	if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); err != nil {
		t.Fatalf("a landed intent must let the PUBREC complete, got %v", err)
	}
	if !lost.Load() {
		t.Fatal("the fixture never lost the intent response")
	}
	rel, published := ie.maps()
	if rel == nil || published {
		t.Fatalf("the exchange must be past PUBREC: placeholder=%+v publish-tracked=%v", rel, published)
	}
	ie.requirePubRel(t)
}

// (c) UNRESOLVED: the intent landed and the resolving read failed too. Neither continuation
// is safe, so neither is taken — no PUBREL licensed, no rollback, the placeholder kept — and the
// resolver, once reads recover, proves the intent and keeps the entry the PUBREC installed, whose
// PUBREL goes out at the resume. Mutation M100: let an unresolved intent take the rollback.
func TestMQTTPubRecUnresolvedIntentIsResolvedLater(t *testing.T) {
	t.Parallel()
	ie := testNewIntentEnv(t, "intent-unresolved")
	var lost atomic.Bool
	ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
		seq, err := write()
		if err == nil && lost.CompareAndSwap(false, true) {
			ie.failLoads.Store(true)
			return 0, errors.New("test: the intent landed but its response was lost")
		}
		return seq, err
	}
	if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); !errors.Is(err, errMQTTPubRelIntentNotRecorded) {
		t.Fatalf("an unresolved intent must not complete the PUBREC, got %v", err)
	}
	rel, published := ie.maps()
	if rel == nil || published {
		t.Fatalf("an unresolved intent must KEEP the placeholder and not roll back: placeholder=%+v "+
			"publish-tracked=%v", rel, published)
	}
	if _, licensed := ie.pubRel(t); licensed {
		t.Fatal("no PUBREL may be licensed while the intent is unresolved")
	}
	owed := func() int {
		ie.s.owedIntentsMu.Lock()
		defer ie.s.owedIntentsMu.Unlock()
		return len(ie.s.owedIntents)
	}
	if owed() == 0 {
		t.Fatal("an unresolved intent must have an owner")
	}

	ie.failLoads.Store(false)
	deadline := time.Now().Add(15 * time.Second)
	for owed() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the resolver never proved the landed intent")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if rel, published := ie.maps(); rel == nil || published {
		t.Fatalf("a resolved-landed intent must never be rolled back to PUBLISH: placeholder=%+v publish-tracked=%v",
			rel, published)
	}
	if stored, _ := ie.pubRel(t); !stored {
		t.Fatal("the landed intent must have stored its canonical PUBREL")
	}
}

// (d) The resolver's rollback is bound to the placeholder of its own PUBREC: an entry installed in its
// place in the meantime, as a resume does, is never undone. The positive control proves the same
// resolver does roll back its own, so "kept" below is not a resolver that never ran.
// Mutation M101: drop the resolver's placeholder guard.
func TestMQTTPubRecIntentResolverNeverUndoesAReplacedEntry(t *testing.T) {
	t.Parallel()
	for _, replaced := range []bool{false, true} {
		replaced := replaced
		name := "its own placeholder rolls back"
		if replaced {
			name = "a replaced entry is preserved"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ie := testNewIntentEnv(t, "intent-replaced")
			ie.intentCAS = func(func() (uint64, error)) (uint64, error) {
				// NOT landed, and the reread is unavailable: unresolved, and when reads
				// recover the resolver finds the slot still in PUBLISH.
				ie.failLoads.Store(true)
				return 0, errors.New("test: the intent CAS outcome is unknown")
			}
			if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); !errors.Is(err, errMQTTPubRelIntentNotRecorded) {
				t.Fatalf("an unresolved intent must not complete the PUBREC, got %v", err)
			}
			if ie.fired.Load() == 0 {
				t.Fatal("the fixture never reached the intent's write, so nothing was injected")
			}
			var successor *mqttPending
			if replaced {
				ie.sess.mu.Lock()
				entry := *ie.sess.pendingPubRel[ie.pi]
				successor = &entry
				ie.sess.pendingPubRel[ie.pi] = successor
				ie.sess.mu.Unlock()
			}
			before := ie.loadsOK.Load()
			ie.failLoads.Store(false)
			deadline := time.Now().Add(10 * time.Second)
			for ie.loadsOK.Load() == before {
				if time.Now().After(deadline) {
					t.Fatal("the resolver never reread the slot")
				}
				time.Sleep(20 * time.Millisecond)
			}
			deadline = time.Now().Add(5 * time.Second)
			for {
				rel, published := ie.maps()
				if replaced {
					if rel != successor || published {
						t.Fatalf("the resolver undid an entry that is not its placeholder: entry=%+v publish-tracked=%v",
							rel, published)
					}
					if time.Now().After(deadline) {
						return
					}
				} else if rel == nil && published {
					return // rolled back: the resolver ran and chose the rollback
				} else if time.Now().After(deadline) {
					t.Fatalf("the resolver never rolled back its placeholder: placeholder=%+v "+
						"publish-tracked=%v", rel, published)
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

// (e) AN ACKNOWLEDGED ADVANCE IS THE PROOF. The batch lands and its success is returned, and only
// then do slot reads fail: the PUBREC completes — the PUBREL is licensed, nothing rolls back —
// because no read stands between an acknowledged intent and the PUBREL. Requiring a readback here
// would turn a durable intent into a closed connection. Mutation M6: return the resolving
// re-read's outcome instead of Confirmed after an acknowledged batch.
func TestMQTTPubRecAcknowledgedAdvanceProceedsDespiteAFailedReadback(t *testing.T) {
	t.Parallel()
	ie := testNewIntentEnv(t, "intent-acknowledged")
	ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
		seq, err := write()
		if err == nil {
			ie.failLoads.Store(true) // every slot read from here on fails
		}
		return seq, err
	}
	err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0)
	ie.failLoads.Store(false)
	if err != nil {
		t.Fatalf("an acknowledged intent must let the PUBREC complete, got %v", err)
	}
	if ie.fired.Load() == 0 {
		t.Fatal("the fixture never reached the intent's write")
	}
	rel, published := ie.maps()
	if rel == nil || published {
		t.Fatalf("the exchange must be past PUBREC: placeholder=%+v publish-tracked=%v", rel, published)
	}
	ie.requirePubRel(t)
}

// testPubRecWaits arms the backoff seam: every wait the advance would sleep is recorded instead,
// and run (when set) coordinates a real mutation between two attempts.
func testPubRecWaits(ie *testIntentEnv, run func(n int)) *[]time.Duration {
	var mu sync.Mutex
	waits := &[]time.Duration{}
	ie.asm.mu.Lock()
	ie.asm.testAuthorityContentionWait = func(d time.Duration) {
		mu.Lock()
		*waits = append(*waits, d)
		n := len(*waits)
		mu.Unlock()
		if run != nil {
			run(n)
		}
	}
	ie.asm.mu.Unlock()
	return waits
}

// testCheckPubRecWaits requires every recorded wait inside the advance's backoff bounds.
func testCheckPubRecWaits(t *testing.T, waits []time.Duration, want int) {
	t.Helper()
	if len(waits) != want {
		t.Fatalf("the advance waited %d times, want %d", len(waits), want)
	}
	for i, d := range waits {
		if d < mqttAuthorityContentionWaitMin || d >= mqttAuthorityContentionWaitMin+mqttAuthorityContentionWaitJitter {
			t.Fatalf("wait %d was %v, outside [%v, %v)", i, d, mqttAuthorityContentionWaitMin,
				mqttAuthorityContentionWaitMin+mqttAuthorityContentionWaitJitter)
		}
	}
}

// A SUCCESSFUL PUBREC OUTLASTS A CONTENTION BURST (consult 22). Its advance is refused N times —
// the send's own token drain, a resuming CONNECT's successive authority writes — and lands on
// attempt N+1, spaced by one bounded wait per refusal and none on a first-attempt success. N = 3
// is the case the old three-attempt bound lost, rolling the acknowledgement back and closing a
// healthy connection. Mutation: restore the three-attempt bound, and N = 3 and N = 7 fail.
func TestMQTTPubRecAdvanceReattemptsAfterRefusals(t *testing.T) {
	t.Parallel()
	for _, refusals := range []int{0, 1, 3, 7} {
		refusals := refusals
		t.Run(fmt.Sprintf("refused %d", refusals), func(t *testing.T) {
			t.Parallel()
			ie := testNewIntentEnv(t, fmt.Sprintf("pubrec-refused-%d", refusals))
			waits := testPubRecWaits(ie, nil)
			ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
				if int(ie.fired.Load()) <= refusals {
					return 0, errors.New("test: the advance was refused")
				}
				return write()
			}
			if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); err != nil {
				t.Fatalf("the PUBREC must complete after %d refusals, got %v", refusals, err)
			}
			if got := int(ie.fired.Load()); got != refusals+1 {
				t.Fatalf("the advance was attempted %d times, want %d", got, refusals+1)
			}
			testCheckPubRecWaits(t, *waits, refusals)
			if rel, published := ie.maps(); rel == nil || published {
				t.Fatalf("the exchange must be past PUBREC: placeholder=%+v publish-tracked=%v", rel, published)
			}
			ie.requirePubRel(t)
			if cur, _, _ := ie.asm.jsa.loadInflightRecord(ie.slotSubj); cur == nil || !mqttInflightPastPubRec(cur.State) {
				t.Fatalf("the slot must be past PUBREC: %+v", cur)
			}
		})
	}
}

// THE BUDGET IS EXACT. Eight refusals: eight attempts, seven waits — no ninth attempt and no wait
// after the last — and the resolving re-read, finding the slot still PUBLISH, rolls the PUBREC
// back exactly as before. Mutation: loop on `<=`, and a ninth attempt is made.
func TestMQTTPubRecAdvanceExhaustsAfterEightAttempts(t *testing.T) {
	t.Parallel()
	ie := testNewIntentEnv(t, "pubrec-exhausted")
	waits := testPubRecWaits(ie, nil)
	ie.intentCAS = func(func() (uint64, error)) (uint64, error) {
		return 0, errors.New("test: the advance was refused")
	}
	if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); !errors.Is(err, errMQTTPubRelIntentNotRecorded) {
		t.Fatalf("an exhausted, unrecorded intent must abort the PUBREC, got %v", err)
	}
	if got := int(ie.fired.Load()); got != mqttPubRecAdvanceAttempts {
		t.Fatalf("the advance was attempted %d times, want exactly %d", got, mqttPubRecAdvanceAttempts)
	}
	testCheckPubRecWaits(t, *waits, mqttPubRecAdvanceAttempts-1)
	if rel, published := ie.maps(); rel != nil || !published {
		t.Fatalf("the PUBREC must roll back: placeholder=%+v publish-tracked=%v", rel, published)
	}
}

// EXHAUSTION CONCLUDES NOTHING BY ITSELF. The LAST attempt commits and its response is lost: the
// resolving re-read finds the intent durable and the PUBREC completes. With the re-read also
// unavailable the outcome is Unresolved — no PUBREL licensed, nothing rolled back.
func TestMQTTPubRecAdvanceLastAttemptIsResolvedNotAssumed(t *testing.T) {
	t.Parallel()
	for _, readable := range []bool{true, false} {
		readable := readable
		name := "landed, response lost"
		if !readable {
			name = "landed, response lost, re-read unavailable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ie := testNewIntentEnv(t, "pubrec-last-attempt")
			testPubRecWaits(ie, nil)
			ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
				if int(ie.fired.Load()) < mqttPubRecAdvanceAttempts {
					return 0, errors.New("test: the advance was refused")
				}
				if _, err := write(); err != nil {
					t.Errorf("the last attempt's real commit failed: %v", err)
				}
				if !readable {
					ie.failLoads.Store(true)
				}
				return 0, errors.New("test: the last attempt landed but its response was lost")
			}
			err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0)
			ie.failLoads.Store(false)
			rel, published := ie.maps()
			if readable {
				if err != nil {
					t.Fatalf("a landed last attempt must let the PUBREC complete, got %v", err)
				}
				if rel == nil || published {
					t.Fatalf("the PUBREC must complete: placeholder=%+v publish-tracked=%v", rel, published)
				}
				ie.requirePubRel(t)
				return
			}
			if !errors.Is(err, errMQTTPubRelIntentNotRecorded) {
				t.Fatalf("an unresolved last attempt must not complete the PUBREC, got %v", err)
			}
			if rel == nil || published {
				t.Fatalf("an unresolved intent must KEEP the placeholder and not roll back: placeholder=%+v "+
					"publish-tracked=%v", rel, published)
			}
			if _, licensed := ie.pubRel(t); licensed {
				t.Fatal("no PUBREL may be licensed while the intent is unresolved")
			}
		})
	}
}

// EVERY ATTEMPT READS FRESH. A real write lands between two attempts — during the wait — on the
// slot (a register CAS conflict); the next attempt must reload and land on what now stands, not
// resend the stale read. Mutation: hoist the slot read above the loop, and the slot case never
// lands. A completion of ANOTHER obligation landing inside the attempt is no conflict at all:
// both are authority-free (mqttAttemptAuthorityFree), so the first attempt lands with no wait.
// Mutation M-L1a (the advance writes the authority again): the authority case loses its first
// attempt.
func TestMQTTPubRecAdvanceReadsFreshAfterEachWait(t *testing.T) {
	t.Parallel()
	for _, what := range []string{"slot", "authority"} {
		what := what
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			ie := testNewIntentEnv(t, "pubrec-fresh-"+what)
			var otherSubj string
			var otherSeq uint64
			var other *mqttInflightRecord
			if what == "authority" {
				// A second obligation whose own acknowledgement moves the authority.
				opi := ie.trackStored(t, 2)
				otherSubj = mqttInflightSubject(ie.sess.idHash, ie.sess.gen, opi)
				cur, smsg, err := ie.asm.jsa.loadInflightRecord(otherSubj)
				if err != nil || cur == nil || smsg == nil {
					t.Fatalf("the second obligation's register: %+v %v", cur, err)
				}
				other, otherSeq = cur, smsg.Sequence
			}
			ie.intentCAS = func(write func() (uint64, error)) (uint64, error) {
				if ie.fired.Load() == 1 {
					// The conflicting write lands between this attempt's read and its commit.
					switch what {
					case "slot":
						cur, smsg, err := ie.asm.jsa.loadInflightRecord(ie.slotSubj)
						if err != nil || cur == nil || smsg == nil {
							t.Errorf("reading the slot to move it: %v", err)
							break
						}
						same := *cur
						if _, werr := ie.asm.jsa.storeInflightCAS(ie.slotSubj, smsg.Sequence, &same); werr != nil {
							t.Errorf("moving the slot's sequence: %v", werr)
						}
					case "authority":
						// The operation reads the authority INSIDE write(), so the conflicting
						// authority write must land between its composition and its commit: the
						// transition seam, armed for this one attempt and guarded against the
						// moving operation's own transition.
						var moving atomic.Bool
						hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
							if moving.Load() {
								return send()
							}
							moving.Store(true)
							// The second obligation is QoS 2 too: its own ending
							// acknowledgement at the PUBLISH is a refused PUBREC (Rejected).
							_, aerr := ie.sess.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
								ID: ie.sess.id, Epoch: ie.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(),
								Op: "op-ack-advance", Gen: ie.sess.gen, Nonce: other.Lin, To: mqttExchangeRejected,
								Acq: other.Acq, Register: other, RegisterSeq: otherSeq,
							})
							if aerr != nil {
								t.Errorf("moving the authority: %v", aerr)
							}
							return send()
						}
						ie.sess.jsa.testTransitionCommit.Store(&hook)
						defer ie.sess.jsa.testTransitionCommit.Store(nil)
					}
					if what == "authority" {
						seq, err := write()
						if err != nil {
							t.Errorf("the first attempt lost to another obligation's completion: %v", err)
						}
						return seq, err
					}
					if _, err := write(); err == nil {
						t.Errorf("the first attempt committed over a write that moved its %s", what)
					}
					return 0, errors.New("test: the first attempt lost its CAS")
				}
				return write()
			}
			want := 2
			if what == "authority" {
				want = 1
			}
			waits := testPubRecWaits(ie, nil)
			if err := ie.c.mqttProcessPublishReceived(ie.pi, true, 0); err != nil {
				t.Fatalf("the PUBREC must complete on a fresh read after a %s conflict, got %v", what, err)
			}
			if got := ie.fired.Load(); got != int64(want) {
				t.Fatalf("the advance was attempted %d times, want %d", got, want)
			}
			testCheckPubRecWaits(t, *waits, want-1)
			ie.requirePubRel(t)
		})
	}
}

// The backoff's endpoints, without real time.
func TestMQTTPubRecAdvanceBackoffBounds(t *testing.T) {
	t.Parallel()
	if got := mqttAuthorityContentionBackoff(0); got != mqttAuthorityContentionWaitMin {
		t.Fatalf("backoff(0) = %v, want %v", got, mqttAuthorityContentionWaitMin)
	}
	top := mqttAuthorityContentionWaitMin + mqttAuthorityContentionWaitJitter
	if got := mqttAuthorityContentionBackoff(0.999999); got >= top || got < top-time.Millisecond {
		t.Fatalf("backoff(~1) = %v, want just under %v", got, top)
	}
}
