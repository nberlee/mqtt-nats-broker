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
	"sync/atomic"
	"testing"
)

// issue #118: a PUBREL attempt's PUBCOMP unit is taken before its write and given back only when its
// frame was provably not emitted. The client answers exactly the PUBRELs it received, so a unit
// kept for one it never received holds the identifier for the connection's life.
//
// The unit is taken in the send section that also binds the exchange and enters the write, so what can
// refuse an attempt lands between its acquisition and that section (testAfterAcquisition).
//
// Every test here drives a process-wide seam, so none is parallel.

// testHold is pi's send hold as the tests read it: the owed count, the open token and the
// open attempt's write-entry fact. present is false when there is no hold at all.
type testHold struct {
	present bool
	owed    int
	token   string
	entered bool
}

func testReadHold(e *testInflightEnv, pi uint16) testHold {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	h := e.sess.sendsInFlight[pi]
	if h == nil {
		return testHold{}
	}
	return testHold{present: true, owed: h.pubCompOwed, token: h.token, entered: h.relEntered}
}

// testOwed is pi's owed count, zero with no hold.
func testOwed(e *testInflightEnv, pi uint16) int {
	return testReadHold(e, pi).owed
}

// testWritten emits seed's PUBREL and requires it written once: the copy whose PUBCOMP a later step owes
// or answers.
func testWritten(t *testing.T, e *testInflightEnv, seed testRealPubRelSeed) {
	t.Helper()
	if writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) }); writes != 1 {
		t.Fatalf("the PUBREL entered its write %d times, want once", writes)
	}
	testActionDrained(t, e, seed.pi)
}

// testAfterAcquisition runs fn once, when the next PUBREL acquisition has landed and before its send
// section opens: the last point at which another goroutine can change the exchange under the attempt.
func testAfterAcquisition(t *testing.T, e *testInflightEnv, fn func()) {
	t.Helper()
	var ran atomic.Bool
	testObserveAcquisitions(t, e, func(*mqttAuthorityTransition) {
		if ran.CompareAndSwap(false, true) {
			fn()
		}
	})
	t.Cleanup(func() {
		if !ran.Load() && !t.Failed() {
			t.Error("fixture: no PUBREL acquisition landed, so nothing ran inside one")
		}
	})
}

// testSetResidentKind replaces the resident PUBREL entry by a copy of the given kind and returns the kind
// it had. A Hold is one that the send section refuses.
func testSetResidentKind(e *testInflightEnv, pi uint16, kind mqttPendingKind) mqttPendingKind {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	h := *e.sess.pendingPubRel[pi]
	prev := h.kind
	h.kind = kind
	e.sess.pendingMapLocked(mqttPendingPubRelMap)[pi] = &h
	return prev
}

// testIdentifierFree waits until nothing reserves pi: no entry in either map, no live hold.
func testIdentifierFree(t *testing.T, e *testInflightEnv, pi uint16, what string) {
	t.Helper()
	testCustodyEventually(t, what, func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		_, pub := e.sess.pendingPublish[pi]
		_, rel := e.sess.pendingPubRel[pi]
		return !pub && !rel && !e.sess.sendReservedLocked(pi)
	})
}

// T1 (the original trigger, staged as issue #118 names it). The client's PUBCOMP for a written copy
// completes the exchange while a second emission sits between its acquisition and its send section; that
// section then refuses, nothing is written, and the attempt's unit is given back, so the identifier is
// free once the exchange's cleanup is done. No second PUBCOMP, which the client will never send, is
// needed.
//
// Mutation M1 (never cancel).
func TestAPubRelRefusedAfterThePubCompOwesNothing(t *testing.T) {
	e, tc := testExecCellEnv(t, "f116-t1")
	seed := testSeedRealPubRelReady(t, e)
	testWritten(t, e, seed)
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("a written, unanswered PUBREL must owe one PUBCOMP, owes %d", got)
	}
	written := len(tc.written)

	testAfterAcquisition(t, e, func() { e.c.mqttProcessPubComp(seed.pi) })
	writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })

	if writes != 0 || len(tc.written) != written {
		t.Fatalf("a PUBREL whose exchange the PUBCOMP completed must write nothing, entered %d, wire %x",
			writes, tc.written[written:])
	}
	if got := testOwed(e, seed.pi); got != 0 {
		t.Fatalf("the refused attempt's unit must be given back: owed %d after the emission", got)
	}
	testIdentifierFree(t, e, seed.pi, "the completed exchange's identifier is free")
}

// T1, the entry-swap form beside T12's control: a written PUBREL keeps its unit until its PUBCOMP,
// and one refused in its send section (its entry swapped to a Hold) gives its unit back.
//
// Mutations M1 (swapped arm), M3 (cancel unconditionally: control arm).
func TestAnUnwrittenPubRelGivesItsUnitBackAndAWrittenOneKeepsIt(t *testing.T) {
	for _, swap := range []bool{false, true} {
		t.Run(map[bool]string{false: "written", true: "refused in its send section"}[swap], func(t *testing.T) {
			e, _ := testExecCellEnv(t, "f116-t1b")
			seed := testSeedRealPubRelReady(t, e)
			want, wantWrites := 1, 1
			if swap {
				want, wantWrites = 0, 0
				testAfterAcquisition(t, e, func() { testSetResidentKind(e, seed.pi, mqttPendingHold) })
			}
			writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
			if writes != wantWrites {
				t.Fatalf("entered the write %d times, want %d", writes, wantWrites)
			}
			if got := testOwed(e, seed.pi); got != want {
				t.Fatalf("owed %d after the emission, want %d", got, want)
			}
		})
	}
}

// T4 (negative control). A torn PUBREL write may have put the whole frame on the wire, so the
// attempt keeps its unit: the client may answer it, and freeing the identifier would let it be
// re-minted while that PUBCOMP can still arrive.
//
// Mutations M2 (cancel on Failed), M3.
func TestATornPubRelWriteKeepsItsUnit(t *testing.T) {
	e, tc := testExecCellEnv(t, "f116-t4")
	seed := testSeedRealPubRelReady(t, e)
	tc.failAt = len(tc.written) + 2
	testEmitPubRel(e, seed)
	if tc.writeErr == nil {
		t.Fatal("fixture: the PUBREL write did not tear")
	}
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("a torn PUBREL write must keep its unit: owed %d", got)
	}
}

// T6. A panic after the writer was called — here in the torn writer's unlocked hook, after the
// bytes went out and wmu was released — keeps the unit: the flag turns before the writer, never
// after it returns.
//
// Mutation M4.
func TestAPanicAfterTheWriterKeepsTheUnit(t *testing.T) {
	e, tc := testExecCellEnv(t, "f116-t6")
	seed := testSeedRealPubRelReady(t, e)
	tc.failAt = len(tc.written) + 2
	hook := func(*client) { panic("test: after the torn write") }
	mqttTestTornWriterUnlockedHookV.Store(&hook)
	t.Cleanup(func() { mqttTestTornWriterUnlockedHookV.Store(nil) })
	recovered := func() (r any) {
		defer func() { r = recover() }()
		testEmitPubRel(e, seed)
		return nil
	}()
	mqttTestTornWriterUnlockedHookV.Store(nil)
	if recovered == nil {
		t.Fatal("fixture: the hook did not panic")
	}
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("a panic after the writer was called must keep the unit: owed %d", got)
	}
}

// T5b. Only the refused attempt's unit goes: a written copy still unanswered keeps its own, a
// repeated closer changes nothing, and the real PUBCOMP then frees the identifier.
//
// Mutation M7 (two guarded decrements: owed 1 -> 0).
func TestARefusedAttemptLeavesAnUnansweredCopysUnit(t *testing.T) {
	e, _ := testExecCellEnv(t, "f116-t5b")
	seed := testSeedRealPubRelReady(t, e)
	testWritten(t, e, seed)

	var kind mqttPendingKind
	testAfterAcquisition(t, e, func() { kind = testSetResidentKind(e, seed.pi, mqttPendingHold) })
	if writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) }); writes != 0 {
		t.Fatalf("fixture: the second emission must be refused, entered %d", writes)
	}
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("the unanswered written copy's unit must stay: owed %d, want 1", got)
	}
	testSetResidentKind(e, seed.pi, kind)
	testActionDrained(t, e, seed.pi)

	// The closer itself, repeated for one refused attempt.
	e.sess.mu.Lock()
	tok, ok := e.sess.beginPubRelSendLocked(e.c, seed.pi)
	e.sess.mu.Unlock()
	if got := testOwed(e, seed.pi); !ok || got != 2 {
		t.Fatalf("with an attempt open the hold must owe 2 (one written, one open), owed %d (opened %v)", got, ok)
	}
	for range 2 {
		e.sess.endPubRelSend(e.c, seed.pi, tok, false)
		if got := testOwed(e, seed.pi); got != 1 {
			t.Fatalf("a refused attempt's closer gives back one unit, once: owed %d, want 1", got)
		}
	}
	e.c.mqttProcessPubComp(seed.pi)
	if got := testOwed(e, seed.pi); got != 0 {
		t.Fatalf("the real PUBCOMP must answer the written copy: owed %d", got)
	}
	testIdentifierFree(t, e, seed.pi, "the answered exchange's identifier is free")
}

// T5c. A stale closer — an earlier attempt's token, after a successor's section opened — touches
// neither the successor's token nor its count.
//
// Mutation M5 (the decrement not behind the exact token).
func TestAStaleCloserLeavesTheSuccessorsSection(t *testing.T) {
	e, _ := testExecCellEnv(t, "f116-t5c")
	const pi = uint16(9)
	e.sess.mu.Lock()
	tokA, okA := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !okA {
		t.Fatal("attempt A did not open")
	}
	e.sess.endPubRelSend(e.c, pi, tokA, true)
	e.sess.mu.Lock()
	tokB, okB := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !okB {
		t.Fatal("attempt B did not open")
	}
	e.sess.endPubRelSend(e.c, pi, tokA, false)
	if h := testReadHold(e, pi); h.token != tokB || h.owed != 2 {
		t.Fatalf("a stale closer changed the successor's section: %+v, want token %q owed 2", h, tokB)
	}
	e.sess.endPubRelSend(e.c, pi, tokB, true)
}

// T8. relEntered describes exactly the open attempt: set at write entry, cleared with the token,
// and reset by the next opener even when something left it true.
//
// Mutations M12a (not cleared with the token), M12b (not reset by the opener).
func TestTheWriteEntryFactBelongsToTheOpenAttempt(t *testing.T) {
	e, _ := testExecCellEnv(t, "f116-t8")
	const pi = uint16(10)
	t.Run("cleared with the token", func(t *testing.T) {
		e.sess.mu.Lock()
		tok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
		if ok {
			e.sess.markPubRelEnteredLocked(pi, tok)
		}
		e.sess.mu.Unlock()
		if h := testReadHold(e, pi); !ok || !h.entered {
			t.Fatalf("write entry must mark the open attempt entered: %+v", h)
		}
		e.sess.endPubRelSend(e.c, pi, tok, true)
		if h := testReadHold(e, pi); h.entered || h.token != _EMPTY_ {
			t.Fatalf("the fact must go with the token: %+v", h)
		}
	})
	t.Run("reset by the opener", func(t *testing.T) {
		e.sess.mu.Lock()
		h := e.sess.sendsInFlight[pi]
		if h == nil || h.pubCompOwed == 0 {
			e.sess.mu.Unlock()
			t.Fatal("fixture: the written attempt's hold must remain")
		}
		h.relEntered = true // seeded: whatever left it true, the next attempt has not entered
		tok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
		e.sess.mu.Unlock()
		if got := testReadHold(e, pi); !ok || got.entered {
			t.Fatalf("a fresh attempt must not read as entered: %+v", got)
		}
		e.sess.endPubRelSend(e.c, pi, tok, true)
	})
}

// testReleaseLineage applies an accepted ending of lin, as acceptExchangeObservationLocked
// does, and reports what that left on pi's PUBREL map.
func testReleaseLineage(e *testInflightEnv, pi uint16, lin string) (released bool, entry *mqttPending) {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	testReleaseLineageLocked(e.sess, lin)
	p := e.sess.pendingPubRel[pi]
	return p != nil && p.awaitingPubCompOwner != 0, p
}

// testNoReleasedDelivery requires that pi carries no released delivery: absent, or the
// terminal reservation the worker keeps for a slot cleanup it owns.
func testNoReleasedDelivery(t *testing.T, e *testInflightEnv, pi uint16, what string) {
	t.Helper()
	e.sess.mu.Lock()
	p := e.sess.pendingPubRel[pi]
	e.sess.mu.Unlock()
	if p != nil && p.awaitingPubCompOwner != 0 {
		t.Fatalf("%s: a released delivery awaiting owner %d remains on %d: %+v", what, p.awaitingPubCompOwner, pi, p)
	}
}

// T7. A lineage release while the only attempt has NOT entered its write makes no released delivery:
// that attempt can no longer emit, so no PUBCOMP will ever answer one. The release lands before the
// attempt's send section, or inside it before the write entry.
//
// Mutation M8 (the release counts the unentered unit: the second arm).
func TestALineageReleaseBeforeEntryMakesNoReleasedDelivery(t *testing.T) {
	t.Run("before the send section", func(t *testing.T) {
		e, tc := testExecCellEnv(t, "f116-t7")
		seed := testSeedRealPubRelReady(t, e)
		written := len(tc.written)
		var released bool
		testAfterAcquisition(t, e, func() { released, _ = testReleaseLineage(e, seed.pi, seed.lin) })
		writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
		if released {
			t.Fatal("a release before write entry made a released delivery for a PUBREL that cannot be emitted")
		}
		if writes != 0 || len(tc.written) != written {
			t.Fatalf("a released exchange's PUBREL must not be written: entered %d", writes)
		}
		if got := testOwed(e, seed.pi); got != 0 {
			t.Fatalf("the unentered attempt's unit must be given back: owed %d", got)
		}
		testNoReleasedDelivery(t, e, seed.pi, "after the emission")
	})
	t.Run("in the open section", func(t *testing.T) {
		e, _ := testExecCellEnv(t, "f116-t7-open")
		seed := testSeedRealPubRelReady(t, e)
		e.sess.mu.Lock()
		tok, ok := e.sess.beginPubRelSendLocked(e.c, seed.pi)
		e.sess.mu.Unlock()
		if h := testReadHold(e, seed.pi); !ok || h.owed != 1 || h.entered {
			t.Fatalf("fixture: an attempt must be open and not entered: %+v", h)
		}
		if released, _ := testReleaseLineage(e, seed.pi, seed.lin); released {
			t.Fatal("a release before write entry made a released delivery for a PUBREL that cannot be emitted")
		}
		e.sess.endPubRelSend(e.c, seed.pi, tok, false)
		if got := testOwed(e, seed.pi); got != 0 {
			t.Fatalf("the unentered attempt's unit must be given back: owed %d", got)
		}
		testNoReleasedDelivery(t, e, seed.pi, "after the refused attempt")
	})
}

// T7b. The same release over a written copy still unanswered keeps that copy's unit - a real PUBCOMP is
// owed - and the refused attempt gives back only its own; that PUBCOMP then answers the copy. The
// released exchange's entry itself goes: a stored PUBREL has no delivery left to settle.
//
// Mutation M8's converse guard: a reader that discounted the written unit too would fail here.
func TestALineageReleaseBeforeEntryKeepsAWrittenCopysUnit(t *testing.T) {
	e, _ := testExecCellEnv(t, "f116-t7b")
	seed := testSeedRealPubRelReady(t, e)
	testWritten(t, e, seed)
	reached := false
	testAfterAcquisition(t, e, func() { reached = true; testReleaseLineage(e, seed.pi, seed.lin) })
	testEmitPubRel(e, seed)
	if !reached {
		t.Fatal("fixture: the release never ran between the acquisition and the write entry")
	}
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("the written copy's unit must stay: owed %d", got)
	}
	testNoReleasedDelivery(t, e, seed.pi, "after the release")
	testActionDrained(t, e, seed.pi)
	e.c.mqttProcessPubComp(seed.pi)
	if got := testOwed(e, seed.pi); got != 0 {
		t.Fatalf("the PUBCOMP must answer the written copy: owed %d", got)
	}
	testNoReleasedDelivery(t, e, seed.pi, "after the PUBCOMP")
}

// testReleaseAtEntry releases seed's lineage at the write hook, after write entry and before the writer,
// and limits the client's Maximum Packet Size so the writer refuses the frame. It reports whether the
// attempt had entered its write at the release.
func testReleaseAtEntry(t *testing.T, e *testInflightEnv, seed testRealPubRelSeed) (entered bool) {
	t.Helper()
	restore := testHookPubRelWrite(func(*mqttSendAction) {
		entered = testReadHold(e, seed.pi).entered
		testReleaseLineage(e, seed.pi, seed.lin)
	})
	prev := testLongLivedMaxPacketSize(e.c, 3)
	testEmitPubRel(e, seed)
	testLongLivedMaxPacketSize(e.c, prev)
	restore()
	return entered
}

// T7c. A release after write entry, over a frame the writer then refuses on size: the attempt's unit is
// given back, and nothing is left owed.
//
// Mutation M10 (the unit of an entered attempt whose frame never left is kept).
func TestAnEnteredAttemptRefusedAfterAReleaseGivesItsUnitBack(t *testing.T) {
	e, tc := testExecCellEnv(t, "f116-t7c")
	seed := testSeedRealPubRelReady(t, e)
	written := len(tc.written)
	if !testReleaseAtEntry(t, e, seed) {
		t.Fatal("fixture: the hook must run after write entry")
	}
	if len(tc.written) != written {
		t.Fatalf("a PUBREL refused for size put %x on the wire", tc.written[written:])
	}
	if got := testOwed(e, seed.pi); got != 0 {
		t.Fatalf("the size-refused attempt's unit must be given back: owed %d", got)
	}
	testNoReleasedDelivery(t, e, seed.pi, "after the size refusal")
}

// T7d. The same over a written copy still unanswered: that copy's unit stays until its PUBCOMP.
//
// Mutation M11 (the refused attempt takes every unit back, whatever remains owed).
func TestAnEnteredAttemptRefusedAfterAReleaseKeepsAWrittenCopysUnit(t *testing.T) {
	e, _ := testExecCellEnv(t, "f116-t7d")
	seed := testSeedRealPubRelReady(t, e)
	testWritten(t, e, seed)
	if !testReleaseAtEntry(t, e, seed) {
		t.Fatal("fixture: the hook must run after write entry")
	}
	if got := testOwed(e, seed.pi); got != 1 {
		t.Fatalf("the written copy's unit must stay: owed %d", got)
	}
	testNoReleasedDelivery(t, e, seed.pi, "after the size refusal")
}
