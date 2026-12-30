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
	"errors"
	"fmt"
	"testing"
	"time"
)

// A read round (read_round.go): one step's reads requested together, each answered once through its
// ordinary loader.

// testRoundReads is one read of each kind over real records: a register subject, a PUBREL record by
// sequence and by walk, and a consumer.
type testRoundReads struct {
	e                    testPubRelIndexEnv
	jsa                  *mqttJSA
	reg                  string
	regSeq, rel          uint64
	last, seq, next, con mqttReadKey
}

func testNewRoundReads(t *testing.T, id string) *testRoundReads {
	t.Helper()
	r := &testRoundReads{e: testNewPubRelIndexEnv(t, id)}
	r.jsa = &r.e.asm.jsa
	r.reg = mqttInflightSubject(r.e.sess.idHash, mqttNewSessGen(), 1)
	r.regSeq = testPrefetchStore(t, r.jsa, r.reg, []byte(`"v1"`))
	r.rel = r.e.store(t, r.e.terminal(7, 41), 41)
	r.last = mqttReadLast(mqttSessStreamName, r.reg)
	r.seq = mqttReadSeq(mqttOutStreamName, r.rel)
	r.next = mqttReadNext(mqttOutStreamName, r.e.subject, 1)
	r.con = mqttReadConsumer(mqttStreamName, testRealPubRelSrcDur)
	return r
}

func (r *testRoundReads) keys() []mqttReadKey { return []mqttReadKey{r.last, r.seq, r.next, r.con} }

// sent matches the requests of these reads and of no background work of the fixture.
func (r *testRoundReads) sent(target string) bool {
	return target == r.reg || target == fmt.Sprintf("seq:%d", r.rel) || target == testJSAWalkTarget+r.e.subject ||
		target == fmt.Sprintf(JSApiConsumerInfoT, mqttStreamName, testRealPubRelSrcDur)
}

// read performs each kind's read through view, as its callers do.
func (r *testRoundReads) read(view *mqttJSA) map[mqttReadKey]error {
	out := map[mqttReadKey]error{}
	_, out[r.last] = view.loadLastMsgFor(mqttSessStreamName, r.reg)
	_, out[r.seq] = view.loadMsg(mqttOutStreamName, r.rel)
	_, out[r.next] = view.loadNextMsgFromSeq(mqttOutStreamName, r.e.subject, 1)
	_, out[r.con] = view.lookupConsumer(mqttStreamName, testRealPubRelSrcDur)
	return out
}

// Every kind of read is answered once from its reply without a request, a repeat read always, and the
// next read of anything else reaches the store.
func TestReadRoundAnswersEachReadOnce(t *testing.T) {
	r := testNewRoundReads(t, "round-once")
	view := r.jsa.withReads(r.keys())
	repeating := r.jsa.withReads([]mqttReadKey{r.last}, r.last)
	moved := testPrefetchStore(t, r.jsa, r.reg, []byte(`"v2"`))

	o := testObserveJSA(t, r.jsa)
	m := o.mark()
	first, err := view.loadLastMsgFor(mqttSessStreamName, r.reg)
	if err != nil || first.Sequence != r.regSeq {
		t.Fatalf("the round's register read: %+v %v, want sequence %d", first, err, r.regSeq)
	}
	if rel, err := view.loadMsg(mqttOutStreamName, r.rel); err != nil || rel == nil || rel.Subject != r.e.subject {
		t.Fatalf("the round's read by sequence: %+v %v", rel, err)
	}
	if rel, err := view.loadNextMsgFromSeq(mqttOutStreamName, r.e.subject, 1); err != nil || rel == nil || rel.Sequence != r.rel {
		t.Fatalf("the round's walk read: %+v %v, want sequence %d", rel, err, r.rel)
	}
	if ci, err := view.lookupConsumer(mqttStreamName, testRealPubRelSrcDur); err != nil || ci == nil || ci.Name != testRealPubRelSrcDur {
		t.Fatalf("the round's consumer: %+v %v", ci, err)
	}
	for i := 0; i < 3; i++ {
		if again, err := repeating.loadLastMsgFor(mqttSessStreamName, r.reg); err != nil || again.Sequence != r.regSeq {
			t.Fatalf("repeat read %d: %+v %v, want sequence %d", i, again, err, r.regSeq)
		}
	}
	if sent := o.sentSubjects(m, r.sent); len(sent) != 0 {
		t.Fatalf("reads a round had answered sent %v", sent)
	}
	second, err := view.loadLastMsgFor(mqttSessStreamName, r.reg)
	if err != nil || second.Sequence != moved {
		t.Fatalf("the second read did not reach the store: %+v %v, want sequence %d", second, err, moved)
	}
	r.read(view)
	if n := o.sends(m, r.sent); n != 5 {
		t.Fatalf("five reads past their one answer sent %d requests", n)
	}
	// A read of another cursor is another read.
	if _, err := r.jsa.withReads([]mqttReadKey{r.next}).loadNextMsgFromSeq(mqttOutStreamName, r.e.subject, r.rel+1); !IsNatsErr(err, JSNoMessageFoundErr) {
		t.Fatalf("a walk past the last record was answered %v from the round's earlier cursor", err)
	}
}

// A read without a reply is INDETERMINATE for every kind, never an absence, and is answered once: the
// next one reaches the store. The round waits for its replies only once.
func TestReadRoundUnansweredReadIsIndeterminate(t *testing.T) {
	r := testNewRoundReads(t, "round-unanswered")
	drop := func(subject string, _ []byte) bool { return true }
	short := *r.jsa
	short.deadline = time.Now().Add(400 * time.Millisecond)
	r.jsa.testDropRequest.Store(&drop)
	t.Cleanup(func() { r.jsa.testDropRequest.Store(nil) })
	view := short.withReads(r.keys())
	r.jsa.testDropRequest.Store(nil)
	view.deadline = time.Time{}

	o := testObserveJSA(t, r.jsa)
	m := o.mark()
	for key, err := range r.read(view) {
		if err == nil || !isErrorOtherThan(err, JSNoMessageFoundErr) || !isErrorOtherThan(err, JSConsumerNotFoundErr) {
			t.Errorf("the unanswered read %+v was answered %v", key, err)
		}
	}
	if n := o.sends(m, r.sent); n != 0 {
		t.Errorf("the unanswered reads were sent again: %d requests", n)
	}
	for key, err := range r.read(view) {
		if err != nil {
			t.Errorf("the read %+v after its one answer: %v", key, err)
		}
	}
}

// The read fault seams run before a round's answers, as before a request. Serial: the seams are
// package-wide.
func TestReadRoundMeetsTheReadFaultSeams(t *testing.T) {
	r := testNewRoundReads(t, "round-seams")
	injected := errors.New("injected read failure")
	last := func(_, subject string) error {
		if subject == r.reg {
			return injected
		}
		return nil
	}
	seq := func(stream string, s uint64) error {
		if stream == mqttOutStreamName && s == r.rel {
			return injected
		}
		return nil
	}
	next := func(_, subject string, _ uint64) error {
		if subject == r.e.subject {
			return injected
		}
		return nil
	}
	view := r.jsa.withReads(r.keys())
	mqttTestLoadLastMsgHookV.Store(&last)
	mqttTestLoadMsgHookV.Store(&seq)
	mqttTestLoadNextMsgHookV.Store(&next)
	t.Cleanup(func() {
		mqttTestLoadLastMsgHookV.Store(nil)
		mqttTestLoadMsgHookV.Store(nil)
		mqttTestLoadNextMsgHookV.Store(nil)
	})
	got := r.read(view)
	for _, key := range []mqttReadKey{r.last, r.seq, r.next} {
		if !errors.Is(got[key], injected) {
			t.Errorf("the fault seam did not reach the round's read %+v: %v", key, got[key])
		}
	}
}

// The PUBREL walk uses a cleanup round's answer only at the cursor it was requested for. The round
// reads "no message" at cursor N; another exchange's disposal then moves the cursor on, and a record
// of THIS exchange lands behind it. The stale absence must not end the walk: the record would outlive
// the slot that owns it.
func TestCleanupRoundWalkAnswerIsBoundToItsCursor(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "round-cursor")
	slot, other := e.terminal(3, 41), e.terminal(4, 42)
	reads := e.sess.terminalCleanupReads(slot)
	if reads == e.sess.jsa {
		t.Fatal("fixture: the cleanup took no round")
	}
	otherSeq := e.store(t, other, 42)
	if !e.dispose(other) || e.present(t, otherSeq) {
		t.Fatal("fixture: the other exchange's disposal did not move the cursor past its record")
	}
	mine := e.store(t, slot, 41)
	o := testObserveJSA(t, e.sess.jsa)
	m := o.mark()
	if !e.sess.disposeTerminalPubRelRecords(reads, slot) {
		t.Fatal("the disposal did not complete")
	}
	if e.present(t, mine) {
		t.Fatal("the walk ended on the round's stale absence: the exchange's record outlived its disposal")
	}
	if o.sends(m, testSubjectIs(testJSAWalkTarget+e.subject)) == 0 {
		t.Fatal("the walk sent no request at the moved cursor")
	}
}
