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

package mqtt

import (
	"fmt"
	"testing"
)

// qos2WinLand lands the table's next record.
func qos2WinLand(t *testing.T, w *mqttQoS2WinTable) (named int, freed bool) {
	t.Helper()
	s := w.snapshot()
	rec := mqttNewQoS2Window(w.tenure)
	rec.E = s.entries
	if _, err := mqttEncodeQoS2Window(rec); err != nil {
		t.Fatalf("the table produced a record its own format refuses: %v", err)
	}
	return len(s.entries), w.landedNow(s)
}

func qos2WinPIs(es []*mqttQoS2WinEntry) string {
	out := ""
	for _, e := range es {
		out += fmt.Sprint(e.rec.P, " ")
	}
	return out
}

// qos2WinTurns is whose turn it is when the window alone has resends.
func qos2WinTurns(w *mqttQoS2WinTable, room int) mqttResendTurns {
	return mqttTakeResendTurns(w.owedResends(noFence), room)
}

func qos2WinAdmit(w *mqttQoS2WinTable, pi uint16, sseq uint64) *mqttQoS2WinEntry {
	return w.admit(pi, mqttNewInflightNonce(), "dur", sseq, sseq, "reply", &mqttQoS2WinFrame{})
}

// qos2WinComplete takes an admitted entry through its whole exchange, up to its confirmed acknowledgement.
func qos2WinComplete(t *testing.T, w *mqttQoS2WinTable, e *mqttQoS2WinEntry, on *mqttConnBinding) {
	t.Helper()
	qos2WinLand(t, w)
	e.sentOn = on
	w.pubrec(e.rec.P, on, false)
	qos2WinLand(t, w)
	e.pubrels, e.debt = 0, 1
	w.pubcomp(e.rec.P)
	e.acked = true
	w.changed(e)
}

// qos2WinFinish completes e and settles its source, whose message is gone.
func qos2WinFinish(t *testing.T, w *mqttQoS2WinTable, e *mqttQoS2WinEntry, on *mqttConnBinding) {
	t.Helper()
	qos2WinComplete(t, w, e, on)
	e.absent = true
	w.settle(e)
}

// A write whose outcome is unknown lands nothing and gives nothing up: its delivery keeps its place ahead
// of one admitted while that is open, and the record that lands names both.
func TestQoS2WindowAnUndecidedWriteKeepsTheOrder(t *testing.T) {
	w := mqttNewQoS2WinTable("ten", "gen")
	qos2WinAdmit(w, 9, 1)
	w.snapshot() // written, never answered
	w.dirty = true
	qos2WinAdmit(w, 2, 2)
	if got := qos2WinPIs(w.publishable(noFence, qos2WinTurns(w, 100).send)); got != "" {
		t.Fatalf("publishable %q while no record landed", got)
	}
	qos2WinLand(t, w)
	if got := qos2WinPIs(w.publishable(noFence, qos2WinTurns(w, 100).send)); got != "9 2 " {
		t.Fatalf("publishable %q, want both in the order of their admission", got)
	}
}

func TestQoS2WindowEffectsFollowTheLandingThatNamesThem(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	e := qos2WinAdmit(w, 1, 1)
	if len(w.publishable(noFence, qos2WinTurns(w, 100).send)) != 0 {
		t.Fatal("a PUBLISH may be sent before its entry landed")
	}
	s := w.snapshot()
	late := qos2WinAdmit(w, 2, 2) // admitted after the snapshot: this landing says nothing about it
	w.landedNow(s)
	if got := qos2WinPIs(w.publishable(noFence, qos2WinTurns(w, 100).send)); got != "1 " {
		t.Fatalf("publishable %q, want only the entry the landed record names", got)
	}
	if !w.dirty {
		t.Fatal("the later entry owes no write")
	}
	e.sentOn = on
	w.pubrec(1, on, false)
	if len(w.releasable()) != 0 || e.owesAck() {
		t.Fatal("a PUBREL or an acknowledgement is licensed before the release landed")
	}
	qos2WinLand(t, w)
	if qos2WinPIs(w.releasable()) != "1 " {
		t.Fatal("the landed release does not license its PUBREL")
	}
	// JetStream sends the next message on the acknowledgement, so one before the PUBCOMP brings a
	// message the client has no room for.
	if e.owesAck() {
		t.Fatal("the source is acknowledged while the client still holds its unit")
	}
	e.pubrels, e.debt = 0, 1
	w.pubcomp(1)
	if !e.owesAck() {
		t.Fatal("the completed exchange does not acknowledge its source")
	}
	if late.owesAck() {
		t.Fatal("a delivery still open may have its source acknowledged")
	}
}

func TestQoS2WindowReleasesInPubRecOrderPastNoUnlandedOne(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	for pi := uint16(1); pi <= 3; pi++ {
		qos2WinAdmit(w, pi, uint64(pi)).sentOn = on
	}
	qos2WinLand(t, w)
	w.pubrec(3, on, false)
	w.pubrec(1, on, false)
	qos2WinLand(t, w)
	w.pubrec(2, on, false)
	if got := qos2WinPIs(w.releasable()); got != "3 1 " {
		t.Fatalf("releasable %q, want the PUBREC order 3 1 without the release that has not landed", got)
	}
	w.byPI[3].landed = mqttQoS2WinPublish
	if got := qos2WinPIs(w.releasable()); got != "" {
		t.Fatalf("releasable %q past an earlier release that has not landed", got)
	}
}

func TestQoS2WindowKeepsAnEntryUntilExchangeAndSourceAreOver(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(w *mqttQoS2WinTable, e *mqttQoS2WinEntry)
	}{
		{"its PUBCOMP is missing", func(w *mqttQoS2WinTable, e *mqttQoS2WinEntry) { e.completed = false; w.changed(e) }},
		{"its source is not settled", func(w *mqttQoS2WinTable, e *mqttQoS2WinEntry) { e.settled = false; w.changed(e) }},
		{"a second PUBREL is queued", func(_ *mqttQoS2WinTable, e *mqttQoS2WinEntry) { e.pubrels = 1 }},
	} {
		w := mqttNewQoS2WinTable("ten", "gen")
		e := qos2WinAdmit(w, 1, 1)
		qos2WinFinish(t, w, e, &mqttConnBinding{})
		if !w.removable(e) {
			t.Fatal("control: a finished exchange may not leave")
		}
		tc.edit(w, e)
		if n, freed := qos2WinLand(t, w); n != 1 || freed || !w.owns(e) {
			t.Errorf("%s: the record names %d entries, freed=%v", tc.name, n, freed)
		}
	}
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	e := qos2WinAdmit(w, 1, 1)
	qos2WinFinish(t, w, e, on)
	if w.byPI[1] == nil {
		t.Fatal("the identifier is free before the record without its entry landed")
	}
	if n, freed := qos2WinLand(t, w); n != 0 || !freed || w.byPI[1] != nil {
		t.Fatalf("after the omission landed the record names %d entries, freed=%v", n, freed)
	}
	if w.bytes != mqttQoS2WindowFrameBytes(3) {
		t.Fatalf("%d bytes stay reserved in an empty window", w.bytes)
	}
}

// Two copies of a PUBREL are on the wire and one is answered: the exchange is over, so its entry leaves the
// record, but the identifier waits for the second PUBCOMP, which must not end another exchange's PUBREL.
func TestQoS2WindowIdentifierWaitsForEveryPubRelCopyOfItsConnection(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	e := qos2WinAdmit(w, 1, 1)
	qos2WinFinish(t, w, e, on)
	e.debt = 1
	if n, freed := qos2WinLand(t, w); n != 0 || freed || w.byPI[1] != e {
		t.Fatalf("the record names %d entries, freed=%v, identifier held=%v; want 0, false, true", n, freed, w.byPI[1] == e)
	}
	if w.units() != 0 || w.bytes != mqttQoS2WindowFrameBytes(3) {
		t.Fatalf("a finished exchange still takes %d units and %d bytes", w.units(), w.bytes)
	}
	if owned, freed := w.pubcomp(1); !owned || !freed || w.byPI[1] != nil {
		t.Fatalf("the last PUBCOMP: owned=%v freed=%v", owned, freed)
	}
}

// An unanswered PUBLISH offered again goes out once more on an MQTT 3.1.1 connection and never on an MQTT 5.0
// one, and the PUBREC of the first copy counts while the second waits to be written.
func TestQoS2WindowRepeatsAnUnansweredPublishOnlyWhereTheConnectionRepeats(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	e := qos2WinAdmit(w, 1, 1)
	qos2WinLand(t, w)
	e.sentOn, e.frame = on, nil
	w.changed(e)
	if what, _ := w.offered("dur", 1, "again", false); what != mqttQoS2WinDecline {
		t.Fatalf("MQTT 5.0: the offer is %d, want declined", what)
	}
	what, _ := w.offered("dur", 1, "again", true)
	if what != mqttQoS2WinTake {
		t.Fatalf("MQTT 3.1.1: the offer is %d, want taken", what)
	}
	w.take(e, &mqttQoS2WinFrame{})
	if got := qos2WinPIs(w.publishable(noFence, qos2WinTurns(w, 100).send)); got != "1 " || !e.possiblySent() {
		t.Fatalf("publishable %q, DUP %v; want the second copy, with DUP", got, e.possiblySent())
	}
	w.pubrec(1, on, false)
	if e.rec.S != mqttQoS2WinReleased || len(w.publishable(noFence, qos2WinTurns(w, 100).send)) != 0 {
		t.Fatalf("after the PUBREC of the first copy the exchange is %q and %d copies are owed", e.rec.S, len(w.publishable(noFence, qos2WinTurns(w, 100).send)))
	}
}

// What a resumed session sends again goes out in source order within each durable, as far as the client's
// Receive Maximum has room, and its messages are read in that order. One that waits for another owner of its
// identifier holds its durable back and nothing else; one whose message is gone holds nothing back.
func TestQoS2WindowReplaysInSourceOrderWithinTheReceiveMaximum(t *testing.T) {
	type state struct{ have, gone, blocked, sent bool }
	for name, tc := range map[string]struct {
		es         []state // sources 1, 2, ..., on durables "a" and "b" in turn
		room       int
		send, read string
	}{
		"nothing read yet":         {es: []state{{}, {}, {}}, room: 9, read: "1 2 3 "},
		"read":                     {es: []state{{have: true}, {have: true}, {have: true}}, room: 9, send: "1 2 3 "},
		"within the room":          {es: []state{{have: true}, {have: true}, {}}, room: 1, send: "1 "},
		"no room":                  {es: []state{{have: true}, {}}, room: 0},
		"read ahead of its turn":   {es: []state{{}, {have: true}, {have: true}}, room: 9, send: "2 ", read: "1 "},
		"room kept for an earlier": {es: []state{{}, {have: true}}, room: 1, read: "1 "},
		"blocked":                  {es: []state{{blocked: true}, {}, {have: true}, {have: true}}, room: 2, read: "2 "},
		"no room for a blocked":    {es: []state{{blocked: true}, {have: true}}, room: 1, send: "2 "},
		"gone":                     {es: []state{{gone: true}, {}, {have: true}}, room: 2, send: "3 ", read: "2 "},
		"sent":                     {es: []state{{sent: true}, {}, {have: true}}, room: 2, send: "3 ", read: "2 "},
	} {
		w := mqttNewQoS2WinTable("ten", "gen")
		for i, s := range tc.es {
			q := uint64(i) + 1
			e := w.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: uint16(q), N: mqttNewInflightNonce(), U: string("ab"[i%2]), Q: q, D: q}, "r", false)
			e.gone, e.blocked = s.gone, s.blocked
			if s.have {
				w.take(e, &mqttQoS2WinFrame{})
			}
			if s.sent {
				e.sentOn = &mqttConnBinding{}
			}
			w.changed(e)
		}
		turns := qos2WinTurns(w, tc.room)
		if got := qos2WinPIs(turns.send); got != tc.send {
			t.Errorf("%s: %q go out, want %q", name, got, tc.send)
		}
		if got := qos2WinPIs(turns.read); got != tc.read {
			t.Errorf("%s: %q are read, want %q", name, got, tc.read)
		}
	}
	w := mqttNewQoS2WinTable("ten", "gen")
	for q := uint64(1); q <= 3*mqttQoS2WinReadAhead; q++ {
		w.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: uint16(q), N: mqttNewInflightNonce(), U: "a", Q: q, D: q}, "r", false)
	}
	if n := len(qos2WinTurns(w, 1<<20).read); n != mqttQoS2WinReadAhead {
		t.Errorf("%d messages are read into memory at once, want %d", n, mqttQoS2WinReadAhead)
	}
}

// An exchange the client completed stands in the record as long as its source can be offered again, and it
// says so: a successor sends no PUBREL for it, charges no unit, and still knows its source.
func TestQoS2WindowRecordsACompletedExchangeAsOver(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	first, second := qos2WinAdmit(w, 1, 1), qos2WinAdmit(w, 2, 2)
	qos2WinLand(t, w)
	for _, e := range []*mqttQoS2WinEntry{first, second} {
		e.sentOn = on
		w.pubrec(e.rec.P, on, false)
	}
	qos2WinLand(t, w)
	first.pubrels, first.debt = 0, 1
	second.pubrels, second.debt = 0, 1
	w.pubcomp(1) // the second PUBREL stays unanswered
	first.acked = true
	w.changed(first)
	w.settle(first)
	if first.settled || w.dirty {
		t.Fatalf("control: settled %v without its consumer's word, a write owed %v", first.settled, w.dirty)
	}

	w.recordAnswered([]*mqttQoS2WinEntry{second})
	if w.dirty {
		t.Fatal("an unanswered release asks for a write")
	}
	w.recordAnswered([]*mqttQoS2WinEntry{second, first})
	if !w.dirty {
		t.Fatal("a completed exchange whose source has to wait asks for no write")
	}
	s := w.snapshot()
	w.landedNow(s)
	next := mqttNewQoS2WinTable("ten2", "gen")
	for _, rec := range s.entries {
		next.restore(rec, "reply", false)
	}
	if got := qos2WinPIs(next.releasable()); got != "2 " || next.units() != 1 {
		t.Fatalf("a successor owes the PUBRELs of %q and charges %d units, want that of 2 alone", got, next.units())
	}
	if what, _ := next.offered("dur", 1, "again", true); what != mqttQoS2WinDecline {
		t.Fatalf("a successor takes the source of the completed exchange as %d, want declined", what)
	}
	if e := next.byPI[1]; e == nil || !e.owesAck() {
		t.Fatalf("a successor does not settle the source of the completed exchange (entry %+v)", e)
	}

	// On this connection a repeated PUBREC still gets its PUBREL, which holds back no later one.
	w.dirty = false
	w.recordAnswered([]*mqttQoS2WinEntry{first})
	if w.dirty {
		t.Fatal("the record is written again for an exchange it already names as over")
	}
	w.pubrec(1, on, false)
	second.pubrels = 1
	if got := qos2WinPIs(w.releasable()); got != "1 2 " {
		t.Fatalf("releasable %q, want the repeated release and the one after it", got)
	}
	first.pubrels, first.debt = 0, 1
	w.pubcomp(1)
	first.absent = true
	w.settle(first)
	if !w.removable(first) {
		t.Fatal("a completed exchange stays after its source was settled")
	}
}

func TestQoS2WindowIdentifierWaitsForAPubRelRepeatedDuringTheOmission(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	e := qos2WinAdmit(w, 1, 1)
	qos2WinFinish(t, w, e, on)
	s := w.snapshot()
	w.pubrec(1, on, false) // the client repeats its PUBREC while the record is on its way
	if w.landedNow(s) || w.byPI[1] == nil {
		t.Fatal("the identifier is free with a PUBREL owed under it")
	}
	if got := qos2WinPIs(w.releasable()); got != "1 " {
		t.Fatalf("releasable %q: the repeated PUBREC gets no answer", got)
	}
	if n, _ := qos2WinLand(t, w); n != 0 {
		t.Fatal("an omitted exchange came back into the record")
	}
	e.pubrels, e.debt = 0, 1
	if _, freed := w.pubcomp(1); !freed || w.byPI[1] != nil {
		t.Fatal("the last PUBREL's answer does not free the identifier")
	}
}

func TestQoS2WindowStandingEntryDecidesAnOfferBeforeTheFloor(t *testing.T) {
	w := mqttNewQoS2WinTable("ten", "gen")
	e := w.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: "dur", Q: 5, D: 5}, "r", false)
	w.observedFloor("dur", 9)
	if v, got := w.offered("dur", 5, "r2", false); v != mqttQoS2WinTake || got != e || e.reply != "r2" {
		t.Fatalf("offer of a restored exchange below the floor: %v", v)
	}
	if v, _ := w.offered("dur", 6, "r", false); v != mqttQoS2WinSuppressed {
		t.Fatalf("offer of a finished source below the floor: %v", v)
	}
	if v, _ := w.offered("dur", 10, "r", false); v != mqttQoS2WinUnowned {
		t.Fatalf("offer of a new source above the floor: %v", v)
	}
	if e.settled {
		t.Fatal("a floor ended a delivery the client never answered")
	}
}

func TestQoS2WindowNeverForgetsAFinishedSourceAboveTheFloor(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	const pinned = 1 // dispatched to a broker that died, so no entry names it
	seq := uint64(pinned)
	for w.admits("dur", seq+1, 0) {
		seq++
		e := qos2WinAdmit(w, 1, seq)
		qos2WinFinish(t, w, e, on)
		if _, freed := qos2WinLand(t, w); !freed {
			t.Fatalf("source %d finished and its entry may not leave", seq)
		}
		if seq > mqttQoS2WinSettledMax+10 {
			t.Fatal("nothing bounds the finished sources")
		}
	}
	for _, q := range []uint64{pinned + 1, seq / 2, seq} {
		if v, _ := w.offered("dur", q, "r", false); v != mqttQoS2WinSuppressed {
			t.Fatalf("finished source %d was forgotten: %v", q, v)
		}
	}
	if !w.admits("dur", pinned, 0) {
		t.Fatal("the message that holds the floor is refused, so the floor never moves")
	}
	e := qos2WinAdmit(w, 1, pinned)
	qos2WinFinish(t, w, e, on)
	qos2WinLand(t, w)
	w.observedFloor("dur", seq)
	if w.doneSeqs != 0 || !w.admits("dur", seq+1, 0) {
		t.Fatalf("%d sources remembered below the floor", w.doneSeqs)
	}
}

// Finished exchanges that wait for the floor leave a record that is more than half full, so that a message
// the floor waits for always finds room. They stay remembered, and an unfinished one stays.
func TestQoS2WindowFinishedExchangesLeaveARecordMoreThanHalfFull(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	open := qos2WinAdmit(w, 1, 2)
	var over []*mqttQoS2WinEntry
	for w.bytes <= mqttQoS2WindowMaxBytes/2 {
		e := qos2WinAdmit(w, uint16(len(over)+2), uint64(len(over)+3))
		over = append(over, e)
	}
	for _, e := range over[1:] {
		qos2WinComplete(t, w, e, on)
	}
	w.bytes, w.dirty = mqttQoS2WindowMaxBytes/2, false
	if w.relieve(over); w.dirty || over[1].settled {
		t.Fatal("a source above the floor is settled although the record has room")
	}
	if !w.owesObservation() {
		t.Fatal("fixture: no confirmed source waits for its consumer's floor")
	}
	w.bytes++
	w.relieve(append(over, open))
	if !w.dirty || open.settled || over[0].settled {
		t.Fatalf("unfinished exchanges settled: %v and %v", open.settled, over[0].settled)
	}
	if w.owesObservation() {
		t.Fatal("a source that was settled for room is still held to wait for its consumer's floor")
	}
	if n, freed := qos2WinLand(t, w); n != 2 || !freed {
		t.Fatalf("the record names %d exchanges, want the two that are not over", n)
	}
	for _, e := range []*mqttQoS2WinEntry{over[1], over[len(over)-1]} {
		if v, _ := w.offered("dur", e.rec.Q, "r", false); v != mqttQoS2WinSuppressed {
			t.Fatalf("source %d was forgotten: %v", e.rec.Q, v)
		}
	}
	if !w.admits("dur", 1, 0) {
		t.Fatal("the message that holds the floor is refused")
	}
}

func TestQoS2WindowAnAbsentConsumerSettlesWithoutAConfirmation(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	rel, open := qos2WinAdmit(w, 1, 1), qos2WinAdmit(w, 2, 2)
	qos2WinLand(t, w)
	rel.sentOn, open.sentOn = on, on
	w.changed(open)
	w.pubrec(1, on, false)
	qos2WinLand(t, w)
	w.consumerGone("dur")
	if !rel.settled || open.settled {
		t.Fatalf("settled: released %v, open %v; want only the released one", rel.settled, open.settled)
	}
	if w.removable(rel) {
		t.Fatal("an absent consumer stands in for the client's PUBCOMP")
	}
	if v, _ := w.offered("dur", 99, "r", false); v != mqttQoS2WinSuppressed {
		t.Fatal("a queued offer of a deleted consumer is admitted")
	}
	w.prune(func(string) bool { return false })
	if w.done["dur"] == nil {
		t.Fatal("a durable an exchange still names lost its finished sources")
	}
	clear(w.byPI)
	w.changed(rel) // both left the table by hand
	w.changed(open)
	w.prune(func(string) bool { return true })
	if w.done["dur"] == nil {
		t.Fatal("a durable with a local route lost its finished sources")
	}
	w.prune(func(string) bool { return false })
	if len(w.done) != 0 {
		t.Fatal("a deleted durable with no route left is remembered")
	}
}

func TestQoS2WindowRefusalEndsOnlyWhatNoClientCanHold(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	unsent, sent, writing := qos2WinAdmit(w, 1, 1), qos2WinAdmit(w, 2, 2), qos2WinAdmit(w, 3, 3)
	qos2WinLand(t, w)
	sent.sentOn, writing.sending = on, true
	w.changed(sent)
	for _, e := range []*mqttQoS2WinEntry{unsent, sent, writing} {
		w.refuse(e)
	}
	if unsent.rec.S != mqttQoS2WinEnded || unsent.owesAck() {
		t.Fatal("a refused, unsent delivery must end, and keep its source until that landed")
	}
	if sent.rec.S != mqttQoS2WinGivenUp || writing.rec.S != mqttQoS2WinGivenUp || sent.owesAck() {
		t.Fatal("a delivery the client may hold must stay open, and keep its source until the record says it is given up")
	}
	qos2WinLand(t, w)
	if !sent.owesAck() {
		t.Fatal("the source of a given up delivery is not acknowledged once the record says so")
	}
	w.pubrec(2, on, false)
	qos2WinLand(t, w)
	if got := qos2WinPIs(w.releasable()); got != "2 " {
		t.Fatalf("releasable %q: a late PUBREC of a denied delivery gets no PUBREL", got)
	}
	if !unsent.owesAck() || w.units() != 2 {
		t.Fatalf("units %d, want the two a client may hold", w.units())
	}
}

// A client that kept the PUBLISH of its last connection can answer it before the resend, which is then not
// owed. Where the message is gone no resend ever comes, and that PUBREC alone frees the identifier.
func TestQoS2WindowTakesThePubRecOfARestoredDeliveryBeforeItsResend(t *testing.T) {
	for _, gone := range []bool{false, true} {
		w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
		e := w.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: "dur", Q: 1, D: 1}, "r", false)
		e.gone = gone
		w.changed(e)
		w.pubrec(1, on, false)
		qos2WinLand(t, w)
		if got := qos2WinPIs(w.releasable()); got != "1 " {
			t.Fatalf("message gone %v: releasable %q, want the PUBREL its PUBREC is owed", gone, got)
		}
		if len(w.owedResends(noFence)) != 0 || w.holdsLater("dur", 2) {
			t.Fatalf("message gone %v: the resend of an answered delivery is still owed", gone)
		}
		if what, _ := w.offered("dur", 1, "r2", true); what != mqttQoS2WinDecline {
			t.Fatalf("message gone %v: an answered delivery takes the payload of a re-offer (%d)", gone, what)
		}
	}
}

// A fresh delivery is held by no client until this window sent it, so no PUBREC can be its answer before.
func TestQoS2WindowTakesNoPubRecForAPublishNeverSent(t *testing.T) {
	w, old, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}, &mqttConnBinding{}
	restored := w.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: "dur", Q: 1, D: 1}, "r", false)
	here, unsent := qos2WinAdmit(w, 2, 2), qos2WinAdmit(w, 3, 3)
	qos2WinLand(t, w)
	here.sentOn = on
	w.changed(here)
	w.pubrec(2, old, false)
	w.pubrec(3, on, false)
	if here.rec.S != mqttQoS2WinPublish || unsent.rec.S != mqttQoS2WinPublish {
		t.Fatal("a PUBREC released an exchange whose PUBLISH its connection never carried")
	}
	if !w.holdsLater("dur", 2) {
		t.Fatal("a restored PUBLISH that is still owed lets later deliveries pass")
	}
	w.refuse(restored)
	qos2WinLand(t, w)
	if w.holdsLater("dur", 2) || w.byPI[1] == nil {
		t.Fatal("a given up one must hold its identifier and nothing back")
	}
	// Its source is acknowledged, so a successor that looked for the message could miss it or send it late.
	next := mqttNewQoS2WinTable("ten2", "gen")
	again := next.restore(restored.rec, "r", false)
	if next.holdsLater("dur", 2) || len(next.owedResends(noFence)) != 0 || !next.holdsPI(1) || !again.owesAck() {
		t.Fatal("a successor sends a delivery again that its predecessor gave up")
	}
	if !next.pubrec(1, on, false) || again.rec.S != mqttQoS2WinReleased {
		t.Fatal("a successor does not take the late PUBREC of a given up delivery")
	}
}

func noFence(string) bool { return false }

func TestQoS2WindowAnEndedSubscriptionCompletesOnlyWhatAClientMayHold(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	sent, unsent, other := qos2WinAdmit(w, 1, 1), qos2WinAdmit(w, 2, 2), w.admit(3, mqttNewInflightNonce(), "other", 1, 1, "r", &mqttQoS2WinFrame{})
	qos2WinLand(t, w)
	sent.sentOn, sent.frame = on, nil
	w.changed(sent)
	fenced := func(dur string) bool { return dur == "dur" }
	if got := w.publishable(fenced, qos2WinTurns(w, 100).send); len(got) != 1 || got[0] != other {
		t.Fatalf("publishable behind the fence: %d entries, want only the other subscription's", len(got))
	}
	if unsent.rec.S != mqttQoS2WinPublish {
		t.Fatal("the fence alone withdrew a delivery, and the packet can still fail")
	}
	if !w.withdraw("dur") {
		t.Fatal("nothing withdrawn")
	}
	if unsent.rec.S != mqttQoS2WinEnded || sent.rec.S != mqttQoS2WinPublish || other.rec.S != mqttQoS2WinPublish {
		t.Fatalf("phases after the unsubscribe: unsent %q, sent %q, other %q", unsent.rec.S, sent.rec.S, other.rec.S)
	}
	w.pubrec(1, on, false)
	if sent.rec.S != mqttQoS2WinReleased || sent.pubrels != 1 {
		t.Fatal("a started delivery's PUBREC is not answered after the unsubscribe")
	}
}

// An accepted entry whose identifier another owner still holds is named by every record all the same:
// one written meanwhile without it would end an exchange the client may be in.
func TestQoS2WindowRecordNamesABlockedEntry(t *testing.T) {
	old := mqttNewQoS2WinTable("ten", "gen")
	kept := qos2WinAdmit(old, 1, 1)
	kept.sentOn = &mqttConnBinding{}
	old.changed(kept)
	qos2WinLand(t, old)
	next := mqttNewQoS2WinTable("ten-2", "gen")
	next.restore(kept.rec, "reply", true)
	qos2WinAdmit(next, 2, 2)
	s := next.snapshot()
	if len(s.entries) != 2 || len(s.omitted) != 0 {
		t.Fatalf("the record names %+v, want the blocked entry beside the new one", s.entries)
	}
	if len(qos2WinTurns(next, 100).read) != 0 || len(next.publishable(noFence, qos2WinTurns(next, 100).send)) != 0 || next.holdsPI(1) {
		t.Fatal("a blocked entry is sent, answered or read")
	}
}

// Where a resumed session allocates next: past the recorded identifier in a process that did not serve the
// session, or that learns from the record that another one did since; from its own position otherwise. Only
// what is allocated becomes the next record's last identifier.
func TestQoS2WindowResumeSeedsTheIdentifiers(t *testing.T) {
	for name, tc := range map[string]struct {
		allocated, recorded uint16
		live                bool
		next, records       uint16
	}{
		"another process":                        {0, 40, false, 40 + mqttPIResumeGap + 1, 40},
		"another process, nothing allocated":     {0, 0, false, mqttPIResumeGap + 1, 0},
		"another process, around the end":        {0, 65530, false, mqttPIResumeGap - 5, 65530},
		"this process":                           {40, 40, true, 41, 40},
		"this process, its record behind":        {40, 30, true, 41, 40},
		"this process, its record lost":          {40, 65530, true, 41, 40},
		"this process, another broker went on":   {40, 50, true, 50 + mqttPIResumeGap + 1, 50},
		"this process, another went on past end": {65530, 5, true, 5 + mqttPIResumeGap + 1, 5},
	} {
		sess := &mqttSession{last_pi: tc.allocated, allocatedPI: tc.allocated}
		sess.seedPacketIdentifiersLocked(tc.recorded, tc.live)
		if sess.allocatedPI != tc.records {
			t.Errorf("%s: %d is recorded as allocated last, want %d", name, sess.allocatedPI, tc.records)
		}
		if got := sess.bumpPI(); got != tc.next || sess.allocatedPI != tc.next {
			t.Errorf("%s: the next identifier is %d (recorded %d), want %d", name, got, sess.allocatedPI, tc.next)
		}
	}
}
