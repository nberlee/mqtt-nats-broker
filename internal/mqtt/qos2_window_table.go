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

// The QoS 2 window's state: which exchange stands in which phase, what the last landed record says
// about it, and what may therefore be done (docs/ARCHITECTURE.md, "The QoS 2 window"). No I/O here:
// the session's window goroutine writes the record and performs the effects this table licenses.
//
// The rule every method keeps: an effect follows the landing of the record that names it. A PUBLISH
// follows a landed "p" and a PUBREL a landed "r". The source's acknowledgement follows the landing that
// says no PUBLISH needs it any more: an "r", an "a" or an "x". An identifier is free only after a landed
// record without it.

package mqtt

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"
)

// mqttQoS2WinSettledMax is the number of finished sources remembered one by one, above a floor that has
// not passed them, from which only a message OLDER than all of them is admitted (admits). It bounds the
// memory without eviction, since an evicted source could be delivered a second time, and it never stops
// what holds the floor: that message is older than every finished one, and it may never have been
// admitted, when a broker died between its dispatch and its admission.
const mqttQoS2WinSettledMax = 8192

// mqttQoS2WinEntry is one exchange of the window.
type mqttQoS2WinEntry struct {
	// rec is the entry as the next record will carry it; landed is its phase in the last landed one,
	// empty while no landed record names it.
	rec    mqttQoS2WindowEntry
	landed string
	// reply is the newest acknowledgement subject seen for the source.
	reply string
	// frame is the PUBLISH to send, nil for a restored entry until its message was read.
	frame *mqttQoS2WinFrame
	// prev: a predecessor may have sent it, so its next PUBLISH carries DUP.
	prev bool
	// sending: its PUBLISH is being written. sentOn: the binding a frame of it was consumed on. resend:
	// frame is one more copy for that same connection (offered).
	// licence is that of the PUBLISH being written.
	sending bool
	sentOn  *mqttConnBinding
	resend  bool
	licence *mqttWindowLicence
	// gone: its message was read absent, so its PUBLISH cannot be sent again. A copy that was on its way to
	// a callback before that is taken all the same.
	gone bool
	// blocked: another durable owner holds its identifier, or the identifiers in use are not all
	// known. It keeps its place in the record, and nothing is sent or answered under it.
	blocked bool
	// settling: a source settlement runs. acked: the acknowledgement was confirmed. settled: the
	// source will not be offered again by its consumer.
	// ackFailed: the last acknowledgement got no confirmation, and none is begun before the window's pause
	// ends (allowAcksAgain). ackAgain: the one now owed or running follows one without a confirmation.
	settling, acked, settled, ackFailed, ackAgain bool
	// absent: the source's message was read absent.
	absent bool
	// pubrels are the PUBRELs owed and not started, debt those started on this connection and not
	// answered, completed that one was answered. relAt is when the last one was started.
	pubrels, debt int
	completed     bool
	relAt         time.Time
	// lingering: a landed record omits it, and its identifier waits for the last PUBREL's answer.
	lingering bool
	// admitted orders the PUBLISHes.
	admitted uint64
	// kinds is what the table's tally counts it under (changed).
	kinds uint8
}

// What an entry can be counted under.
const (
	mqttQoS2WinPublishing uint8 = 1 << iota // before its PUBREC: the session's scheduling budget counts it
	mqttQoS2WinCharged                      // takes a unit of the client's Receive Maximum
	mqttQoS2WinOwesAck                      // its source is to be acknowledged now
	mqttQoS2WinAwaits                       // waits for a read of its consumer
	mqttQoS2WinBlocked                      // its identifier is not known to be the window's
	mqttQoS2WinUnsent                       // a restored exchange whose PUBLISH is owed here and may still be had
	mqttQoS2WinWrites                       // has its payload here, its PUBLISH not written
	mqttQoS2WinNames                        // stands in the table, a lingering one too: the window names its durable
)

// kindsNow is what e is to be counted under as it stands.
func (e *mqttQoS2WinEntry) kindsNow() (k uint8) {
	k = mqttQoS2WinNames
	if e.rec.S == mqttQoS2WinPublish || e.rec.S == mqttQoS2WinGivenUp {
		k |= mqttQoS2WinPublishing
	}
	if e.charged() {
		k |= mqttQoS2WinCharged
	}
	if e.owesAck() {
		k |= mqttQoS2WinOwesAck
	}
	if e.awaitsConsumer() {
		k |= mqttQoS2WinAwaits
	}
	if e.blocked {
		k |= mqttQoS2WinBlocked
	}
	if e.unsent() && !e.gone {
		k |= mqttQoS2WinUnsent
	}
	if e.writes(false) {
		k |= mqttQoS2WinWrites
	}
	return k
}

// mqttQoS2WinByDurable is the entries of one kind, by their durable.
type mqttQoS2WinByDurable map[string]map[*mqttQoS2WinEntry]struct{}

func (g mqttQoS2WinByDurable) keep(e *mqttQoS2WinEntry, in bool) {
	s := g[e.rec.U]
	if !in {
		if delete(s, e); len(s) == 0 {
			delete(g, e.rec.U)
		}
		return
	}
	if s == nil {
		s = map[*mqttQoS2WinEntry]struct{}{}
		g[e.rec.U] = s
	}
	s[e] = struct{}{}
}

// mqttQoS2WinTally is how many entries the table holds of each kind, and which.
//
// IT SPARES A PACKET THE LOOK AT EVERY ENTRY. Each offer asks how many exchanges are open and whether an
// earlier one of its durable is still owed, and each answer asks what is to be acknowledged or read. With a
// walk for every such question a delivery costs the more the more stand beside it, under the session's lock:
// at 1,024 open deliveries the window looked at 10,000 entries for each one it delivered.
type mqttQoS2WinTally struct {
	publishing, charged, awaits, blocked int
	owing                                map[*mqttQoS2WinEntry]struct{}
	unsent, writes                       mqttQoS2WinByDurable
	names                                map[string]int // the entries of each durable
}

// changed brings the tally up to date with e. EVERY CHANGE OF AN ENTRY ENDS WITH IT, its leaving the table
// included: a count that is behind answers for an entry as it was. Race builds, which is how the tests run,
// prove it at every question (audit).
func (t *mqttQoS2WinTable) changed(e *mqttQoS2WinEntry) {
	var now uint8
	if t.byPI[e.rec.P] == e {
		now = e.kindsNow()
	}
	diff := now ^ e.kinds
	if diff == 0 {
		return
	}
	// delta is what the change does to the count of a kind: the entry came to stand under it, left it, or neither.
	delta := func(kind uint8) int {
		switch {
		case diff&kind == 0:
			return 0
		case now&kind != 0:
			return 1
		}
		return -1
	}
	t.tally.publishing += delta(mqttQoS2WinPublishing)
	t.tally.charged += delta(mqttQoS2WinCharged)
	t.tally.awaits += delta(mqttQoS2WinAwaits)
	t.tally.blocked += delta(mqttQoS2WinBlocked)
	if diff&mqttQoS2WinOwesAck != 0 {
		if now&mqttQoS2WinOwesAck != 0 {
			t.tally.owing[e] = struct{}{}
		} else {
			delete(t.tally.owing, e)
		}
	}
	if diff&mqttQoS2WinUnsent != 0 {
		t.tally.unsent.keep(e, now&mqttQoS2WinUnsent != 0)
	}
	if diff&mqttQoS2WinWrites != 0 {
		t.tally.writes.keep(e, now&mqttQoS2WinWrites != 0)
	}
	if n := delta(mqttQoS2WinNames); n != 0 {
		if t.tally.names[e.rec.U] += n; t.tally.names[e.rec.U] == 0 {
			delete(t.tally.names, e.rec.U)
		}
	}
	e.kinds = now
}

// audit compares the tally with a count of every entry, in race builds only: there each question to the tally
// proves that no change of an entry went without changed.
func (t *mqttQoS2WinTable) audit() {
	if !mqttQoS2WinAudited {
		return
	}
	size := func(g mqttQoS2WinByDurable) (n int) {
		for _, s := range g {
			n += len(s)
		}
		return n
	}
	var n [7]int
	names := map[string]int{}
	for pi, e := range t.byPI {
		k := e.kindsNow()
		_, owing := t.tally.owing[e]
		_, unsent := t.tally.unsent[e.rec.U][e]
		_, writes := t.tally.writes[e.rec.U][e]
		if k != e.kinds || owing != (k&mqttQoS2WinOwesAck != 0) || unsent != (k&mqttQoS2WinUnsent != 0) ||
			writes != (k&mqttQoS2WinWrites != 0) {
			panic(fmt.Sprintf("QoS 2 window: identifier %d is counted under %08b and stands at %08b: a change of it went without changed", pi, e.kinds, k))
		}
		names[e.rec.U]++
		for i := range n {
			if k&(1<<i) != 0 {
				n[i]++
			}
		}
	}
	got := [7]int{t.tally.publishing, t.tally.charged, len(t.tally.owing), t.tally.awaits, t.tally.blocked,
		size(t.tally.unsent), size(t.tally.writes)}
	if got != n || !maps.Equal(t.tally.names, names) {
		panic(fmt.Sprintf("QoS 2 window: the tally is %v %v and the entries are %v %v: one left the table without changed",
			got, t.tally.names, n, names))
	}
}

// mqttQoS2WinFrame is a delivery's PUBLISH, as offered.
type mqttQoS2WinFrame struct {
	subject     string // the published subject, for the permission check at the write
	retainAsPub bool
	subID       int
	topic       []byte
	msg, props  []byte
	stored      int64 // when the message was stored, unix nanoseconds: its expiry counts from there
}

// mqttQoS2WinSettled is what a durable's finished sources leave behind: nats-server does not recall a
// message it has already put on its way, so an offer of a source whose entry is gone can still arrive.
// Memory only. It stands for offers this process was sent, never for what a nats-server forgets.
type mqttQoS2WinSettled struct {
	floor uint64              // the consumer's acknowledgement floor, as last read
	seqs  map[uint64]struct{} // finished above it
	gone  bool                // the consumer was read absent; its name is never used again
}

// mqttQoS2WinTable is a session's window for one accepted entitlement. A new acceptance builds a new
// table, so a completion of an earlier one finds neither it nor its entries.
//
// Guarded by sess.mu.
type mqttQoS2WinTable struct {
	tenure, gen string
	byPI        map[uint16]*mqttQoS2WinEntry
	bySource    map[mqttDeferredKey]*mqttQoS2WinEntry
	done        map[string]*mqttQoS2WinSettled
	doneSeqs    int // the sequences over all of done
	bytes       int // the worst case of every entry, so of every record that can still land
	lastOrder   uint64
	lastAdmit   uint64
	// replaying: the walk over the resends decides (resend_order.go): a restored exchange, or a delivery resumed
	// beside one, may still have to be sent. It spares any other session the looks at every entry.
	replaying bool
	// dirty: the record owes a write. stopped: another tenure owns it, nothing may follow any more.
	dirty, stopped bool
	tally          mqttQoS2WinTally
	// looked is how many entries the walks have looked at (all). A record write, a read of the consumers and
	// the end of a connection walk the table; a test holds the questions of a packet to looking at none.
	looked int
}

// all is every entry, for a walk. EVERY WALK TAKES THEM FROM HERE, so that it is counted: what a packet asks is
// answered from the tally, and a walk for it would cost a delivery the more the more are open.
func (t *mqttQoS2WinTable) all() map[uint16]*mqttQoS2WinEntry {
	t.looked += len(t.byPI)
	return t.byPI
}

func mqttNewQoS2WinTable(tenure, gen string) *mqttQoS2WinTable {
	return &mqttQoS2WinTable{tenure: tenure, gen: gen,
		byPI:     map[uint16]*mqttQoS2WinEntry{},
		bySource: map[mqttDeferredKey]*mqttQoS2WinEntry{},
		done:     map[string]*mqttQoS2WinSettled{},
		bytes:    mqttQoS2WindowFrameBytes(len(tenure)),
		tally: mqttQoS2WinTally{owing: map[*mqttQoS2WinEntry]struct{}{},
			unsent: mqttQoS2WinByDurable{}, writes: mqttQoS2WinByDurable{}, names: map[string]int{}}}
}

func (e *mqttQoS2WinEntry) key() mqttDeferredKey {
	return mqttDeferredKey{jsDur: e.rec.U, sseq: e.rec.Q}
}

// possiblySent reports whether a client may hold e's PUBLISH.
func (e *mqttQoS2WinEntry) possiblySent() bool { return e.prev || e.sending || e.sentOn != nil }

// owns reports whether e is still the table's.
func (t *mqttQoS2WinTable) owns(e *mqttQoS2WinEntry) bool {
	return t != nil && e != nil && t.byPI[e.rec.P] == e
}

func (t *mqttQoS2WinTable) put(e *mqttQoS2WinEntry) {
	t.byPI[e.rec.P] = e
	t.bySource[e.key()] = e
	t.bytes += mqttQoS2WindowEntryWorstCase(len(e.rec.U))
	t.changed(e)
}

// admits reports whether a fresh delivery of (dur, sseq) may enter, beside others of asked bytes: it fits
// every later record, and the memory of finished sources has room for it or it is older than all of its
// durable's in it.
func (t *mqttQoS2WinTable) admits(dur string, sseq uint64, asked int) bool {
	if t.stopped || t.bytes+asked+mqttQoS2WindowEntryWorstCase(len(dur)) > mqttQoS2WindowMaxBytes {
		return false
	}
	if t.doneSeqs < mqttQoS2WinSettledMax {
		return true
	}
	if d := t.done[dur]; d != nil {
		for q := range d.seqs {
			if q <= sseq {
				return false
			}
		}
	}
	return true
}

// admit adds a fresh delivery at an identifier nobody owns. Nothing of it may be sent yet.
func (t *mqttQoS2WinTable) admit(pi uint16, nonce, dur string, sseq, dseq uint64, reply string, f *mqttQoS2WinFrame) *mqttQoS2WinEntry {
	t.lastAdmit++
	e := &mqttQoS2WinEntry{reply: reply, frame: f, admitted: t.lastAdmit,
		rec: mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: pi, N: nonce, U: dur, Q: sseq, D: dseq}}
	t.put(e)
	t.dirty = true
	return e
}

// restore installs the entry of an accepted record. Its phase is landed, and whatever a predecessor
// did under it is unknown: a PUBLISH may have been sent, a released one owes its PUBREL again.
func (t *mqttQoS2WinTable) restore(rec mqttQoS2WindowEntry, reply string, blocked bool) *mqttQoS2WinEntry {
	e := &mqttQoS2WinEntry{rec: rec, landed: rec.S, reply: reply, prev: true, blocked: blocked}
	if rec.S == mqttQoS2WinReleased {
		e.pubrels = 1
		t.lastOrder = max(t.lastOrder, rec.O)
	}
	t.put(e)
	t.replaying = true
	return e
}

// mqttQoS2WinOffer is what an offer of a source is to the window.
type mqttQoS2WinOffer uint8

const (
	mqttQoS2WinUnowned    mqttQoS2WinOffer = iota // no exchange of the window: a fresh delivery, perhaps
	mqttQoS2WinTake                               // a restored exchange's payload: it is sent under its identifier
	mqttQoS2WinDecline                            // a standing exchange that needs nothing from the offer
	mqttQoS2WinSuppressed                         // the exchange of this source is over
)

// offered decides an offer. A STANDING ENTRY DECIDES FIRST: the floor may have passed the source of an
// exchange that still owes a PUBLISH, since the expiry of a pending message moves it, and this offer
// can then carry the only copy of the payload. So it is taken whatever else its sending waits for: that is
// judged at the sending (publishable). The memory of finished sources only refuses a fresh admission.
//
// resend: this connection gets an unanswered PUBLISH again at each AckWait, as MQTT 3.1.1 connections do
// (docs/CONFORMANCE.md, "MQTT 3.1.1 resends an unacknowledged delivery every AckWait"). An MQTT 5.0 one
// gets each PUBLISH once ([MQTT-4.4.0-1]).
func (t *mqttQoS2WinTable) offered(dur string, sseq uint64, reply string, resend bool) (mqttQoS2WinOffer, *mqttQoS2WinEntry) {
	if e := t.bySource[mqttDeferredKey{jsDur: dur, sseq: sseq}]; e != nil {
		e.reply = reply
		if e.rec.S == mqttQoS2WinPublish && e.landed == mqttQoS2WinPublish && e.frame == nil && !e.sending &&
			(e.sentOn == nil || resend) {
			return mqttQoS2WinTake, e
		}
		return mqttQoS2WinDecline, e
	}
	if t.finished(dur, sseq) {
		return mqttQoS2WinSuppressed, nil
	}
	return mqttQoS2WinUnowned, nil
}

// finished reports whether the consumer dur is known never to offer source sseq again: an exchange of the
// window ended with it settled, the consumer's floor passed it, or the consumer is gone.
func (t *mqttQoS2WinTable) finished(dur string, sseq uint64) bool {
	d := t.done[dur]
	if d == nil {
		return false
	}
	_, ok := d.seqs[sseq]
	return ok || d.gone || sseq <= d.floor
}

// take gives a standing exchange its payload again.
func (t *mqttQoS2WinTable) take(e *mqttQoS2WinEntry, f *mqttQoS2WinFrame) {
	t.lastAdmit++
	e.frame, e.admitted, e.gone, e.resend = f, t.lastAdmit, false, e.sentOn != nil
	t.changed(e)
	t.replaying = t.replaying || e.unsent()
}

// unsent reports whether e is a restored exchange that this connection still owes its PUBLISH.
func (e *mqttQoS2WinEntry) unsent() bool {
	return e.prev && e.rec.S == mqttQoS2WinPublish && e.sentOn == nil
}

// owedResends is what of the window the order of the resends has to know: the unsent exchanges whose message may
// still be had, and those whose PUBLISH is on its way out, which a later one of the other level may not pass.
func (t *mqttQoS2WinTable) owedResends(fenced func(dur string) bool) (owed []mqttOwedResend) {
	for _, e := range t.all() {
		switch {
		case e.unsent() && !e.gone:
			owed = append(owed, mqttOwedResend{dur: e.rec.U, sseq: e.rec.Q, win: e})
		case e.writes(fenced(e.rec.U)):
			owed = append(owed, mqttOwedResend{dur: e.rec.U, sseq: e.rec.Q, win: e, writing: true})
		}
	}
	return owed
}

// writes reports whether e has its payload here and its PUBLISH is not written yet. fenced: none of its durable
// is started (publishable).
func (e *mqttQoS2WinEntry) writes(fenced bool) bool {
	return e.rec.S == mqttQoS2WinPublish && e.frame != nil && !e.blocked && (e.possiblySent() || !fenced)
}

// refuse ends the sending of a delivery that cannot or may not go out. One no client can hold ends
// without a PUBREL. One a client may hold keeps its identifier and its unit: the client can still answer
// it, and is then owed its PUBREL. Only its source is given up, and the record says so first: a
// successor that did not know would look for the message again.
func (t *mqttQoS2WinTable) refuse(e *mqttQoS2WinEntry) {
	if !t.owns(e) || e.rec.S != mqttQoS2WinPublish {
		return
	}
	e.frame = nil
	e.rec.S = mqttQoS2WinEnded
	if e.possiblySent() {
		e.rec.S = mqttQoS2WinGivenUp
	}
	t.changed(e)
	t.dirty = true
}

// withdraw ends every delivery of dur that no client can hold: its subscription ended. One a client may
// hold is completed all the same ([MQTT-3.10.4-3]).
func (t *mqttQoS2WinTable) withdraw(dur string) (some bool) {
	for _, e := range t.all() {
		if e.rec.U == dur && e.rec.S == mqttQoS2WinPublish && !e.possiblySent() {
			t.refuse(e)
			some = true
		}
	}
	return some
}

// pubrec takes a PUBREC of the serving connection. It answers a PUBLISH that this connection carried, or
// one a predecessor may have sent: nothing obliges a resumed client to wait for the resend, and the resend
// is then not owed any more. For any other entry the client holds nothing to answer. A repeated PUBREC is
// owed a PUBREL each time.
func (t *mqttQoS2WinTable) pubrec(pi uint16, on *mqttConnBinding, failed bool) bool {
	e := t.byPI[pi]
	if e == nil || on == nil || e.blocked {
		return false
	}
	switch e.rec.S {
	case mqttQoS2WinPublish, mqttQoS2WinGivenUp:
		if e.sentOn != on && !e.prev {
			return true
		}
		if e.licence != nil {
			e.licence.used.Store(true) // a copy whose first byte is not out must not follow its answer
		}
		if failed {
			e.rec.S = mqttQoS2WinEnded
		} else {
			t.lastOrder++
			e.rec.S, e.rec.O = mqttQoS2WinReleased, t.lastOrder
			e.pubrels++
		}
		e.frame = nil
		t.changed(e)
		t.dirty = true
	case mqttQoS2WinReleased:
		if !failed {
			e.pubrels++
		}
	}
	return true
}

// pubcomp takes a PUBCOMP: the answer to a PUBREL started on this connection, and to nothing else.
func (t *mqttQoS2WinTable) pubcomp(pi uint16) (owned, freed bool) {
	e := t.byPI[pi]
	if e == nil || e.blocked {
		return false, false
	}
	if e.debt > 0 {
		e.debt--
		e.completed = true
	}
	if e.lingering && e.pubrels == 0 && e.debt == 0 {
		delete(t.byPI, pi)
		t.changed(e)
		return true, true
	}
	t.changed(e)
	t.dirty = t.dirty || t.removable(e)
	return true, false
}

// owesAck reports whether e's source is to be acknowledged now and is not settled. A landed "r" already
// allows it; it waits for the PUBCOMP. Until then the source holds a unit of its consumer's MaxAckPending,
// which is what bounds the exchanges a subscription has open for a client without a Receive Maximum, as long
// as their messages are stored (one that expires gives its unit back and its exchange stays: the record's
// size is the bound then); and JetStream sends the next message when a client with one has room for it, not
// one exchange early, only to have it withheld and asked for again.
func (e *mqttQoS2WinEntry) owesAck() bool {
	return !e.settled && !e.settling && !e.acked && !e.ackFailed && e.sourceOver() &&
		(e.rec.S != mqttQoS2WinReleased || e.completed)
}

// sourceOver reports whether a landed record says that no PUBLISH of e needs its source any more.
func (e *mqttQoS2WinEntry) sourceOver() bool {
	return e.landed != _EMPTY_ && e.landed != mqttQoS2WinPublish
}

// recorded is e as the next record carries it. A release that a PUBCOMP answered is recorded as ended: a
// successor that read it as released would send its PUBREL again, which only an unacknowledged one allows
// ([MQTT-4.4.0-1]), and charge the client's Receive Maximum for it. In memory it stays released, since a
// repeated PUBREC is still owed its PUBREL.
func (e *mqttQoS2WinEntry) recorded() mqttQoS2WindowEntry {
	rec := e.rec
	if e.answered() {
		rec.S, rec.O = mqttQoS2WinEnded, 0
	}
	return rec
}

// answered reports whether e's PUBREL was answered and no other is owed.
func (e *mqttQoS2WinEntry) answered() bool {
	return e.rec.S == mqttQoS2WinReleased && e.completed && e.pubrels == 0
}

// recordAnswered owes the record a write for the answered exchanges among es that it still names as
// released. es had their acknowledgement answered before a read of their consumers, and that read did not
// settle them: how long they stand now is up to an older message. The ordinary exchange is settled by its
// first read, and leaves without this write.
func (t *mqttQoS2WinTable) recordAnswered(es []*mqttQoS2WinEntry) {
	for _, e := range es {
		if t.owns(e) && !e.settled && e.answered() && e.landed == mqttQoS2WinReleased {
			t.dirty = true
			return
		}
	}
}

// removable reports whether the next record may omit e: its MQTT exchange is over and its source will
// not be offered again. A PUBREL copy still unanswered on this connection does not keep it there, since
// no later connection can get that answer; it keeps the identifier here (landedNow). Nothing here ever
// ends a "p" or an "a".
func (t *mqttQoS2WinTable) removable(e *mqttQoS2WinEntry) bool {
	if e.lingering || !e.settled || e.pubrels != 0 || (e.landed != e.rec.S && e.landed != mqttQoS2WinEnded) {
		return false
	}
	switch e.rec.S {
	case mqttQoS2WinReleased:
		return e.completed
	case mqttQoS2WinEnded:
		return true
	}
	return false
}

// remembered reports whether a finished source of dur at sseq needs a sequence of its own in done.
func (t *mqttQoS2WinTable) remembered(dur string, sseq uint64) bool {
	d := t.done[dur]
	return d == nil || (!d.gone && sseq > d.floor)
}

// mqttQoS2WinSnapshot is a record on its way and what its landing says.
type mqttQoS2WinSnapshot struct {
	entries []mqttQoS2WindowEntry
	phases  map[*mqttQoS2WinEntry]string
	omitted []*mqttQoS2WinEntry
}

// snapshot is the next record: every entry but those that may leave.
func (t *mqttQoS2WinTable) snapshot() *mqttQoS2WinSnapshot {
	s := &mqttQoS2WinSnapshot{phases: make(map[*mqttQoS2WinEntry]string, len(t.byPI))}
	for _, e := range t.all() {
		if e.lingering {
			continue
		}
		if t.removable(e) {
			s.omitted = append(s.omitted, e)
			continue
		}
		rec := e.recorded()
		s.entries = append(s.entries, rec)
		s.phases[e] = rec.S
	}
	t.dirty = false
	return s
}

// landedNow applies a landing: its phases stand, and what it omits is over. It reports whether an
// identifier became free.
func (t *mqttQoS2WinTable) landedNow(s *mqttQoS2WinSnapshot) (freed bool) {
	t.looked += len(s.phases)
	for e, phase := range s.phases {
		if t.owns(e) {
			e.landed = phase
			t.changed(e)
			t.dirty = t.dirty || t.removable(e)
		}
	}
	for _, e := range s.omitted {
		if !t.owns(e) {
			continue
		}
		// THE SOURCE PASSES FROM THE ENTRY TO THE MEMORY OF FINISHED ONES in this one section.
		if t.remembered(e.rec.U, e.rec.Q) {
			d := t.settledOf(e.rec.U)
			d.seqs[e.rec.Q] = struct{}{}
			t.doneSeqs++
		}
		delete(t.bySource, e.key())
		t.bytes -= mqttQoS2WindowEntryWorstCase(len(e.rec.U))
		if e.pubrels != 0 || e.debt != 0 {
			// Another copy of its PUBREL is unanswered here: that PUBCOMP must not meet a new exchange.
			e.lingering = true
			continue
		}
		delete(t.byPI, e.rec.P)
		t.changed(e)
		freed = true
	}
	return freed
}

func (t *mqttQoS2WinTable) settledOf(dur string) *mqttQoS2WinSettled {
	d := t.done[dur]
	if d == nil {
		d = &mqttQoS2WinSettled{seqs: map[uint64]struct{}{}}
		t.done[dur] = d
	}
	return d
}

// publishable is every entry whose PUBLISH may be written now: the unsent ones whose turn it is (resends), then
// the others in admission order. fenced durables, which a packet may be about to unsubscribe, start no first
// one.
func (t *mqttQoS2WinTable) publishable(fenced func(dur string) bool, resends []*mqttQoS2WinEntry) []*mqttQoS2WinEntry {
	return append(resends, t.pick(func(e *mqttQoS2WinEntry) bool {
		return e.landed == mqttQoS2WinPublish && e.rec.S == mqttQoS2WinPublish && e.frame != nil &&
			!e.unsent() && !e.sending && (e.sentOn == nil || e.resend) && !e.blocked &&
			(e.possiblySent() || !fenced(e.rec.U))
	}, func(e *mqttQoS2WinEntry) uint64 { return e.admitted })...)
}

// releasable is every entry that owes a PUBREL and may send it now, in the order of the PUBRECs
// ([MQTT-4.6.0-4]). An earlier release that has not landed holds the later ones back; one recorded as
// ended has been answered before, and only a repeated PUBREC is owed here.
func (t *mqttQoS2WinTable) releasable() []*mqttQoS2WinEntry {
	out := t.pick(func(e *mqttQoS2WinEntry) bool { return e.rec.S == mqttQoS2WinReleased && e.pubrels > 0 },
		func(e *mqttQoS2WinEntry) uint64 { return e.rec.O })
	for i, e := range out {
		if (e.landed != mqttQoS2WinReleased && e.landed != mqttQoS2WinEnded) || e.blocked {
			return out[:i]
		}
	}
	return out
}

func (t *mqttQoS2WinTable) pick(want func(*mqttQoS2WinEntry) bool, order func(*mqttQoS2WinEntry) uint64) []*mqttQoS2WinEntry {
	if t.stopped {
		return nil
	}
	var out []*mqttQoS2WinEntry
	for _, e := range t.all() {
		if want(e) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b *mqttQoS2WinEntry) int { return cmp.Compare(order(a), order(b)) })
	return out
}

// settle judges e's source from what is known: the consumer absent, or a confirmed acknowledgement
// with the floor at or past the source or its message absent.
func (t *mqttQoS2WinTable) settle(e *mqttQoS2WinEntry) {
	d := t.done[e.rec.U]
	if e.settled || !e.sourceOver() {
		return
	}
	if (d != nil && d.gone) || (e.acked && (e.absent || (d != nil && d.floor >= e.rec.Q))) {
		e.settled = true
		t.changed(e)
		t.dirty = t.dirty || t.removable(e)
	}
}

// relieve settles sources on their confirmed acknowledgement alone while the record is more than half full.
// THE RECORD NEVER FILLS WITH WHAT IS OVER. A floor can stand still until a message is delivered that has no
// entry yet, one that a broker took and died with: in a record full of later exchanges that wait for the
// floor, it would find no room. Nobody offers a confirmed source again but a nats-server that lost its
// state, and the entry of a source below the floor protects against that no longer either.
func (t *mqttQoS2WinTable) relieve(confirmed []*mqttQoS2WinEntry) {
	if t.bytes <= mqttQoS2WindowMaxBytes/2 {
		return
	}
	for _, e := range confirmed {
		if t.owns(e) && e.acked && !e.settled && e.sourceOver() {
			e.settled = true
			t.changed(e)
			t.dirty = t.dirty || t.removable(e)
		}
	}
}

// observedFloor takes a read of dur's acknowledgement floor.
func (t *mqttQoS2WinTable) observedFloor(dur string, floor uint64) {
	d := t.settledOf(dur)
	if floor <= d.floor {
		return
	}
	d.floor = floor
	for q := range d.seqs {
		if q <= floor {
			delete(d.seqs, q)
			t.doneSeqs--
		}
	}
	t.settleDurable(dur)
}

// letGoOfConn drops the payloads that were not written on the connection that ended.
func (t *mqttQoS2WinTable) letGoOfConn() {
	for _, e := range t.all() {
		e.frame = nil
		t.changed(e)
	}
}

// consumerGone takes an authoritative absence of dur's consumer.
func (t *mqttQoS2WinTable) consumerGone(dur string) {
	if t.done[dur] == nil && !t.holdsDurable(dur) {
		return
	}
	d := t.settledOf(dur)
	d.gone = true
	t.doneSeqs -= len(d.seqs)
	d.seqs = map[uint64]struct{}{}
	t.settleDurable(dur)
}

// prune drops what the finished sources of a durable left behind once its consumer is gone and routed
// reports no local route of it: no offer can reach a delivery any more. Asked at every landing, so it
// does not matter which of the two came last.
func (t *mqttQoS2WinTable) prune(routed func(dur string) bool) {
	for dur, d := range t.done {
		if d.gone && !t.holdsDurable(dur) && !routed(dur) {
			delete(t.done, dur)
		}
	}
}

func (t *mqttQoS2WinTable) hasBlocked() bool {
	t.audit()
	return t.tally.blocked > 0
}

// unblock lets a blocked entry go on: its identifier is the window's alone.
func (t *mqttQoS2WinTable) unblock(e *mqttQoS2WinEntry) {
	e.blocked = false
	t.changed(e)
}

func (t *mqttQoS2WinTable) settleDurable(dur string) {
	for _, e := range t.all() {
		if e.rec.U == dur {
			t.settle(e)
		}
	}
}

// holdsLater reports whether a restored exchange of dur earlier than sseq still owes its PUBLISH here,
// so that a later first delivery waits for it. A given up one, and one whose message is gone, keep
// their identifier and unit and hold nothing back.
func (t *mqttQoS2WinTable) holdsLater(dur string, sseq uint64) bool {
	t.audit()
	for e := range t.tally.unsent[dur] {
		t.looked++
		if e.rec.Q < sseq {
			return true
		}
	}
	return false
}

// writesBefore reports whether a PUBLISH of dur earlier than sseq has its payload here and is not written
// yet. fenced: none of dur is started (publishable).
func (t *mqttQoS2WinTable) writesBefore(dur string, sseq uint64, fenced bool) bool {
	t.audit()
	for e := range t.tally.writes[dur] {
		t.looked++
		if e.rec.Q < sseq && e.writes(fenced) {
			return true
		}
	}
	return false
}

// overdue owes another PUBREL to every exchange whose last one is unanswered since before, and returns
// when the next one is due (zero for none).
func (t *mqttQoS2WinTable) overdue(before time.Time, wait time.Duration) (next time.Time) {
	for _, e := range t.all() {
		if e.rec.S != mqttQoS2WinReleased || e.completed || e.debt == 0 || e.pubrels != 0 {
			continue
		}
		if !e.relAt.After(before) {
			e.pubrels++
			continue
		}
		if at := e.relAt.Add(wait); next.IsZero() || at.Before(next) {
			next = at
		}
	}
	return next
}

// holdsDurable reports whether the window names dur, up to its last entry. Each settled QoS 1 delivery asks
// it for every drain that stands (wakeFastHeldDrains), so it is a count too.
func (t *mqttQoS2WinTable) holdsDurable(dur string) bool {
	t.audit()
	return t.tally.names[dur] > 0
}

// publishing is how many exchanges are before their PUBREC: what this path adds to the session's own
// scheduling budget.
func (t *mqttQoS2WinTable) publishing() int {
	t.audit()
	return t.tally.publishing
}

// inherit takes over what the table t replaces knew about finished sources, for the same generation:
// an offer dispatched before the resume can still arrive after it. A source the predecessor settled
// and the accepted record no longer names had its omission landed without an answer.
func (t *mqttQoS2WinTable) inherit(old *mqttQoS2WinTable) {
	if old == nil || old.gen != t.gen {
		return
	}
	t.done, t.doneSeqs = old.done, old.doneSeqs
	for k, e := range old.bySource {
		if t.bySource[k] == nil && e.settled && t.remembered(k.jsDur, k.sseq) {
			t.settledOf(k.jsDur).seqs[k.sseq] = struct{}{}
			t.doneSeqs++
		}
	}
}

// charged reports whether e takes a unit of the client's Receive Maximum: from its admission until its
// PUBCOMP or a failed PUBREC (Spec5 [4.9]). The identifier stays taken longer, until the record without
// the entry landed.
func (e *mqttQoS2WinEntry) charged() bool {
	switch e.rec.S {
	case mqttQoS2WinPublish, mqttQoS2WinGivenUp:
		return true
	case mqttQoS2WinReleased:
		return !e.completed
	}
	return false
}

// units is the window's Receive Maximum occupancy.
func (t *mqttQoS2WinTable) units() int {
	t.audit()
	return t.tally.charged
}

// holdsPI reports whether the window owns identifier pi's answers.
func (t *mqttQoS2WinTable) holdsPI(pi uint16) bool {
	e := t.byPI[pi]
	return e != nil && !e.blocked
}

func (t *mqttQoS2WinTable) owesAcks() bool {
	t.audit()
	return len(t.tally.owing) > 0
}

// takeAcks takes every source that may be acknowledged now.
func (t *mqttQoS2WinTable) takeAcks() []*mqttQoS2WinEntry {
	t.audit()
	if t.stopped {
		return nil
	}
	t.looked += len(t.tally.owing)
	out := make([]*mqttQoS2WinEntry, 0, len(t.tally.owing))
	for e := range t.tally.owing {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b *mqttQoS2WinEntry) int { return cmp.Compare(a.rec.Q, b.rec.Q) })
	for _, e := range out {
		e.settling = true
		t.changed(e)
	}
	return out
}

// acknowledged takes the outcome of the acknowledgement of e's source that takeAcks began.
func (t *mqttQoS2WinTable) acknowledged(e *mqttQoS2WinEntry, confirmed bool) {
	e.settling = false
	e.acked, e.ackFailed, e.ackAgain = confirmed, !confirmed, false
	t.changed(e)
	t.settle(e)
}

// awaitsConsumer reports whether e waits for something only its source's consumer can show.
func (e *mqttQoS2WinEntry) awaitsConsumer() bool {
	return !e.settled && (e.acked || e.ackFailed)
}

func (t *mqttQoS2WinTable) owesObservation() bool {
	t.audit()
	return t.doneSeqs >= mqttQoS2WinSettledMax || t.tally.awaits > 0
}

// observations is the durables to read, the entries that wait for that read, and those among them whose
// acknowledgement was confirmed. At the bound of the finished sources every durable that has some is read,
// so a floor read long ago cannot keep a message out that holds the floor.
func (t *mqttQoS2WinTable) observations() (durs []string, waiting, confirmed []*mqttQoS2WinEntry) {
	seen := map[string]bool{}
	add := func(dur string) {
		if !seen[dur] {
			seen[dur] = true
			durs = append(durs, dur)
		}
	}
	for _, e := range t.all() {
		if e.awaitsConsumer() {
			add(e.rec.U)
			waiting = append(waiting, e)
			if e.acked {
				confirmed = append(confirmed, e)
			}
		}
	}
	if t.doneSeqs >= mqttQoS2WinSettledMax {
		for dur, d := range t.done {
			if len(d.seqs) > 0 {
				add(dur)
			}
		}
	}
	return durs, waiting, confirmed
}

// allowAcksAgain lets the acknowledgements without a confirmation be sent again.
func (t *mqttQoS2WinTable) allowAcksAgain() {
	for _, e := range t.all() {
		if e.ackFailed {
			e.ackFailed, e.ackAgain = false, true
			t.changed(e)
		}
	}
}

func (t *mqttQoS2WinTable) unsettled() int {
	n := 0
	for _, e := range t.all() {
		if !e.settled {
			n++
		}
	}
	return n
}
