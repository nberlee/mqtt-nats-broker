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
	"cmp"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

// qos2WinCounted is what the tally has to say, from a look at every entry.
type qos2WinCounted struct {
	publishing, charged   int
	awaits, blocked       bool
	owing, unsent, writes []uint16 // identifiers, ascending
}

func qos2WinCount(w *mqttQoS2WinTable) (n qos2WinCounted) {
	for pi, e := range w.byPI {
		if e.rec.S == mqttQoS2WinPublish || e.rec.S == mqttQoS2WinGivenUp {
			n.publishing++
		}
		if e.charged() {
			n.charged++
		}
		n.awaits, n.blocked = n.awaits || e.awaitsConsumer(), n.blocked || e.blocked
		if e.owesAck() {
			n.owing = append(n.owing, pi)
		}
		if e.unsent() && !e.gone {
			n.unsent = append(n.unsent, pi)
		}
		if e.writes(false) {
			n.writes = append(n.writes, pi)
		}
	}
	slices.Sort(n.owing)
	slices.Sort(n.unsent)
	slices.Sort(n.writes)
	return n
}

// qos2WinTallied is the same, as the table answers it.
func qos2WinTallied(w *mqttQoS2WinTable) qos2WinCounted {
	n := qos2WinCounted{publishing: w.publishing(), charged: w.units(), awaits: w.tally.awaits > 0, blocked: w.hasBlocked()}
	for e := range w.tally.owing {
		n.owing = append(n.owing, e.rec.P)
	}
	slices.Sort(n.owing)
	if w.owesAcks() != (len(n.owing) > 0) {
		n.owing = append(n.owing, 0) // never an identifier: the two answers of the table disagree
	}
	// What the two questions about order look through, each under its own durable: an entry left in there
	// costs every later question a look, and one under another durable answers for the wrong subscription.
	named := func(g mqttQoS2WinByDurable) (pis []uint16) {
		for dur, s := range g {
			for e := range s {
				if e.rec.U != dur || len(s) == 0 {
					pis = append(pis, 0)
				}
				pis = append(pis, e.rec.P)
			}
		}
		slices.Sort(pis)
		return pis
	}
	n.unsent, n.writes = named(w.tally.unsent), named(w.tally.writes)
	return n
}

// The tally says of the window what a look at every entry says, after every step an exchange, a connection, a
// consumer and a record can take, in any order: the questions of a packet are answered from it alone.
func TestQoS2WindowTallyCountsEveryEntryAsItStands(t *testing.T) {
	for seed := uint64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 332))
			w, on, durs := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}, []string{"a", "b", "c"}
			var next uint64
			// Some of it is restored, blocked until judged, as a resume leaves it.
			for range 40 {
				next++
				rec := mqttQoS2WindowEntry{S: []string{mqttQoS2WinPublish, mqttQoS2WinReleased, mqttQoS2WinEnded}[rng.IntN(3)],
					P: uint16(next), N: mqttNewInflightNonce(), U: durs[rng.IntN(3)], Q: next, D: next}
				if rec.S == mqttQoS2WinReleased {
					rec.O = next
				}
				w.restore(rec, "reply", rng.IntN(2) == 0)
			}
			// By the seed alone, so that a failure comes again: a map gives its entries in no order.
			all := func() (es []*mqttQoS2WinEntry) {
				for _, pi := range slices.Sorted(maps.Keys(w.byPI)) {
					es = append(es, w.byPI[pi])
				}
				return es
			}
			pick := func() *mqttQoS2WinEntry {
				if es := all(); len(es) > 0 {
					return es[rng.IntN(len(es))]
				}
				return nil
			}
			met := map[string]bool{} // what the run came by: an answer that never differed proves nothing
			var acking [][]*mqttQoS2WinEntry
			for step := range 6000 {
				e := pick()
				var blocked []*mqttQoS2WinEntry
				for _, x := range all() {
					if x.blocked {
						blocked = append(blocked, x)
					}
				}
				switch op := rng.IntN(16); {
				case op < 3:
					next++
					w.admit(uint16(next), mqttNewInflightNonce(), durs[rng.IntN(3)], next, next, "reply", &mqttQoS2WinFrame{})
				case op == 3:
					qos2WinLand(t, w)
				case e == nil:
				case op == 4: // its PUBLISH is being written, as the writer marks it
					e.sending, e.sentOn = true, on
					w.changed(e)
				case op == 5: // and was written, or was not
					e.sending = false
					if rng.IntN(4) == 0 && e.rec.S == mqttQoS2WinPublish {
						e.sentOn = nil
					} else {
						e.frame = nil
					}
					w.changed(e)
				case op == 6:
					w.pubrec(e.rec.P, on, rng.IntN(8) == 0)
				case op == 7: // its PUBREL is started
					if e.pubrels > 0 {
						e.pubrels--
						e.debt++
					}
				case op == 8:
					w.pubcomp(e.rec.P)
				case op == 9: // the acknowledger takes what is owed, and its answers come some steps later
					if len(acking) == 0 || rng.IntN(2) == 0 {
						batch := w.takeAcks()
						// In the order of the sources, whatever order the tally keeps them in.
						if !slices.IsSortedFunc(batch, func(a, b *mqttQoS2WinEntry) int { return cmp.Compare(a.rec.Q, b.rec.Q) }) {
							t.Fatalf("step %d: the sources to acknowledge are not in their order", step)
						}
						met["several sources to acknowledge at once"] = met["several sources to acknowledge at once"] || len(batch) > 4
						acking = append(acking, batch)
						break
					}
					for _, a := range acking[0] {
						w.acknowledged(a, rng.IntN(5) != 0)
					}
					acking = acking[1:]
				case op == 10:
					w.observedFloor(durs[rng.IntN(3)], uint64(rng.IntN(int(next)+1)))
				case op == 11:
					w.allowAcksAgain()
				case op == 12:
					switch rng.IntN(6) {
					case 0:
						w.withdraw(durs[rng.IntN(3)])
					case 1:
						w.letGoOfConn()
					case 2:
						w.relieve([]*mqttQoS2WinEntry{e})
					case 3:
						if rng.IntN(20) == 0 {
							w.consumerGone(durs[rng.IntN(3)])
						}
					default:
						w.refuse(e)
					}
				case op == 13: // the identifiers of some are free again
					for _, x := range all() {
						if x.blocked && rng.IntN(8) == 0 {
							w.unblock(x)
						}
					}
				case op == 14: // a read of its message: absent, or the payload again
					if e.unsent() && e.frame == nil {
						if rng.IntN(2) == 0 {
							e.gone = true
							w.changed(e)
						} else {
							w.take(e, &mqttQoS2WinFrame{})
						}
					}
				default:
					e.absent = true
					w.settle(e)
				}
				want, got := qos2WinCount(w), qos2WinTallied(w)
				if want.publishing != got.publishing || want.charged != got.charged || want.awaits != got.awaits ||
					want.blocked != got.blocked || !slices.Equal(want.owing, got.owing) ||
					!slices.Equal(want.unsent, got.unsent) || !slices.Equal(want.writes, got.writes) {
					t.Fatalf("step %d: the tally says %+v, the entries say %+v", step, got, want)
				}
				dur, sseq, fenced := durs[rng.IntN(3)], uint64(rng.IntN(int(next)+2)), rng.IntN(2) == 0
				var later, before bool
				for _, x := range w.byPI {
					if x.rec.U == dur && x.rec.Q < sseq {
						later, before = later || (x.unsent() && !x.gone), before || x.writes(fenced)
					}
				}
				met["a source to acknowledge"] = met["a source to acknowledge"] || len(want.owing) > 0
				met["none to acknowledge"] = met["none to acknowledge"] || len(want.owing) == 0
				met["a wait for a consumer"] = met["a wait for a consumer"] || want.awaits
				met["no wait for a consumer"] = met["no wait for a consumer"] || !want.awaits
				met["a blocked entry"] = met["a blocked entry"] || want.blocked
				met["no blocked entry"] = met["no blocked entry"] || !want.blocked
				met["an earlier unsent exchange"] = met["an earlier unsent exchange"] || later
				met["an earlier unwritten PUBLISH"] = met["an earlier unwritten PUBLISH"] || before
				met["a unit without a PUBLISH owed"] = met["a unit without a PUBLISH owed"] || want.charged > want.publishing
				met["an entry without a unit"] = met["an entry without a unit"] || want.charged < len(w.byPI)
				met["an entry that left"] = met["an entry that left"] || (e != nil && !w.owns(e))
				// The one kind an entry can leave the table with: it is over, and its identifier was never judged.
				met["a blocked entry that left"] = met["a blocked entry that left"] ||
					slices.ContainsFunc(blocked, func(x *mqttQoS2WinEntry) bool { return !w.owns(x) })
				// Which subscriptions it names, a lingering entry's too: a drain waits for the last one to leave.
				names := map[string]int{}
				for _, x := range w.byPI {
					names[x.rec.U]++
					met["a lingering entry"] = met["a lingering entry"] || x.lingering
				}
				if !maps.Equal(names, w.tally.names) {
					t.Fatalf("step %d: the tally names %v, the entries name %v", step, w.tally.names, names)
				}
				for _, d := range []string{"a", "b", "c", "never"} {
					if got := w.holdsDurable(d); got != (names[d] > 0) {
						t.Fatalf("step %d: whether the window names %s: the table says %v, the entries say %v", step, d, got, names[d] > 0)
					}
				}
				if got := w.holdsLater(dur, sseq); got != later {
					t.Fatalf("step %d: an earlier unsent exchange of %s before %d: the table says %v, the entries say %v", step, dur, sseq, got, later)
				}
				if got := w.writesBefore(dur, sseq, fenced); got != before {
					t.Fatalf("step %d: an earlier unwritten PUBLISH of %s before %d (fenced %v): the table says %v, the entries say %v", step, dur, sseq, fenced, got, before)
				}
			}
			for _, what := range []string{"a source to acknowledge", "none to acknowledge", "a wait for a consumer",
				"no wait for a consumer", "a blocked entry", "no blocked entry", "an earlier unsent exchange",
				"an earlier unwritten PUBLISH", "a unit without a PUBLISH owed", "an entry without a unit", "an entry that left",
				"a blocked entry that left", "several sources to acknowledge at once", "a lingering entry"} {
				if !met[what] {
					t.Errorf("the steps never came by %s", what)
				}
			}
		})
	}
}

// The window names a subscription as long as one of its entries stands, one that lingers too, and no longer.
// A drain of that subscription waits for exactly that (fastHeldDurableLocked), and asks at every settled
// QoS 1 delivery: the random steps above never take a subscription's last entry away, these do.
func TestQoS2WindowNamesASubscriptionUntilItsLastEntryLeft(t *testing.T) {
	w, on := mqttNewQoS2WinTable("ten", "gen"), &mqttConnBinding{}
	w.admit(9, mqttNewInflightNonce(), "other", 9, 9, "reply", &mqttQoS2WinFrame{})
	first, second := qos2WinAdmit(w, 1, 1), qos2WinAdmit(w, 2, 2)
	if !w.holdsDurable("dur") || !w.holdsDurable("other") || w.holdsDurable("never") {
		t.Fatalf("names %v: two subscriptions have entries, and a third has none", w.tally.names)
	}
	qos2WinFinish(t, w, first, on)
	if _, freed := qos2WinLand(t, w); !freed || !w.holdsDurable("dur") {
		t.Fatal("the first of two entries left, and its subscription is not named by the second")
	}
	// The second lingers: its PUBREC came again while the record without it was on its way.
	qos2WinFinish(t, w, second, on)
	s := w.snapshot()
	w.pubrec(2, on, false)
	if w.landedNow(s) || !second.lingering || !w.holdsDurable("dur") {
		t.Fatal("an entry that lingers does not name its subscription")
	}
	second.pubrels, second.debt = 0, 1
	if _, freed := w.pubcomp(2); !freed || w.holdsDurable("dur") {
		t.Fatal("the subscription is named although its last entry left")
	}
	if _, kept := w.tally.names["dur"]; kept || len(w.tally.names) != 1 || !w.holdsDurable("other") {
		t.Fatalf("names %v: a subscription without an entry is kept, or another's count changed", w.tally.names)
	}
}

// What a packet asks the window costs the same whatever the window holds: an offer, a PUBREC and a PUBCOMP
// look at no entry but their own, with a thousand exchanges standing beside them. The walks that are left
// belong to a record write, a read of the consumers and the end of a connection. With a walk for each question
// the session's lock was held for a look at every entry several times per packet, and a delivery cost the more
// the more were open.
func TestQoS2WindowAPacketLooksAtNoOtherEntry(t *testing.T) {
	const standing = 1000
	r := newTestOrderRig(t, _EMPTY_, 4*standing)
	r.openFastRoute()
	if r.c.outBind == nil {
		r.c.outBind = &mqttConnBinding{}
	}
	// None of its goroutines runs: the steps that are theirs are taken here.
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", r.sess.gen), cc: r.c, open: true, confirmed: make(chan struct{}, 1),
		writing: true, reading: true, observing: true, acking: mqttQoS2WinAckers}
	r.sess.mu.Lock()
	r.sess.win = w
	r.sess.mu.Unlock()
	for q := uint64(1); q <= standing; q++ {
		if !r.offer(q, 1, mqttRouteWindow) {
			t.Fatalf("fixture: source %d was not admitted", q)
		}
	}
	// A mix of what stands in a busy window: written and unanswered, released, and finished but not settled.
	r.sess.mu.Lock()
	qos2WinLand(t, w.t)
	var sent, released []*mqttQoS2WinEntry
	for _, e := range w.t.byPI {
		switch e.rec.Q % 4 {
		case 0: // its PUBLISH waits for the writer
		default:
			e.sentOn, e.frame = r.c.outBind, nil
			w.t.changed(e)
			sent = append(sent, e)
		}
	}
	for _, e := range sent {
		if e.rec.Q%4 >= 2 {
			w.t.pubrec(e.rec.P, r.c.outBind, false)
			released = append(released, e)
		}
	}
	qos2WinLand(t, w.t)
	for _, e := range released {
		e.pubrels, e.debt = 0, 1 // its PUBREL is out
		if e.rec.Q%4 == 3 {
			w.t.pubcomp(e.rec.P)
		}
	}
	for _, e := range w.t.takeAcks() {
		w.t.acknowledged(e, true) // confirmed, and the floor has not been read: it waits for its consumer
	}
	var answers, completes *mqttQoS2WinEntry
	for _, e := range sent {
		switch {
		case e.rec.S == mqttQoS2WinPublish && answers == nil:
			answers = e
		case e.rec.S == mqttQoS2WinReleased && !e.completed && completes == nil:
			completes = e
		}
	}
	if answers == nil || completes == nil || !w.t.owesObservation() || w.t.publishing() < standing/4 {
		t.Fatal("fixture: the window does not hold the mix the test is about")
	}
	before := w.t.looked
	r.sess.mu.Unlock()

	look := func(what string, most int, step func()) {
		t.Helper()
		r.sess.mu.Lock()
		step()
		looked := w.t.looked - before
		before = w.t.looked
		r.sess.mu.Unlock()
		if looked > most {
			t.Errorf("%s looked at %d entries of the %d, want at most %d", what, looked, len(w.t.byPI), most)
		}
	}
	if !r.offer(standing+1, 1, mqttRouteWindow) {
		t.Fatal("the offer of one more source was not admitted")
	}
	look("the offer of a QoS 2 message", 0, func() {})
	look("the room a QoS 1 offer asks for", 0, func() { _, _ = r.sess.capacityAvailableLocked(), r.sess.receiveMaxOccupancyLocked() })
	look("a QoS 1 offer of a subscription without a delivery here", 0, func() { r.sess.windowOwesBeforeLocked("another", standing+2) })
	// Of its own subscription it meets one that is still to be written, and needs no second.
	look("a QoS 1 offer behind the window's unwritten ones", 1, func() {
		if !r.sess.windowOwesBeforeLocked(r.dur, standing+2) {
			t.Error("the offer is not held behind the unwritten deliveries before it")
		}
	})
	look("a PUBREC", 0, func() {
		if owned, _ := r.sess.windowPubRecLocked(r.c, answers.rec.P, true, false); !owned || answers.rec.S != mqttQoS2WinReleased {
			t.Error("the PUBREC was not taken")
		}
	})
	look("a PUBCOMP", 0, func() {
		if owned, _, _ := r.sess.windowPubCompLocked(r.c, completes.rec.P); !owned || !completes.completed {
			t.Error("the PUBCOMP was not taken")
		}
	})
	look("the question whether an identifier waits for the window", 0, func() { r.sess.maybeCompleteFastRecoveryLocked() })
	// Each settled QoS 1 delivery asks it for every drain that stands (wakeFastHeldDrains).
	look("the question whether the window names a subscription", 0, func() {
		if r.sess.fastHeldDurableLocked("another") {
			t.Error("a subscription without a delivery is held")
		}
		if !r.sess.fastHeldDurableLocked(r.dur) {
			t.Error("the subscription of the window's deliveries is not held")
		}
	})
	// A kick asks these two only while the goroutine they would start is not running, and here all are held to
	// be: each is asked as the kick asks it, of a window where the answer is yes.
	look("the question whether a source is to be acknowledged", 0, func() {
		if !w.t.owesAcks() {
			t.Error("fixture: the completed exchange does not owe its source's acknowledgement")
		}
	})
	look("the question whether a consumer is to be read", 0, func() {
		if !w.t.owesObservation() {
			t.Error("fixture: no confirmed acknowledgement waits for its consumer's floor")
		}
	})
}
