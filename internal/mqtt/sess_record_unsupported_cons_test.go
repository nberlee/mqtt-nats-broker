package mqtt

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A Cons entry no broker writes from valid session state, a null one or a shared group consumer
// in any of its three marks, is refused by the record decode, so every typed reader meets it
// through its undecodable-record arm (issue #235). The cons map itself may be absent, empty or
// null: that promises no consumer and decodes as before.
//
// Mutations: remove a check, or drop the entry instead of refusing, and its refused rows
// decode; reduce the shared check to the DeliverGroup mark and the other two shared rows
// decode; drop a reset and a refused row leaves content in the receiver; decode into a zero
// temporary and assign it, and the pre-seeded field is lost.
func TestSessionRecordDecodeRefusesAnUnsupportedConsumerEntry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		body    string
		refused string // the sid the refusal must name; empty when the body decodes
	}{
		{name: "one null entry", body: `{"id":"c","cons":{"a/b":null}}`, refused: "a/b"},
		{name: "a null entry beside a valid one",
			body: `{"id":"c","cons":{"a/b":{"durable_name":"d"},"x/y":null}}`, refused: "x/y"},
		{name: "a shared DeliverGroup under a plain sid",
			body: `{"id":"c","cons":{"a/b":{"durable_name":"d","deliver_group":"q"}}}`, refused: "a/b"},
		{name: "a shared sid with an empty DeliverGroup",
			body: `{"id":"c","cons":{"$share/g/t":{"durable_name":"d"}}}`, refused: "$share/g/t"},
		{name: "the level-up companion sid with an empty DeliverGroup",
			body:    `{"id":"c","cons":{"$share/g/t` + mqttMultiLevelSidSuffix + `":{"durable_name":"d"}}}`,
			refused: "$share/g/t"},
		{name: "a group durable under a plain sid",
			body:    `{"id":"c","cons":{"a/b":{"durable_name":"` + mqttSharedConsumerDurablePrefix + `x"}}}`,
			refused: "a/b"},
		{name: "cons absent", body: `{"id":"c"}`},
		{name: "cons empty", body: `{"id":"c","cons":{}}`},
		{name: "cons null", body: `{"id":"c","cons":null}`},
		{name: "a plain entry", body: `{"id":"c","cons":{"a/b":{"durable_name":"d"}}}`},
		// An MQTT 3.1.1 filter "$share.foo" is a plain subscription: its NATS form is
		// "$share//foo", whose empty group no shared key has.
		{name: "a 3.1.1 plain sid that starts with the shared prefix",
			body: `{"id":"c","cons":{"$share//foo":{"durable_name":"d"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Pre-populated with values the input cannot produce, so a refusal that leaves
			// any of them, or any decoded content, is visible.
			ps := &mqttPersistedSession{ID: "seeded", Gen: "seeded-gen",
				Cons: map[string]*ConsumerConfig{"seeded": {Durable: "seeded"}}}
			err := json.Unmarshal([]byte(tc.body), ps)
			if tc.refused == _EMPTY_ {
				if err != nil {
					t.Fatalf("a record with no unsupported consumer entry must decode: %v", err)
				}
				if ps.ID != "c" {
					t.Fatalf("decoded ID %q", ps.ID)
				}
				return
			}
			if err == nil {
				t.Fatalf("an unsupported consumer entry decoded: %+v", ps)
			}
			if !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("the refusal must name the entry %q: %v", tc.refused, err)
			}
			if !reflect.DeepEqual(*ps, mqttPersistedSession{}) {
				t.Fatalf("a refused decode left content a careless reader could act on: %+v", *ps)
			}
		})
	}

	// The decode is in place, as the plain decode is: a field the caller seeded survives an
	// input that omits it.
	t.Run("a pre-seeded field survives an omitted key", func(t *testing.T) {
		t.Parallel()
		ps := &mqttPersistedSession{Origin: "seeded-origin"}
		if err := json.Unmarshal([]byte(`{"id":"c"}`), ps); err != nil {
			t.Fatal(err)
		}
		if ps.Origin != "seeded-origin" || ps.ID != "c" {
			t.Fatalf("the decode replaced the receiver instead of decoding into it: %+v", ps)
		}
	})

	// The refusal is added to the type's decode, so the decode must still carry every field.
	t.Run("a populated record round-trips", func(t *testing.T) {
		t.Parallel()
		want := mqttPersistedSession{
			Origin: "o", ID: "c", Clean: true, Subs: map[string]byte{"a/b": 1},
			NoLocal: []string{"a/b"}, RetainAsPublished: []string{"a/b"}, SubIDs: map[string]int{"a/b": 7},
			Cons:        map[string]*ConsumerConfig{"a/b": {Durable: "d", DeliverSubject: "ds"}},
			SharedSubs:  map[string]mqttSharedMembership{"$share/g/t": testSharedMembership("$share/g/t", 1)},
			AcqReleases: []mqttSharedAcqRef{{Group: "g", Inc: 2, Acq: "a"}},
			PubRel:      &ConsumerConfig{Durable: "p"}, Q2Aff: &ConsumerConfig{Durable: "qa"}, Q2AffGen: "q",
			Gen: mqttNewSessGen(), WID: mqttNewRecordWID(), PWID: mqttNewRecordWID(), VoidedRegs: []string{"n"},
			Drains: map[string]*mqttPersistedDrain{"d/e": {Cons: &ConsumerConfig{Durable: "dd"}, Subject: "s",
				QoS: 1, Started: []mqttPersistedDrainSeq{{Seq: 3}}}},
			Will:           &mqttPersistedWill{Topic: "w"},
			ExpiryInterval: 60, DisconnectedAt: 5,
			Teardown: &mqttSessTeardown{Origin: "o", Nonce: "t", StartedAt: 3},
		}
		b, err := json.Marshal(&want)
		if err != nil {
			t.Fatal(err)
		}
		var got mqttPersistedSession
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round trip changed the record:\n got %+v\nwant %+v", got, want)
		}
	})
}

// Record-driven expiry over an overdue record with a null consumer entry refuses it through
// its undecodable arm and leaves the record exactly as found. Before issue #235 it built a
// transient session from the record and deadlocked discarding it, so the call is bounded:
// a regression fails here rather than hanging the run.
func TestRecordDrivenExpiryLeavesANullConsumerRecordUntouched(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "null-cons-expiry-owner")
	const cid = "null-cons-expiry"
	body := []byte(`{"origin":"` + e.asm.jsa.id + `","id":"` + cid + `","gen":"` + mqttNewSessGen() +
		`","cons":{"a/b":null},"expiry":1,"disconnected":1}`)
	if _, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, getHash(cid), 0, body); err != nil {
		t.Fatalf("store: %v", err)
	}
	before := testLoadRawSessionRecord(t, e, cid)

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.asm.expireSessionFromRecord(e.s, getHash(cid), 0)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("record-driven expiry did not return: it acted on a record with a null consumer entry")
	}

	after := testLoadRawSessionRecord(t, e, cid)
	if after == nil {
		t.Fatal("record-driven expiry deleted a record whose shape this broker does not write")
	}
	if after.Sequence != before.Sequence || !bytes.Equal(after.Data, before.Data) {
		t.Fatalf("record-driven expiry rewrote the record (seq %d -> %d)", before.Sequence, after.Sequence)
	}
}

// Record-driven expiry refuses a record carrying a shared consumer entry and leaves it exactly
// as planted. The record is a due one an expiry would otherwise act on, at its client's serving
// generation: the control arm, a plain entry, is claimed or deleted, and without the refusal the
// empty-DeliverGroup entry would go to clear() as session-private and its group durable be
// deleted outright. Serial, on the quiet record-expiry env, so only the explicit call acts.
//
// Mutation: remove the decode's shared-entry refusal and the refused arms are claimed.
func TestRecordDrivenExpiryRefusesASharedConsumerRecord(t *testing.T) {
	for i, tc := range []struct {
		name   string
		cons   map[string]*ConsumerConfig
		refuse bool
	}{
		{name: "a shared group consumer with its DeliverGroup", refuse: true,
			cons: map[string]*ConsumerConfig{"$share/grp/topic": {Durable: "d", DeliverGroup: "$mqttshare.x"}}},
		{name: "an empty-DeliverGroup shared entry", refuse: true,
			cons: map[string]*ConsumerConfig{"$share/grp/topic": {Durable: "d"}}},
		{name: "control: a plain entry",
			cons: map[string]*ConsumerConfig{"plain/topic": {Durable: "d"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewRecordExpiryEnv(t)
			cid := "shared-cons-expiry-" + strconv.Itoa(i)
			al := e.asm.jsa.loadOutboundAuthority(cid, e.asm.sessStreamEpoch)
			if al.status == mqttOutboundAbsent {
				testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, cid, e.asm.sessStreamEpoch, mqttNewInflightNonce(),
					_EMPTY_, mqttNewInflightNonce(), false, mqttClosingTargets{}, false)
				al = e.asm.jsa.loadOutboundAuthority(cid, e.asm.sessStreamEpoch)
			}
			if al.rec == nil {
				t.Fatalf("fixture: %q has no serving authority: %v", cid, al.status)
			}
			body, err := json.Marshal(&mqttPersistedSession{Origin: "remote", ID: cid, Gen: al.rec.Gen,
				WID: mqttNewRecordWID(), Cons: tc.cons, ExpiryInterval: 1, DisconnectedAt: 1})
			if err != nil {
				t.Fatal(err)
			}
			seq := e.plantRaw(t, cid, body)

			e.asm.expireSessionFromRecord(e.s, getHash(cid), 0)

			after := testLoadRawSessionRecord(t, e.testInflightEnv, cid)
			unchanged := after != nil && after.Sequence == seq && bytes.Equal(after.Data, body)
			if !tc.refuse {
				if unchanged {
					t.Fatal("expiry left the plain record untouched, so the refused arms' survival proves nothing")
				}
				return
			}
			if !unchanged {
				t.Fatal("record-driven expiry deleted, claimed or rewrote a record whose shape this broker " +
					"cannot interpret: refusing means leaving it exactly as planted")
			}
		})
	}
}
