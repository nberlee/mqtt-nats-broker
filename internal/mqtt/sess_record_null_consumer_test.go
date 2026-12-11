package mqtt

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A Cons entry mapped to null is a shape no broker creates from valid session state, and the
// record decode refuses it, so every typed reader meets it through its undecodable-record arm
// (issue #235). The cons map itself may be absent, empty or null: that promises no consumer
// and decodes as before.
//
// Mutations: remove the nil check, or drop the entry instead of refusing, and the refused
// rows decode; drop the reset and a refused row leaves content in the receiver; decode into a
// zero temporary and assign it, and the pre-seeded field is lost.
func TestSessionRecordDecodeRefusesANullConsumerEntry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		body    string
		refused string // the sid the refusal must name; empty when the body decodes
	}{
		{name: "one null entry", body: `{"id":"c","cons":{"a/b":null}}`, refused: "a/b"},
		{name: "a null entry beside a valid one",
			body: `{"id":"c","cons":{"a/b":{"durable_name":"d"},"x/y":null}}`, refused: "x/y"},
		{name: "cons absent", body: `{"id":"c"}`},
		{name: "cons empty", body: `{"id":"c","cons":{}}`},
		{name: "cons null", body: `{"id":"c","cons":null}`},
		{name: "a plain entry", body: `{"id":"c","cons":{"a/b":{"durable_name":"d"}}}`},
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
					t.Fatalf("a record with no null consumer entry must decode: %v", err)
				}
				if ps.ID != "c" {
					t.Fatalf("decoded ID %q", ps.ID)
				}
				return
			}
			if err == nil {
				t.Fatalf("a null consumer entry decoded: %+v", ps)
			}
			if !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("the refusal must name the null entry %q: %v", tc.refused, err)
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
