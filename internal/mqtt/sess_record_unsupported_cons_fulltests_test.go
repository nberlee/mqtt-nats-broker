//go:build mqtt_fulltests

package mqtt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// The orphan consumer sweep deletes plain consumers by the ABSENCE of a reference across the
// whole record set, so a record it cannot decode must abort the record walk rather than be
// skipped. Before issue #235 a record with a null consumer entry decoded, and the walk
// dereferenced the entry and panicked; a shared entry is refused by the same decode.
//
// The candidate is a PLAIN durable under a RETIRED name, which the sweep deletes with no
// record referencing it (the control arm proves it does), so a refused arm's survival is the
// abort and nothing else. (A shared-named bystander would prove nothing: the sweep routes
// those to the group-record pass before it walks session records.) Mutations: remove a
// decode check and that arm's walk panics or deletes; drop the entry instead of refusing and
// the walk reads the record as accounted for and deletes the durable.
func TestOrphanConsumerSweepAbortsOnAnUnsupportedConsumerRecord(t *testing.T) {
	t.Parallel()
	for i, tc := range []struct {
		name         string
		cons         string
		wantSurvived bool
	}{
		{name: "a null consumer entry aborts the walk", cons: `{"a/b":null}`, wantSurvived: true},
		{name: "a shared entry aborts the walk", cons: `{"a/b":{"durable_name":"d","deliver_group":"q"}}`,
			wantSurvived: true},
		{name: "control: a valid record lets the sweep delete it", cons: `{"a/b":{"durable_name":"unrelated"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := testNewInflightEnv(t, "unsupported-cons-orphan-"+strconv.Itoa(i))
			cl := testClaimedSourceConsumer(t, e, "null.cons.orphan")
			if step, err := testStepUntil(t, e.sess, testRetireItem(cl), 10); step != mqttReclaimDone {
				t.Fatalf("the retirement did not finish: %v %v", step, err)
			}
			testRequireSourceRetired(t, e, cl.gen, cl.inc, cl.name)
			// A late CREATE leaves a plain consumer under the RETIRED name: an orphan the
			// plain sweep reclaims when no record references it.
			if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttStreamName,
				Config: ConsumerConfig{Durable: cl.name, DeliverSubject: mqttSubPrefix + nuid.Next(),
					AckPolicy: AckExplicit, DeliverPolicy: DeliverNew,
					FilterSubject: mqttStreamSubjectPrefix + "null.cons.orphan"}}); err != nil {
				t.Fatalf("the late CREATE: %v", err)
			}

			const other = "null-cons-orphan-other"
			body := []byte(`{"origin":"` + e.asm.jsa.id + `","id":"` + other + `","gen":"` + mqttNewSessGen() +
				`","cons":` + tc.cons + `,"expiry":60}`)
			if _, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, getHash(other), 0, body); err != nil {
				t.Fatalf("store: %v", err)
			}

			e.asm.sweepOrphanedConsumersBefore(e.s, time.Now().Add(time.Minute))

			if got := testConsumerPresent(t, e, cl.name); got != tc.wantSurvived {
				if tc.wantSurvived {
					t.Fatal("the sweep deleted an unreferenced consumer past a record it cannot decode: " +
						"a delete-by-absence walk must abort on such a record, not skip it")
				}
				t.Fatal("the control sweep left the RETIRED orphan, so the other arm's survival proves nothing")
			}
		})
	}
}

// A CONNECT meeting an OVERDUE record with a null consumer entry is refused and releases its
// client-ID gate. Before issue #235 the restore discarded the record through a transient
// session, panicked under the session lock and deadlocked holding the gate: the CONNECT was
// never answered and every later CONNECT for the client waited out its ownership deadline.
//
// The first overdue record for the client is planted already malformed, in one write, so the
// record watch never sees a valid overdue record it could expire first.
func TestOverdueRecordWithANullConsumerEntryIsRefusedAndReleasesTheGate(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "null-cons-overdue")
	al := e.asm.jsa.loadOutboundAuthority(e.cid, e.asm.sessStreamEpoch)
	if al.status == mqttOutboundAbsent {
		testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, e.cid, e.asm.sessStreamEpoch, mqttNewInflightNonce(),
			_EMPTY_, mqttNewInflightNonce(), false, mqttClosingTargets{}, false)
		al = e.asm.jsa.loadOutboundAuthority(e.cid, e.asm.sessStreamEpoch)
	}
	if al.rec == nil {
		t.Fatalf("fixture: %q has no serving authority: %v", e.cid, al.status)
	}
	body, err := json.Marshal(map[string]any{
		"origin": "remote", "id": e.cid, "gen": al.rec.Gen, "wid": mqttNewRecordWID(),
		"cons":   map[string]any{"a/b": nil},
		"expiry": 1, "disconnected": time.Now().Unix() - 3600,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, e.h, 0, body); err != nil {
		t.Fatalf("plant the record: %v", err)
	}
	before, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.h)
	if err != nil {
		t.Fatalf("load the planted record: %v", err)
	}

	for i := 1; i <= 2; i++ {
		c, _ := e.connect(t, 60)
		testAwaitConnectRefused(t, c)
		c.Close()
		checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
			e.asm.mu.RLock()
			_, held := e.asm.sessLocked[e.cid]
			e.asm.mu.RUnlock()
			if held {
				return fmt.Errorf("CONNECT %d left the client-ID gate held", i)
			}
			return nil
		})
	}

	after, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, e.h)
	if err != nil {
		t.Fatalf("the refused record is gone: %v", err)
	}
	if after.Sequence != before.Sequence || !bytes.Equal(after.Data, before.Data) {
		t.Fatalf("a refused CONNECT rewrote the record (seq %d -> %d)", before.Sequence, after.Sequence)
	}
}
