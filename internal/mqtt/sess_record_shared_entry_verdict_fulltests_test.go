//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"testing"
)

// A release verdict is durable authority: an executor reads it from the stored record and
// closes, then releases, the acquisition it names. A record carrying a shared group consumer in
// Cons is a shape this broker never writes, so it authorizes nothing, and neither verdict
// executor may act on the AcqReleases it carries: not the sweep, and not the owner's kick.
//
// Each arm saves the rig's membership removal with its release verdict, as an UNSUBSCRIBE does,
// then (in a refused arm) rewrites the record with one shared-marked entry in Cons. The control arm executes the same verdict from the unmodified record,
// so the refused arm's untouched acquisition is the refusal and nothing else.
//
// Mutations: remove the decode's shared-entry refusal and both executors release from every
// refused arm; drop any one mark and its row releases.
func TestReleaseVerdictsAreNotExecutedFromAnUnsupportedRecord(t *testing.T) {
	for _, exec := range []struct {
		name string
		run  func(r *testSharedAdmitRig, gen string)
	}{
		{name: "the verdict sweep", run: func(r *testSharedAdmitRig, _ string) {
			srv := r.e.asm.server()
			r.e.asm.sweepAcqReleaseVerdicts(srv)
			r.e.asm.sweepAcqReleaseVerdicts(srv)
		}},
		{name: "the owner's kick", run: func(r *testSharedAdmitRig, gen string) {
			r.e.sess.executeDurableVerdicts(gen)
		}},
	} {
		for _, tc := range []struct {
			name   string
			entry  func(r *testSharedAdmitRig) (sid string, cc map[string]any)
			member string // one more top-level member of the record, instead of a Cons entry
			refuse bool
		}{
			// Each refused row carries exactly one of the three marks.
			{name: "a DeliverGroup under a plain sid", refuse: true,
				entry: func(r *testSharedAdmitRig) (string, map[string]any) {
					return "plain/topic", map[string]any{"durable_name": "d", "deliver_group": "q"}
				}},
			{name: "a shared sid with an empty DeliverGroup", refuse: true,
				entry: func(r *testSharedAdmitRig) (string, map[string]any) {
					return r.key, map[string]any{"durable_name": "d"}
				}},
			{name: "a group durable under a plain sid", refuse: true,
				entry: func(r *testSharedAdmitRig) (string, map[string]any) {
					return "plain/topic", map[string]any{"durable_name": r.dur}
				}},
			// The state of the removed shared QoS 2 experiment is refused by the same decode, and
			// its references-only reading (mqttRetiredSessionReferences) must not reach an executor.
			{name: "a member of the removed shared QoS 2 experiment", refuse: true, member: "q2affgen"},
			{name: "control: the record as saved"},
		} {
			t.Run(exec.name+"/"+tc.name, func(t *testing.T) {
				r := newTestSharedAdmitRig(t, "verdict-unsupported")
				sess := r.e.sess
				// The release verdict rides the save that removes the membership, as an
				// UNSUBSCRIBE records it: the ledger acquisition stays live until an executor
				// releases it.
				sess.mu.Lock()
				m, ok := sess.sharedSubs[r.key]
				if !ok {
					sess.mu.Unlock()
					t.Fatalf("fixture: the rig holds no membership for %q", r.key)
				}
				delete(sess.sharedSubs, r.key)
				sess.addAcqReleaseVerdictsLocked(r.key, m)
				gen := sess.gen
				sess.mu.Unlock()
				if err := testSessSave(t, sess); err != nil {
					t.Fatalf("persisting the membership removal and its verdict: %v", err)
				}
				if _, listed := r.ledger(t).lists(r.acq.Acq); !listed {
					t.Fatal("fixture: the acquisition is not live before any executor ran")
				}
				if tc.entry != nil {
					sid, cc := tc.entry(r)
					testRewriteSessionRecordCons(t, r.e, sess.id, sid, cc)
				}
				if tc.member != _EMPTY_ {
					testRewriteSessionRecord(t, r.e, sess.id, func(m map[string]any) { m[tc.member] = "x" })
				}

				exec.run(r, gen)

				l := r.ledger(t)
				_, listed := l.lists(r.acq.Acq)
				if tc.refuse {
					if !listed || l.isClosed(r.acq.Acq) {
						t.Fatalf("a verdict was executed from a record this broker cannot interpret: %+v", l)
					}
					return
				}
				if listed {
					t.Fatalf("the control verdict was not released, so the refused arm proves nothing: %+v", l)
				}
			})
		}
	}
}

// testRewriteSessionRecordCons rewrites a client's stored record with one more Cons entry,
// leaving every other key exactly as stored.
func testRewriteSessionRecordCons(t *testing.T, e *testInflightEnv, clientID, sid string, cc map[string]any) {
	t.Helper()
	testRewriteSessionRecord(t, e, clientID, func(m map[string]any) {
		cons, _ := m["cons"].(map[string]any)
		if cons == nil {
			cons = make(map[string]any)
		}
		cons[sid] = cc
		m["cons"] = cons
	})
}

// testRewriteSessionRecord rewrites a client's stored record through edit, leaving every key it
// does not touch exactly as stored.
func testRewriteSessionRecord(t *testing.T, e *testInflightEnv, clientID string, edit func(m map[string]any)) {
	t.Helper()
	smsg := testLoadRawSessionRecord(t, e, clientID)
	if smsg == nil {
		t.Fatalf("no record for %q to rewrite", clientID)
	}
	var m map[string]any
	if err := json.Unmarshal(smsg.Data, &m); err != nil {
		t.Fatalf("decode the stored record: %v", err)
	}
	edit(m)
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, getHash(clientID), 0, body); err != nil {
		t.Fatalf("store the rewritten record: %v", err)
	}
}
