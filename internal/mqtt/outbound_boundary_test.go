//go:build mqtt_fulltests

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
	"encoding/json"
	"testing"
)

// Every claim about STORED state is checked against the store, at the write boundary.
//
// This file is one class, not three tests. Three separate findings had the same shape — the
// exchange's phase-only guarantee, the authority's predecessor, the resource's zero dependency
// count — and in each the rule was enforced by the helper that COMPOSED the transition. A
// helper is optional. Every check a transition can make about itself still passes for a body
// substituted after it was built, and the CAS passes because the sequence is right, so the
// guarantee held only for callers that chose to use the builder.

// TestResourceReleaseMustProveTheObligationEnded is the whole meaning of a deletion
// authorization, and the correction to the version that only counted.
//
// A COUNT CAN BE DRAINED BY TRANSITIONS THAT ENDED NOTHING. "One fewer" is an assertion; a
// caller stepping it down one at a time reaches zero with every obligation still outstanding,
// and then authorizes deleting the copy those obligations would be replayed from. A NAMED edge can be
// removed only by proving THAT obligation reached its end, and only once, because the second attempt
// names something the list no longer holds.
func TestResourceReleaseMustProveTheObligationEnded(t *testing.T) {
	e, done := testNewEnv(t, "f105-res-boundary")
	defer done()

	e.bootstrap(t, "txn-1")
	// TWO obligations, each depending on the copy it replays.
	a, incA := testAdmitStored(t, e, "a", 7, 1)
	b, incB := testAdmitStored(t, e, "b", 8, 1)
	held, heldSeq := testBoundaryLoadResource(t, e, incA)
	if len(held.Deps) != 1 || held.Deps[0].Nonce != a {
		t.Fatalf("the copy's resource is needed by %v, want its obligation %q", held.Deps, a)
	}

	// (1) A PREMATURE RELEASE IS REFUSED. The exchange has not ended.
	testRequireRefusal(t, testReleaseDependency(t, e, incA, a, "txn-early"), "has not ended")

	// (2) AN ASSERTED ZERO IS REFUSED — the shape the count-only version admitted, and the
	// shape a caller reaches by writing the body directly rather than through a helper.
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	lying := *held
	// An EMPTY list, not a nil one: a nil marshals to null and is refused by the record's
	// own shape, which would mask the rule under test.
	lying.State, lying.AuthTxn, lying.Deps = mqttResourceDeleteAuthorized, "txn-lie", []mqttResourceEdge{}
	body, merr := json.Marshal(&lying)
	if merr != nil {
		t.Fatalf("marshalling the substituted resource: %v", merr)
	}
	sneak := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{
			ID: e.id, Epoch: e.epoch, Txn: "txn-lie", Scope: al.rec.Gen, Op: "op-lie",
			Kind: mqttTransitionDisposeResource, PrevTxn: al.rec.OwnerTxn, Rev: al.rec.Rev + 1,
			Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn,
		},
		Prev: al.rec, PrevSeq: al.seq,
		Auth: &mqttOutboundAuthority{
			ID: e.id, Epoch: e.epoch, Gen: al.rec.Gen, Tenure: al.rec.Tenure,
			State: al.rec.State, Rev: al.rec.Rev + 1, Txn: "txn-lie", OwnerTxn: al.rec.OwnerTxn,
			Life: mqttLifeOf(al.rec),
		},
		Extra: []mqttTransitionMember{{
			subj:   mqttResourceSubject(getHash(e.id), testGen, incA),
			expect: heldSeq, body: body,
		}},
	}
	if _, cerr := e.asm.jsa.commitAuthorityTransition(sneak); cerr == nil {
		t.Fatalf("a deletion was authorized by dropping a live obligation from the list")
	}

	// (3) AN EDGE MAY NOT BE ASSERTED EITHER. Adding a name this transition does not admit
	// would let a caller pin a resource undeletable forever.
	al = e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	inflated := *held
	inflated.Deps = append(append([]mqttResourceEdge{}, held.Deps...),
		mqttResourceEdge{Nonce: mqttNewInflightNonce(), Role: mqttRoleRetainedMaterial})
	ibody, _ := json.Marshal(&inflated)
	pin := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{
			ID: e.id, Epoch: e.epoch, Txn: "txn-pin", Scope: al.rec.Gen, Op: "op-pin",
			Kind: mqttTransitionDisposeResource, PrevTxn: al.rec.OwnerTxn, Rev: al.rec.Rev + 1,
			Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn,
		},
		Prev: al.rec, PrevSeq: al.seq,
		Auth: &mqttOutboundAuthority{
			ID: e.id, Epoch: e.epoch, Gen: al.rec.Gen, Tenure: al.rec.Tenure,
			State: al.rec.State, Rev: al.rec.Rev + 1, Txn: "txn-pin", OwnerTxn: al.rec.OwnerTxn,
			Life: mqttLifeOf(al.rec),
		},
		Extra: []mqttTransitionMember{{
			subj:   mqttResourceSubject(getHash(e.id), testGen, incA),
			expect: heldSeq, body: ibody,
		}},
	}
	if _, cerr := e.asm.jsa.commitAuthorityTransition(pin); cerr == nil {
		t.Fatalf("a dependency was asserted for an obligation this transition does not admit")
	}

	// (4) FINISH ONE OBLIGATION, and only its edge may go. The other one's ending is nobody's to assert.
	testFinishExchange(t, e, a)
	testRequireRefusal(t, testReleaseDependency(t, e, incB, b, "txn-wrong"), "has not ended")

	// (5) The ending alone released nothing, and the resource is not authorizable while its edge stands.
	testSealCopy(t, e, incA)
	cur, curSeq := testBoundaryLoadResource(t, e, incA)
	if len(cur.Deps) != 1 || cur.Deps[0].Nonce != a {
		t.Fatalf("the copy's resource is needed by %v, want the ended obligation until it is released", cur.Deps)
	}
	al = e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if _, aerr := mqttAuthorizeDeletionTransition(al.rec, al.seq, "txn-auth-early", "op-auth",
		cur, curSeq); aerr == nil {
		t.Fatalf("a deletion was authorized while the resource still lists an obligation")
	}

	// (6) The ended obligation's edge is released ONCE, and only then does the authorization win.
	if err := testReleaseDependency(t, e, incA, a, "txn-rel-a"); err != nil {
		t.Fatalf("releasing the finished obligation's dependency: %v", err)
	}
	if err := testReleaseDependency(t, e, incA, a, "txn-rel-a2"); err == nil {
		t.Fatalf("one obligation's dependency was released twice")
	}
	if last, _ := testBoundaryLoadResource(t, e, incA); len(last.Deps) != 0 {
		t.Fatalf("the release did not remove the last edge: %v", last.Deps)
	}
	if _, cerr := e.asm.jsa.opAuthorizeDeletion(e.id, e.epoch, "txn-auth", "op-auth", testGen, incA); cerr != nil {
		t.Fatalf("authorizing the sealed, released copy was refused: %v", cerr)
	}
	done2, doneSeq := testBoundaryLoadResource(t, e, incA)
	if !mqttResourceDeletable(done2) {
		t.Fatalf("the resource is not deletable after a won authorization: state %d", done2.State)
	}

	// (7) Nothing may be added or resurrected afterwards.
	for name, mutate := range map[string]func(r *mqttOutboundResource){
		"adding a dependency after authorization": func(r *mqttOutboundResource) {
			r.Deps = []mqttResourceEdge{{
				Nonce: mqttNewInflightNonce(), Role: mqttRoleRetainedMaterial,
			}}
		},
		"dropping the dependent list entirely": func(r *mqttOutboundResource) {
			r.Deps = nil
		},
		"resurrecting it to live": func(r *mqttOutboundResource) {
			r.State, r.AuthTxn = mqttResourceLive, _EMPTY_
		},
		"re-authorizing under another transition": func(r *mqttOutboundResource) {
			r.AuthTxn = "txn-someone-else"
		},
	} {
		al = e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		m := *done2
		mutate(&m)
		mbody, _ := json.Marshal(&m)
		bad := &mqttAuthorityTransition{
			Attempt: &mqttTransitionAttempt{
				ID: e.id, Epoch: e.epoch, Txn: "txn-after", Scope: al.rec.Gen, Op: "op-after",
				Kind: mqttTransitionDisposeResource, PrevTxn: al.rec.OwnerTxn, Rev: al.rec.Rev + 1,
				Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn,
			},
			Prev: al.rec, PrevSeq: al.seq,
			Auth: &mqttOutboundAuthority{
				ID: e.id, Epoch: e.epoch, Gen: al.rec.Gen, Tenure: al.rec.Tenure,
				State: al.rec.State, Rev: al.rec.Rev + 1, Txn: "txn-after", OwnerTxn: al.rec.OwnerTxn,
				Life: mqttLifeOf(al.rec),
			},
			Extra: []mqttTransitionMember{{
				subj:   mqttResourceSubject(getHash(e.id), testGen, incA),
				expect: doneSeq, body: mbody,
			}},
		}
		if _, cerr := e.asm.jsa.commitAuthorityTransition(bad); cerr == nil {
			t.Fatalf("an authorized resource was mutated by %s", name)
		}
	}
}

// testBoundaryLoadResource reads one resource as it durably stands, with its sequence.
func testBoundaryLoadResource(t *testing.T, e *testOutboundEnv, inc string) (*mqttOutboundResource, uint64) {
	t.Helper()
	msg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName,
		mqttResourceSubject(getHash(e.id), testGen, inc))
	if err != nil {
		t.Fatalf("loading resource %q: %v", inc, err)
	}
	r, derr := mqttDecodeOutboundResource(msg.Data, e.id, e.epoch, testGen, inc)
	if derr != nil {
		t.Fatalf("decoding resource %q: %v", inc, derr)
	}
	return r, msg.Sequence
}
