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
	"strings"
	"testing"
)

// Who owns a retiring generation's cleanup, decided BEFORE the first deletion.
//
// The release gate asks its own question after `deleteTeardownTargets` has run, which is right for
// a RELEASE decision and useless for a DELETION one: by then the consumers would be gone
// whatever the answer. These are about the decision that runs first.

// TestAVacuousGenerationOwnsItsOwnCleanup: with neither closure nor ledger, nothing was
// admitted through the authority, so there is no duty a release could strand and the teardown
// deletes exactly what it deletes today.
func TestAVacuousGenerationOwnsItsOwnCleanup(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-part-vacuous")
	defer cleanup()
	// The generation is the authority's current one (issue #133): vacuous needs positive standing
	// that its records can still stand, never an absence nothing explains.
	auth, _ := e.bootstrap(t, "txn-1")
	gen := auth.Gen
	_, _, pubRelDur := mqttPubRelNames(getHash(e.id), gen)

	target := &mqttTeardownTarget{
		id: e.id, idHash: getHash(e.id), gen: gen,
		durs: []string{"src-vacuous"}, pubRelDur: pubRelDur,
	}
	own, err := e.asm.classifyTeardownGeneration(e.id, e.epoch, gen, target)
	if err != nil {
		t.Fatalf("classifying a generation that admitted nothing: %v", err)
	}
	if own.Class != mqttTeardownOwnerVacuous {
		t.Fatalf("a generation with neither closure nor ledger classified as %v", own.Class)
	}
	own.transfers(target)
	if target.transferLogical {
		t.Fatal("a vacuous generation transferred a cleanup no recovery root carries")
	}
}

// TestADiscardingClosureTransfersItsEnrolledConsumer: a consumer the closed generation enrolled is
// recovery's to delete, and the classification reports none of the target's names as unenrolled.
func TestADiscardingClosureTransfersItsEnrolledConsumer(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-part-discarding")
	defer cleanup()
	gen, enrolled := testDiscardingClose(t, e, "src-enrolled")
	target := &mqttTeardownTarget{
		id: e.id, idHash: getHash(e.id), gen: gen, durs: []string{enrolled[0].Name},
	}
	own, err := e.asm.classifyTeardownGeneration(e.id, e.epoch, gen, target)
	if err != nil {
		t.Fatalf("classifying a discarding closure: %v", err)
	}
	if own.Class != mqttTeardownOwnerDiscarding {
		t.Fatalf("a discarding closure with an enrolled target classified as %v", own.Class)
	}
	if len(own.Unenrolled) != 0 {
		t.Fatalf("the enrolled consumer was reported unenrolled: %v", own.Unenrolled)
	}
	own.transfers(target)
	if !target.transferLogical {
		t.Fatal("the enrolled consumer was not transferred to recovery")
	}
}

// TestIndeterminateEvidenceRefusesTheTeardown: an inventory with no closure says nothing about
// whether its obligations were abandoned or preserved, and "I could not say" is never the vacuous
// answer — which is the one that licenses deleting everything.
func TestIndeterminateEvidenceRefusesTheTeardown(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-part-indeterminate")
	defer cleanup()
	_, _, pubRelDur := mqttPubRelNames(getHash(e.id), testGen)
	e.bootstrap(t, "txn-boot")

	// An inventory, and no closure: the generation allocated an ordinal and nothing has ended it.
	if err := testSubmitInventory(t, e, "txn-alloc",
		testLedgerMember(t, e, 0, &mqttGenLedger{
			Lo: 1, Del: 1,
			ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerOpen, Hi: 1,
		}),
		testDutyMember(t, e, 0, testDuty(e, 1, mqttDutyCleanup, "inc-a",
			mqttDutyNotYetActionable)),
	); err != nil {
		t.Fatalf("planting an open inventory: %v", err)
	}

	target := &mqttTeardownTarget{
		id: e.id, idHash: getHash(e.id), gen: testGen,
		durs: []string{"src-a"}, pubRelDur: pubRelDur,
	}
	own, err := e.asm.classifyTeardownGeneration(e.id, e.epoch, testGen, target)
	if err == nil {
		t.Fatalf("an inventory with no closure classified as %v", own.Class)
	}
	if !strings.Contains(err.Error(), "no closure record") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
	// AND THE ZERO VALUE IS A REFUSAL, so a caller that forgets to classify stalls rather than
	// deleting.
	var unset mqttTeardownOwnership
	if unset.Class != mqttTeardownOwnerUnknown {
		t.Fatalf("the zero classification is %v rather than unknown", unset.Class)
	}
}

// TestAnEnrolledTeardownMakesNoDeleteAttempt is the oracle that distinguishes a transferred
// deletion from one that happened anyway.
//
// A consumer that is simply GONE afterwards proves nothing: a synchronous delete that ran would
// leave the same state. So this creates the consumer for real and asserts it is STILL THERE when the
// teardown's deletions have run: the transfer is observable only as an absence of the act.
func TestAnEnrolledTeardownMakesNoDeleteAttempt(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-part-noattempt")
	defer cleanup()
	gen, enrolled := testDiscardingClose(t, e, "src-noattempt")
	durable := enrolled[0].Name
	testCreateSourceConsumer(t, e, durable)

	sess := mqttSessionCreate(&e.asm.jsa, e.id, getHash(e.id), gen, 0, _EMPTY_, _EMPTY_,
		e.asm.server().getOpts())
	sess.asm = e.asm
	target := &mqttTeardownTarget{
		id: e.id, idHash: getHash(e.id), gen: gen, durs: []string{durable}, transferLogical: true,
	}
	if err := sess.deleteTeardownTargets(target, false); err != nil {
		t.Fatalf("running the teardown's deletions: %v", err)
	}
	if _, err := e.asm.jsa.lookupConsumer(mqttStreamName, durable); err != nil {
		t.Fatalf("a transferred consumer was deleted by the teardown anyway: %v", err)
	}

	// AND WITHOUT THE TRANSFER IT GOES, which is what says the assertion above can see the
	// difference at all.
	target.transferLogical = false
	if err := sess.deleteTeardownTargets(target, false); err != nil {
		t.Fatalf("running the teardown's deletions without the transfer: %v", err)
	}
	if _, err := e.asm.jsa.lookupConsumer(mqttStreamName, durable); err == nil {
		t.Fatal("the teardown left the consumer standing with no transfer in force")
	}
}

// testCreateSourceConsumer creates the physical source consumer an enrolment names, so that whether
// it was deleted is a fact about the store.
func testCreateSourceConsumer(t *testing.T, e *testOutboundEnv, durable string) {
	t.Helper()
	if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{
		Stream: mqttStreamName,
		Config: ConsumerConfig{
			Durable: durable, FilterSubject: mqttStreamSubjectPrefix + "enrolled.source",
			AckPolicy: AckExplicit, DeliverSubject: mqttSubPrefix + durable, MaxAckPending: 1024,
		},
	}); err != nil {
		t.Fatalf("creating consumer %q on %s: %v", durable, mqttStreamName, err)
	}
}
