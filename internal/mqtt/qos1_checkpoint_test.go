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
	"errors"
	"strings"
	"testing"

	"github.com/nberlee/mqtt-nats-broker/internal/backend"
)

func testQoS1CkNonce(c byte) string { return strings.Repeat(string(c), mqttInflightNonceLen) }

// TestQoS1CheckpointRoundTripsInIdentifierOrder: a body decodes to what was encoded, entries ordered
// by packet identifier whatever order they were given in.
func TestQoS1CheckpointRoundTripsInIdentifierOrder(t *testing.T) {
	ck := mqttNewQoS1Checkpoint(testQoS1CkNonce('T'))
	ck.E = []mqttQoS1CheckpointEntry{
		{D: mqttQoS1CkHold, P: 9, N: testQoS1CkNonce('b')},
		{D: mqttQoS1CkOpen, P: 3, N: testQoS1CkNonce('a'), U: "dur", Q: 17, R: 41},
	}
	b, err := mqttEncodeQoS1Checkpoint(ck)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mqttDecodeQoS1Checkpoint(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.T != ck.T || got.C || len(got.E) != 2 || got.E[0].P != 3 || got.E[1].P != 9 ||
		got.E[0].U != "dur" || got.E[0].Q != 17 || got.E[0].R != 41 || got.E[1].U != _EMPTY_ || got.E[1].R != 0 {
		t.Fatalf("round trip: %+v", got)
	}
}

// TestQoS1CheckpointRefusesEveryShapeItDoesNotDefine: the schema is closed, and each refusal is the
// malformed verdict a resume refuses on.
func TestQoS1CheckpointRefusesEveryShapeItDoesNotDefine(t *testing.T) {
	ten, n1, n2 := testQoS1CkNonce('T'), testQoS1CkNonce('a'), testQoS1CkNonce('b')
	for name, body := range map[string]string{
		"unknown member":      `{"v":1,"t":"` + ten + `","c":false,"e":[],"x":1}`,
		"unknown version":     `{"v":2,"t":"` + ten + `","c":false,"e":[]}`,
		"no entry list":       `{"v":1,"t":"` + ten + `","c":false}`,
		"no tenure":           `{"v":1,"t":"","c":false,"e":[]}`,
		"closed with entries": `{"v":1,"t":"` + ten + `","c":true,"e":[{"d":"h","p":1,"n":"` + n1 + `"}]}`,
		"unknown disposition": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"s","p":1,"n":"` + n1 + `"}]}`,
		"open without source": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"o","p":1,"n":"` + n1 + `"}]}`,
		"hold with source":    `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"h","p":1,"n":"` + n1 + `","u":"d","q":4}]}`,
		"hold with delivery":  `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"h","p":1,"n":"` + n1 + `","r":7}]}`,
		"zero delivery spelled": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"o","p":1,"n":"` + n1 +
			`","u":"d","q":4,"r":0}]}`,
		"identifier zero": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"h","p":0,"n":"` + n1 + `"}]}`,
		"duplicate identifier": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"h","p":1,"n":"` + n1 +
			`"},{"d":"h","p":1,"n":"` + n2 + `"}]}`,
		"duplicate source": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"o","p":1,"n":"` + n1 +
			`","u":"d","q":4},{"d":"o","p":2,"n":"` + n2 + `","u":"d","q":4}]}`,
		"trailing data":            `{"v":1,"t":"` + ten + `","c":false,"e":[]} {}`,
		"trailing closing bracket": `{"v":1,"t":"` + ten + `","c":false,"e":[]}]`,
		"trailing closing brace":   `{"v":1,"t":"` + ten + `","c":false,"e":[]}}`,
		"repeated entry list": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"o","p":1,"n":"` + testQoS1CkNonce('a') +
			`","u":"dur","q":5}],"e":[]}`,
		"case-aliased entry list": `{"v":1,"t":"` + ten + `","c":false,"e":[{"d":"o","p":1,"n":"` + testQoS1CkNonce('a') +
			`","u":"dur","q":5}],"E":[]}`,
		"non-canonical spacing": `{"v":1, "t":"` + ten + `","c":false,"e":[]}`,
	} {
		if _, err := mqttDecodeQoS1Checkpoint([]byte(body)); !errors.Is(err, errMQTTQoS1CheckpointMalformed) {
			t.Errorf("%s: %v, want the malformed verdict", name, err)
		}
	}
}

// TestQoS1CheckpointEntryNeverOutgrowsItsReservation: an entry with every number at its maximum is
// exactly the worst case a licence reserves, so no entry can need a byte its licence did not take.
func TestQoS1CheckpointEntryNeverOutgrowsItsReservation(t *testing.T) {
	dur := strings.Repeat("d", 40)
	one := mqttNewQoS1Checkpoint(testQoS1CkNonce('T'))
	one.E = []mqttQoS1CheckpointEntry{{D: mqttQoS1CkOpen, P: ^uint16(0), N: testQoS1CkNonce('a'), U: dur, Q: ^uint64(0), R: ^uint64(0)}}
	b1, err := mqttEncodeQoS1Checkpoint(one)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := mqttEncodeQoS1Checkpoint(mqttNewQoS1Checkpoint(testQoS1CkNonce('T')))
	if err != nil {
		t.Fatal(err)
	}
	if len(empty) != mqttQoS1CheckpointFrameBytes(mqttInflightNonceLen) {
		t.Fatalf("an empty body is %d bytes, the frame reserves %d", len(empty), mqttQoS1CheckpointFrameBytes(mqttInflightNonceLen))
	}
	// One entry adds its bytes without a separator; every further entry adds one comma, which the
	// worst case already counts.
	if grew := len(b1) - len(empty); grew+1 != mqttQoS1CheckpointEntryWorstCase(len(dur)) {
		t.Fatalf("a maximal entry grew the body by %d bytes, the worst case reserves %d", grew+1, mqttQoS1CheckpointEntryWorstCase(len(dur)))
	}
}

// TestQoS1CheckpointFitsEveryPeersPayload: the checkpoint bound plus an acceptance batch member's
// headers stays within the max_payload every NATS peer must allow, so every successor can rewrite
// a checkpoint any broker wrote.
func TestQoS1CheckpointFitsEveryPeersPayload(t *testing.T) {
	body := make([]byte, mqttQoS1CheckpointMaxBytes)
	msg, _ := mqttFrameBatchWrite(^uint64(0), body, strings.Repeat("B", 22), 1<<20, true)
	if len(msg) > backend.MinServerMaxPayload {
		t.Fatalf("a maximal checkpoint member is %d bytes, above the %d-byte max_payload floor", len(msg), backend.MinServerMaxPayload)
	}
}

func testAcceptCheckpointTransition(t *testing.T, kind mqttTransitionKind, prevGen, nextGen string, expect uint64, body *mqttQoS1Checkpoint) *mqttAuthorityTransition {
	t.Helper()
	b, err := mqttEncodeQoS1Checkpoint(body)
	if err != nil {
		t.Fatal(err)
	}
	tr := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{Kind: kind, ID: "client"},
		Auth:    &mqttOutboundAuthority{Gen: nextGen, Tenure: testQoS1CkNonce('T')},
		Checkpoint: &mqttTransitionMember{subj: mqttQoS1CheckpointSubject(getHash("client"), nextGen),
			expect: expect, body: b},
	}
	if prevGen != _EMPTY_ {
		tr.Prev = &mqttOutboundAuthority{Gen: prevGen}
	}
	return tr
}

// TestAcceptanceWritesItsGenerationsCheckpointUnderItsTenure: an acceptance installing a generation
// creates its checkpoint empty and create-only; a resume rewrites it at the sequence it read; a
// checkpoint of another tenure, closed, misplaced or missing is refused at the write boundary.
func TestAcceptanceWritesItsGenerationsCheckpointUnderItsTenure(t *testing.T) {
	ten := testQoS1CkNonce('T')
	open := mqttNewQoS1Checkpoint(ten)
	withEntry := mqttNewQoS1Checkpoint(ten)
	withEntry.E = []mqttQoS1CheckpointEntry{{D: mqttQoS1CkOpen, P: 5, N: testQoS1CkNonce('a'), U: "d", Q: 2}}
	foreign := mqttNewQoS1Checkpoint(testQoS1CkNonce('X'))
	closed := &mqttQoS1Checkpoint{V: mqttQoS1CheckpointVersion, T: ten, C: true, E: []mqttQoS1CheckpointEntry{}}

	for _, c := range []struct {
		name         string
		kind         mqttTransitionKind
		prevGen, gen string
		expect       uint64
		body         *mqttQoS1Checkpoint
		ok           bool
	}{
		{"creation creates empty", mqttTransitionAcceptCreate, "", "g1", 0, open, true},
		{"clean start creates empty", mqttTransitionAcceptHandoff, "g1", "g2", 0, open, true},
		{"resume rewrites at its read", mqttTransitionAcceptHandoff, "g1", "g1", 7, withEntry, true},
		{"creation with entries", mqttTransitionAcceptCreate, "", "g1", 0, withEntry, false},
		{"creation over an existing one", mqttTransitionAcceptReopen, "g1", "g2", 3, open, false},
		{"resume without its read", mqttTransitionAcceptHandoff, "g1", "g1", 0, withEntry, false},
		{"another tenure", mqttTransitionAcceptHandoff, "g1", "g1", 7, foreign, false},
		{"closed", mqttTransitionAcceptHandoff, "g1", "g1", 7, closed, false},
	} {
		err := mqttCheckAcceptCheckpoint(testAcceptCheckpointTransition(t, c.kind, c.prevGen, c.gen, c.expect, c.body))
		if (err == nil) != c.ok {
			t.Errorf("%s: %v, want ok=%v", c.name, err, c.ok)
		}
	}
	tr := testAcceptCheckpointTransition(t, mqttTransitionAcceptHandoff, "g1", "g1", 7, withEntry)
	tr.Checkpoint.subj = mqttQoS1CheckpointSubject(getHash("client"), "g0")
	if err := mqttCheckAcceptCheckpoint(tr); err == nil {
		t.Error("a checkpoint of another generation was admitted")
	}
	tr.Checkpoint = nil
	if err := mqttCheckAcceptCheckpoint(tr); err == nil {
		t.Error("an acceptance without its checkpoint was admitted")
	}
}

// TestOnlyAnAcceptanceCarriesACheckpoint: every other transition kind carrying the slot is refused.
func TestOnlyAnAcceptanceCarriesACheckpoint(t *testing.T) {
	tr := testAcceptCheckpointTransition(t, mqttTransitionBind, "g1", "g1", 7, mqttNewQoS1Checkpoint(testQoS1CkNonce('T')))
	if err := mqttCheckTransitionKindRules(tr); err == nil || !strings.Contains(err.Error(), "only an acceptance writes") {
		t.Fatalf("a bind carrying a checkpoint: %v, want the slot refusal", err)
	}
}

// TestRestoredSourceNakSubjectAcknowledgesItsSource: the subject a hint NAKs is a JetStream
// acknowledgement subject of exactly its source, carrying the recorded delivery sequence, and nothing
// is rebuilt from a missing part.
func TestRestoredSourceNakSubjectAcknowledgesItsSource(t *testing.T) {
	const dur = "sess-dur_abc"
	subj := mqttRestoredSourceNakSubject(dur, 17, 41)
	if !mqttSourceAckReplyBinds(subj, mqttStreamName, dur, 17) {
		t.Fatalf("%q does not acknowledge %s/17", subj, dur)
	}
	if sseq, dseq, _, _, _ := ackReplyInfo(subj); sseq != 17 || dseq != 41 {
		t.Fatalf("%q carries stream %d delivery %d, want 17 and 41", subj, sseq, dseq)
	}
	if got := mqttSourceDeliverySeq(subj, dur, 17); got != 41 {
		t.Fatalf("delivery sequence %d, want 41", got)
	}
	if got := mqttSourceDeliverySeq(subj, dur, 18); got != 0 {
		t.Fatalf("a reply of another source yielded delivery sequence %d", got)
	}
	for _, c := range []struct {
		dur        string
		sseq, dseq uint64
	}{{_EMPTY_, 17, 41}, {dur, 0, 41}, {dur, 17, 0}} {
		if s := mqttRestoredSourceNakSubject(c.dur, c.sseq, c.dseq); s != _EMPTY_ {
			t.Fatalf("%+v rebuilt %q", c, s)
		}
	}
}
