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
	"strings"
	"testing"
	"time"
)

func testFloor() *mqttSharedFloor {
	return &mqttSharedFloor{Epoch: "epoch", Group: mqttSharedGroupKey("g", "foo"), Inc: 3, Shard: 17,
		Through: 2*mqttSharedOwnershipWindow - 1}
}

// The floor decoder accepts exactly the shape this broker writes, on exactly its subject.
func TestSharedFloorDecoderIsClosed(t *testing.T) {
	t.Parallel()
	subj := mqttSharedFloorSubject(testFloor().Group, 3, 17)
	b, _ := json.Marshal(testFloor())
	if f, err := mqttDecodeSharedFloor(subj, b, "epoch"); err != nil || *f != *testFloor() {
		t.Fatalf("a floor came back as %+v, %v", f, err)
	}
	for name, edit := range map[string]func(m map[string]any){
		"another epoch":          func(m map[string]any) { m["epoch"] = "other" },
		"another group":          func(m map[string]any) { m["group"] = mqttSharedGroupKey("h", "foo") },
		"a malformed group":      func(m map[string]any) { m["group"] = "g" },
		"another incarnation":    func(m map[string]any) { m["inc"] = 4 },
		"another shard":          func(m map[string]any) { m["shard"] = 18 },
		"a shard out of range":   func(m map[string]any) { m["shard"] = mqttSharedFloorShards },
		"no end":                 func(m map[string]any) { delete(m, "through") },
		"an end of zero":         func(m map[string]any) { m["through"] = 0 },
		"an end inside a window": func(m map[string]any) { m["through"] = mqttSharedOwnershipWindow },
		"another member":         func(m map[string]any) { m["extra"] = 1 },
	} {
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		edit(m)
		damaged, _ := json.Marshal(m)
		if f, err := mqttDecodeSharedFloor(subj, damaged, "epoch"); err == nil {
			t.Errorf("%s: decoded as %+v", name, f)
		}
	}
}

// A window's purge filter matches the ownerships of its own sources and nothing beside them, and the
// retirement's filters match every ownership and every floor of their incarnation alone.
func TestSharedElectionSubjectsAndTheirFilters(t *testing.T) {
	t.Parallel()
	const w = mqttSharedOwnershipWindow
	qkey := mqttSharedGroupKey("g", "foo")
	filter := mqttSharedOwnershipWindowFilter(qkey, 1, 2)
	for seq, want := range map[uint64]bool{2*w - 1: false, 2 * w: true, 3*w - 1: true, 3 * w: false, 2: false} {
		if got := mqttSubjectMatchesFilter(mqttSharedOwnershipSubject(qkey, 1, seq), filter); got != want {
			t.Errorf("window 2 names source %d: %v, want %v", seq, got, want)
		}
	}
	if mqttSubjectMatchesFilter(mqttSharedOwnershipSubject(qkey, 12, 2*w), filter) {
		t.Error("a window of incarnation 1 names a source of incarnation 12")
	}
	matches := func(subj string) (n int) {
		for _, f := range mqttSharedIncElectionFilters(qkey, 1) {
			if mqttSubjectMatchesFilter(subj, f) {
				n++
			}
		}
		return n
	}
	for subj, want := range map[string]int{
		mqttSharedOwnershipSubject(qkey, 1, 5): 1, mqttSharedOwnershipSubject(qkey, 1, 9*w): 1,
		mqttSharedFloorSubject(qkey, 1, 0): 1, mqttSharedFloorSubject(qkey, 1, mqttSharedFloorShards-1): 1,
		mqttSharedOwnershipSubject(qkey, 2, 5): 0, mqttSharedFloorSubject(qkey, 11, 0): 0,
		mqttSharedGroupSubject(qkey): 0,
	} {
		if got := matches(subj); got != want {
			t.Errorf("%d retirement filters name %q, want %d", got, subj, want)
		}
	}
}

// Only whole windows are settled, and a source is withheld exactly when its floor has reached it.
func TestSettledWindowArithmetic(t *testing.T) {
	t.Parallel()
	const w = mqttSharedOwnershipWindow
	for ackFloor, want := range map[uint64]uint64{0: 0, w - 2: 0, w - 1: w - 1, w: w - 1, 2*w - 2: w - 1, 2*w - 1: 2*w - 1, 10*w + 5: 10*w - 1} {
		if got := mqttSharedSettledThrough(ackFloor); got != want {
			t.Errorf("ack floor %d settles through %d, want %d", ackFloor, got, want)
		}
	}
	f := mqttSharedFloorRead{through: w - 1, seq: 9}
	if err := f.admits(mqttElectionSource{seq: w - 1}); err == nil {
		t.Error("the last source under a floor is open")
	}
	if err := f.admits(mqttElectionSource{seq: w}); err != nil {
		t.Errorf("the first source above a floor is withheld: %v", err)
	}
}

// An ack floor is acted on only when it was read nearly one sweep interval ago, at the lower of that
// reading and the present one. A reading too young keeps its age.
func TestAnAckFloorIsActedOnOnlyWhenItIsOld(t *testing.T) {
	t.Parallel()
	as := &mqttAccountSessionManager{}
	interval, start := mqttSessionExpirySweepInterval(), time.Now()
	for i, step := range []struct {
		name  string
		after time.Duration
		inc   uint64
		read  uint64
		want  uint64
		ok    bool
	}{
		{"the first reading", 0, 1, 100, 0, false},
		{"just short of the age", interval/10*9 - time.Millisecond, 1, 200, 0, false},
		{"the first reading is old", interval / 10 * 9, 1, 300, 100, true},
		{"its successor is young", interval, 1, 400, 0, false},
		{"the consumer came back behind", 2 * interval, 1, 250, 250, true},
		{"another incarnation", 4 * interval, 2, 7, 0, false},
		{"which ages by itself", 5 * interval, 2, 9, 7, true},
	} {
		got, ok := as.agedAckFloor("g", mqttSharedAckFloorRead{inc: step.inc, ackFloor: step.read, at: start.Add(step.after)})
		if got != step.want || ok != step.ok {
			t.Fatalf("step %d, %s: %d, %v, want %d, %v", i, step.name, got, ok, step.want, step.ok)
		}
	}
}

// The mutation digest covers the fence: a batch sent under another fence is another batch.
func TestTheTransitionDigestCoversTheFence(t *testing.T) {
	t.Parallel()
	digest := func(f mqttElectionFence) string {
		return mqttTransitionDigest(&mqttTransitionAttempt{ID: "c", Txn: "t"}, 4, nil,
			[]mqttTransitionMember{{subj: "s", body: []byte("b"), fence: f}})
	}
	seen := map[string]mqttElectionFence{}
	for _, f := range []mqttElectionFence{{}, {subj: "f"}, {subj: "f", seq: 1}, {subj: "g", seq: 1}} {
		d := digest(f)
		if other, dup := seen[d]; dup {
			t.Fatalf("fences %+v and %+v have one digest", f, other)
		}
		seen[d] = f
	}
}

// A fenced member expects the floor's sequence on the floor's subject, and an unfenced one its own.
func TestAFencedWriteNamesTheFloor(t *testing.T) {
	t.Parallel()
	msg, hdr := mqttFrameFencedWrite(mqttElectionFence{subj: "$MQTT.shared.floor.g_1.4", seq: 12}, []byte("body"), "batch", 3, false)
	h := string(msg[:hdr])
	for _, want := range []string{JSExpectedLastSubjSeq + ":12\r\n", JSExpectedLastSubjSeqSubj + ":$MQTT.shared.floor.g_1.4\r\n", "body"} {
		if !strings.Contains(h+string(msg[hdr:]), want) {
			t.Errorf("the framed member lacks %q: %q", want, msg)
		}
	}
	if msg, hdr := mqttFrameBatchWrite(12, nil, "batch", 3, false); strings.Contains(string(msg[:hdr]), JSExpectedLastSubjSeqSubj) {
		t.Errorf("an unfenced member names another subject: %q", msg)
	}
}
