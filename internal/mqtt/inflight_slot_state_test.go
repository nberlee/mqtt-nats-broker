package mqtt

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// TestInflightSlotShapeMatrix generates one case per row of the legal-shape matrix, and
// asserts each ILLEGAL combination is refused SEPARATELY rather than by one shared
// outcome.
//
// Per-case rather than pooled, because a folded refusal is exactly the defect the matrix
// exists to prevent: two different unsupported shapes sharing one rejection path means a
// mutation that collapses them changes nothing observable.
//
// The rows about the five deleted fields moved to
// TestInflightRecordDecodeIsAClosedSchema, where their premise is the one that now holds:
// those keys are refused because the SCHEMA is closed, not because a typed field was
// declared in order to reject itself.
func TestInflightSlotShapeMatrix(t *testing.T) {
	t.Parallel()
	const nonce = "xxxxxxxxxxxxxxxxxxxxxx"
	const other = "yyyyyyyyyyyyyyyyyyyyyy"
	base := func() *mqttInflightRecord {
		return &mqttInflightRecord{
			SourceAckReply: testInflightAckSubject(testSharedSrcDur, 41, 1),
			PI:             7, Dur: testSharedSrcDur, Seq: 41, QoS: 1,
			State: mqttInflightPublish, Nonce: nonce,
			// A legal base carries a well-formed LINEAGE, so every row below still fails
			// for the fault it was written to catch rather than for a missing lineage.
			// The lineage rows are separate, at the end.
			Lin: nonce,
			// And CUSTODY, for the same reason: it is mandatory in every phase and at
			// every QoS (C-III clause 1), so a base without it would make every row
			// below fail for the wrong reason.
			Claim: other,
		}
	}
	// stored turns the base into a QoS 2 delivery of a stored copy, the only source a QoS 2
	// register may have; past is the same exchange past PUBREC, naming its canonical PUBREL.
	stored := func(r *mqttInflightRecord) {
		r.Dur, r.Seq, r.SourceAckReply = _EMPTY_, 0, _EMPTY_
		r.QoS, r.Payload, r.Digest = 2, nonce, "digest"
	}
	past := func(r *mqttInflightRecord, st mqttInflightState) {
		stored(r)
		r.State, r.RelSubj, r.RelID = st, mqttRetainedRelSubject("idhash", "gen", nonce), nonce
	}
	const outsideGroup = "a source outside a shared group"
	for _, tc := range []struct {
		name  string
		build func(*mqttInflightRecord)
		legal bool
	}{
		// WHO MAY CARRY QoS 2: a non-shared QoS 2 delivery lives in its session's window and a
		// shared one stores its message, so a register that names a source is QoS 1.
		{"a source named at QoS 2", func(r *mqttInflightRecord) { r.QoS = 2 }, false},
		{outsideGroup, func(r *mqttInflightRecord) {
			r.Dur = "$MQTT_msgs_x"
			r.SourceAckReply = testInflightAckSubject(r.Dur, r.Seq, 1)
		}, false},
		{"a source beside a stored copy", func(r *mqttInflightRecord) {
			r.Payload, r.Digest = nonce, "digest"
		}, false},
		{"a canonical PUBREL on a source-named register", func(r *mqttInflightRecord) {
			r.RelSubj, r.RelID = mqttRetainedRelSubject("idhash", "gen", nonce), nonce
		}, false},
		{"QoS 2 publish, custody with a sequence", func(r *mqttInflightRecord) {
			stored(r)
			r.Claim, r.ClaimSeq = other, 9
		}, true},
		{"QoS 2 publish, custody with NO sequence", func(r *mqttInflightRecord) {
			stored(r)
			r.Claim = other
		}, true},
		// CUSTODY IS MANDATORY NOW, at every QoS and in every phase. The two rows that
		// stood here asserting a custody-free PUBLISH slot legal are INVERTED rather
		// than deleted: they are the exact population C-III's first clause closes, and a
		// deleted row would leave nothing holding the new rule.
		{"QoS 2 publish, NO custody", func(r *mqttInflightRecord) {
			stored(r)
			r.Claim, r.ClaimSeq = _EMPTY_, 0
		}, false},
		{"QoS 1 publish, NO custody", func(r *mqttInflightRecord) {
			r.Claim, r.ClaimSeq = _EMPTY_, 0
		}, false},
		{"a sequence with NO claimant", func(r *mqttInflightRecord) {
			r.Claim, r.ClaimSeq = _EMPTY_, 9
		}, false},
		{"absent state", func(r *mqttInflightRecord) { r.State = _EMPTY_ }, false},
		{"unknown state", func(r *mqttInflightRecord) { r.State = "somewhere-else" }, false},
		// Known PUBREL state names still need their own required field combinations.
		{"a PUBREL state without its canonical tuple", func(r *mqttInflightRecord) {
			stored(r)
			r.State = mqttInflightPubRelReady
		}, false},
		{"a terminal state without its canonical tuple", func(r *mqttInflightRecord) {
			stored(r)
			r.State = mqttInflightPubRelTerminal
		}, false},
		{"no packet identifier", func(r *mqttInflightRecord) { r.PI = 0 }, false},
		{"no source durable", func(r *mqttInflightRecord) { r.Dur = _EMPTY_ }, false},
		{"no source sequence", func(r *mqttInflightRecord) { r.Seq = 0 }, false},
		{"nonce from a foreign alphabet", func(r *mqttInflightRecord) {
			r.Nonce = "!!!!!!!!!!!!!!!!!!!!!!"
		}, false},
		{"nonce of the wrong length", func(r *mqttInflightRecord) { r.Nonce = "short" }, false},
		{"QoS neither 1 nor 2", func(r *mqttInflightRecord) { r.QoS = 3 }, false},
		// issue #90 (consult C4): a cancellation is supported only WITH its written provenance;
		// the provenance-less form is now an unsupported shape (refused, never migrated).
		{"publish cancelled over an occupant", func(r *mqttInflightRecord) {
			r.Cancelled, r.CancelOrigin = true, mqttCancelOriginOccupant
		}, true},
		{"publish cancelled with no provenance", func(r *mqttInflightRecord) { r.Cancelled = true }, false},
		{"provenance without a cancellation", func(r *mqttInflightRecord) {
			r.CancelOrigin = mqttCancelOriginOccupant
		}, false},
		{"an unknown provenance", func(r *mqttInflightRecord) {
			r.Cancelled, r.CancelOrigin = true, mqttCancelOrigin("migrated")
		}, false},
		{"a pending fence that is not the sparse QoS 1 form", func(r *mqttInflightRecord) {
			stored(r)
			r.Cancelled, r.CancelOrigin = true, mqttCancelOriginPendingCreate
		}, false},
		{"QoS 1 publish, with custody", func(*mqttInflightRecord) {}, true},
		{"QoS 1 publish of a stored copy", func(r *mqttInflightRecord) { stored(r); r.QoS = 1 }, true},
		{"QoS 1 publish_terminal", func(r *mqttInflightRecord) {
			r.State = mqttInflightPublishTerminal
		}, true},
		{"QoS 2 publish_terminal", func(r *mqttInflightRecord) {
			stored(r)
			r.State = mqttInflightPublishTerminal
		}, true},
		{"publish_terminal naming a canonical PUBREL record", func(r *mqttInflightRecord) {
			past(r, mqttInflightPublishTerminal)
		}, false},
		{"publish naming a canonical PUBREL record", func(r *mqttInflightRecord) {
			past(r, mqttInflightPublish)
		}, false},
		{"pubrel_ready naming its canonical PUBREL record", func(r *mqttInflightRecord) {
			past(r, mqttInflightPubRelReady)
		}, true},
		{"pubrel_ready naming a canonical subject without its identity", func(r *mqttInflightRecord) {
			past(r, mqttInflightPubRelReady)
			r.RelID = _EMPTY_
		}, false},
		{"pubrel_ready marked cancelled", func(r *mqttInflightRecord) {
			past(r, mqttInflightPubRelReady)
			r.Cancelled, r.CancelOrigin = true, mqttCancelOriginOccupant
		}, false},
		{"a PUBLISH-phase slot carrying an action", func(r *mqttInflightRecord) {
			// LEGAL NOW, and that is C-I's representation change: a PUBLISH transmission
			// holds a durable action exactly as a PUBREL transmission does.
			r.ActionToken, r.ActionClaim, r.ActionClaimSeq = nonce, r.Claim, r.ClaimSeq
		}, true},
		{"a pubrel_terminal slot carrying an action", func(r *mqttInflightRecord) {
			// Also legal: the acknowledgement and the holder's drain are independent
			// events and either may land first.
			past(r, mqttInflightPubRelTerminal)
			r.ActionToken, r.ActionClaim, r.ActionClaimSeq = nonce, r.Claim, r.ClaimSeq
		}, true},
		{"QoS 1 publish, shared custody with no sequence", func(r *mqttInflightRecord) {
			r.Claim = other
		}, true},
		{"QoS 1 in a PUBREL-ready shape", func(r *mqttInflightRecord) {
			past(r, mqttInflightPubRelReady)
			r.QoS = 1
		}, false},
		{"QoS 1 in a PUBREL phase", func(r *mqttInflightRecord) {
			r.State = mqttInflightPubRelReady
			r.ActionToken, r.ActionClaim = nonce, other
		}, false},
		// The LINEAGE is mandatory and is never defaulted to the nonce: a record that
		// predates it would silently acquire a FRESH exchange's value, so an inherited
		// obligation would read as a new one.
		{"absent lineage", func(r *mqttInflightRecord) { r.Lin = _EMPTY_ }, false},
		{"lineage from a foreign alphabet", func(r *mqttInflightRecord) {
			r.Lin = "!!!!!!!!!!!!!!!!!!!!!!"
		}, false},
		{"lineage of the wrong length", func(r *mqttInflightRecord) { r.Lin = "short" }, false},
		// A lineage that DIFFERS from the nonce is the ordinary shape after an inheriting
		// replacement, and it must be legal — refusing it would refuse every heir.
		{"lineage differing from the nonce", func(r *mqttInflightRecord) {
			r.Lin = "yyyyyyyyyyyyyyyyyyyyyy"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := base()
			tc.build(r)
			err := mqttValidateInflightShape(r)
			if tc.legal && err != nil {
				t.Fatalf("must be legal, refused with: %v", err)
			}
			if !tc.legal && err == nil {
				t.Fatal("must be refused, was accepted")
			}
			// The base names a shared group's source, so only the row about that is refused for it.
			if err != nil && strings.Contains(err.Error(), outsideGroup) != (tc.name == outsideGroup) {
				t.Fatalf("refused for the wrong reason: %v", err)
			}
		})
	}
	if err := mqttValidateInflightShape(nil); err == nil {
		t.Error("a nil record must be refused")
	}
}

// TestInflightRecordDecodeIsAClosedSchema is what replaced five typed fields whose only
// job was to refuse themselves.
//
// The register carried ActionToken, ActionClaim, ActionClaimSeq, PubRelDurable and
// PubRelStreamSeq, and the shape matrix forbade every one of them in `publish` — the only
// state anything writes. So they were declared in order to be rejected. A review round
// named the flaw: that is an INCOMPLETE closed schema. Those five keys were refused while
// any SIXTH plausible control field would have been dropped silently by encoding/json and
// the record read as an ordinary legal register.
//
// The schema is closed at the decoder instead, so the property is about ANY unrecognised
// key rather than the ones someone thought of. The rows below are therefore raw JSON: a
// typed test cannot express a field the struct does not have.
func TestInflightRecordDecodeIsAClosedSchema(t *testing.T) {
	t.Parallel()
	legal := `{"source_ack_reply":"` + testInflightAckSubject(testSharedSrcDur, 41, 1) + `","pi":7,"dur":"` + testSharedSrcDur + `","seq":41,"qos":1,"state":"publish",` +
		`"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx",` +
		`"claim":"yyyyyyyyyyyyyyyyyyyyyy","acq":0}`

	// The control, first: the legal body decodes. Without it every refusal below would
	// pass against a decoder that refused everything.
	rec, err := mqttDecodeInflightRecord([]byte(legal))
	if err != nil || rec == nil {
		t.Fatalf("the legal body must decode, got %v", err)
	}
	if rec.PI != 7 || rec.Dur != testSharedSrcDur || rec.Seq != 41 || rec.QoS != 1 ||
		rec.State != mqttInflightPublish || rec.Acq != 0 {
		t.Fatalf("the legal body decoded to the wrong record: %+v", rec)
	}

	// `acq` IS MANDATORY, AND ITS ZERO IS LEGAL — which is why presence is checked by the
	// key walk and not by a typed test after the decode. A body missing it is an
	// unsupported persisted shape and is REFUSED, never read as a fresh allocation:
	// reading absence as zero would hand a record from an unsupported shape a brand-new
	// exchange's transmission identity, and every release bound to that identity would
	// then name the wrong transmission.
	//
	// Paired with M11b. The control above is what makes this row discriminating: the two
	// bodies differ in exactly this one member.
	withoutAcq := `{"source_ack_reply":"$JS.ACK.$MQTT_msgs.$MQTT_msgs_x.1.41.41.0.0","pi":7,"dur":"$MQTT_msgs_x","seq":41,"qos":1,"state":"publish",` +
		`"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx",` +
		`"claim":"yyyyyyyyyyyyyyyyyyyyyy"}`
	if got, gerr := mqttDecodeInflightRecord([]byte(withoutAcq)); gerr == nil {
		t.Fatalf("a register with no acq member must be refused, decoded to %+v", got)
	}

	// THE DELETED STATES are unsupported shapes now, and they are refused even carrying an
	// otherwise valid action triple and canonical PUBREL, the shape that would have made them
	// look most legitimate. Paired with M11.
	activeBody := func(state string) []byte {
		return []byte(`{"pi":7,"dur":"","seq":0,"qos":2,"state":"` + state + `",` +
			`"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx",` +
			`"claim":"yyyyyyyyyyyyyyyyyyyyyy","acq":3,` +
			`"payload":"xxxxxxxxxxxxxxxxxxxxxx","digest":"d",` +
			`"rel_subj":"$MQTT.inflight.rel.x","rel_id":"xxxxxxxxxxxxxxxxxxxxxx",` +
			`"action":"zzzzzzzzzzzzzzzzzzzzzz","actclaim":"yyyyyyyyyyyyyyyyyyyyyy"}`)
	}
	// THE CONTROL for the rows below, and it is what makes them mean anything: the
	// SAME body with a supported state decodes. Without it every refusal would pass
	// against a body that was malformed for some other reason — a mistyped member name,
	// say — which is precisely how a row like this comes to prove nothing.
	if got, gerr := mqttDecodeInflightRecord(activeBody("pubrel_ready")); gerr != nil || got == nil {
		t.Fatalf("the control body must decode, got %v", gerr)
	}
	for _, deleted := range []string{"pubrel_sending", "pubrel_terminal_draining", "pubrel_intended"} {
		if got, gerr := mqttDecodeInflightRecord(activeBody(deleted)); gerr == nil {
			t.Fatalf("the removed state %q must be refused, decoded to %+v", deleted, got)
		}
	}

	inject := func(extra string) []byte {
		return []byte(legal[:len(legal)-1] + "," + extra + "}")
	}
	for _, tc := range []struct {
		name  string
		extra string
	}{
		// The five deleted tags, one per row. Their premise is no longer "the validator
		// forbids this field in this state" — the field does not exist — but "this key is
		// not in the schema".
		{"the action token's tag", `"action":"xxxxxxxxxxxxxxxxxxxxxx"`},
		{"the action claimant's tag", `"action_claim":"yyyyyyyyyyyyyyyyyyyyyy"`},
		{"the action claim sequence's tag", `"action_claimseq":9`},
		{"the canonical PUBREL durable's tag", `"pubrel_dur":"$MQTT_PUBREL_x"`},
		{"the canonical PUBREL sequence's tag", `"pubrel_seq":3`},
		// The members of an exchange whose PUBREL stood in a stream of its own, under the tags
		// they were written with.
		{"the removed PUBREL consumer member", `"preldur":"PUBREL"`},
		{"the removed PUBREL stream sequence member", `"prelseq":9`},
		{"the removed retirement mark", `"retired":true`},
		// And the rows the five-field approach could never cover, which is the point.
		{"a control field nobody predicted", `"admission_epoch":4`},
		{"a plausible future phase field", `"phase":"pubrel_ready"`},
		{"a near-miss of a real tag", `"nonce2":"xxxxxxxxxxxxxxxxxxxxxx"`},
		// THE THREE HOLES A REVIEW ROUND FOUND IN THE FIRST VERSION OF THIS BOUNDARY,
		// which used DisallowUnknownFields and Decoder.More. Every one of them decoded to
		// an ordinary legal `publish` record while carrying an unsupported state — the
		// exact reading that licenses a PUBLISH under an identifier already past PUBREC.
		//
		// encoding/json matches member names CASE-INSENSITIVELY, so a case variant of a
		// real field is not an "unknown field" to it. This row's value is UNSUPPORTED and
		// lands after the legal `state`, so under case-folding plus last-value-wins it is
		// the value that would be taken; the paired row below is the direction where the
		// SUPPORTED value wins, which is the one that decodes to a clean record.
		{"a case variant of a real field", `"STATE":"pubrel_ready"`},
		// ...and it permits DUPLICATES with the LAST value winning, so an unsupported
		// value can be smuggled in ahead of a supported one. Injected as a second `state`
		// after the legal one, which is the harder direction: the supported value is
		// first, so a decoder that takes the last value gets the unsupported one.
		{"a duplicate of a real field", `"state":"pubrel_ready"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if r, derr := mqttDecodeInflightRecord(inject(tc.extra)); derr == nil {
				t.Fatalf("an unrecognised key must make the record UNREADABLE, decoded to %+v", r)
			}
		})
	}

	// BOTH orders, for the duplicate and for the case variant, and this is where the
	// discriminating cases are. When the SUPPORTED value comes last, a case-folding or
	// last-value-wins decoder produces a perfectly clean `publish` record and nothing
	// downstream can tell it apart from a legitimate one — so these two bodies are the ones
	// that pass against the weaker boundary, and the rows above are not.
	for _, tc := range []struct{ name, body string }{
		// Both bodies are the LEGAL one with that single defect. A body with a second fault
		// would be refused for it instead, and would keep passing against a weakened key
		// decoder - the assertion untouched, the test proving nothing.
		{"a duplicate whose SUPPORTED value comes last",
			strings.Replace(legal, `"state":`, `"state":"pubrel_ready","state":`, 1)},
		{"a case variant whose SUPPORTED value comes last",
			strings.Replace(legal, `"state":`, `"STATE":"pubrel_ready","state":`, 1)},
	} {
		if r, derr := mqttDecodeInflightRecord([]byte(tc.body)); derr == nil {
			t.Errorf("%s must be refused: it decodes to a record indistinguishable from a "+
				"legitimate one while carrying an unsupported state, got %+v", tc.name, r)
		}
	}

	// TRAILING CONTENT, in all three forms. The first version checked Decoder.More, which
	// answers "is there another element in this array or object" — so it returns false when
	// the next byte is `]` or `}` and a record followed by a stray closing delimiter was
	// ACCEPTED. The boundary now requires the token stream to END.
	for _, tail := range []string{legal, "}", "]", "zzz", " \n\t"} {
		if r, derr := mqttDecodeInflightRecord([]byte(legal + tail)); derr == nil && tail != " \n\t" {
			t.Errorf("a record followed by %q must be refused, decoded to %+v", tail, r)
		}
	}
	// Trailing WHITESPACE is not content and must still decode: refusing it would reject
	// records this broker's own writers could legitimately produce.
	if _, derr := mqttDecodeInflightRecord([]byte(legal + " \n\t")); derr != nil {
		t.Errorf("trailing whitespace is not content: %v", derr)
	}
}

// TestInflightRecordKeySetIsDerivedFromTheStruct pins the one thing that would silently
// re-open the closed schema: the permitted key set is computed from the record's own JSON
// tags, so a field added later is accepted without anyone remembering a list.
//
// The inverse matters more. A hand-maintained list is what put three names that did not
// exist into an AST guard's allow-list elsewhere in this change, and a key set that drifts
// the other way would refuse records the broker itself writes.
func TestInflightRecordKeySetIsDerivedFromTheStruct(t *testing.T) {
	t.Parallel()
	keys := mqttInflightRecordJSONKeys()
	for _, want := range []string{"pi", "dur", "seq", "qos", "nonce", "state"} {
		if _, ok := keys[want]; !ok {
			t.Errorf("the key set omits %q, so a record this broker writes would be refused", want)
		}
	}
	// The action and canonical-PUBREL keys must be admitted under their real tag spellings,
	// which is the half a hand-maintained list gets wrong.
	for _, back := range []string{"action", "actclaim", "actclaimseq", "rel_subj", "rel_id"} {
		if _, ok := keys[back]; !ok {
			t.Errorf("the key set omits %q, so a record this broker now writes would be refused", back)
		}
	}
	// And nothing else. A key the struct does not declare must never be admitted, which
	// is the closed schema itself.
	for _, never := range []string{"action_claim", "pubrel_dur", "pubrel_seq", "ACTION", "actiontoken", "q2aff", "q2affcopy",
		"preldur", "prelseq", "retired"} {
		if _, ok := keys[never]; ok {
			t.Errorf("the key set admits %q, which no struct tag declares", never)
		}
	}
	// Round-trip: every key the record MARSHALS to must be one the walk accepts, or the
	// broker would write records it cannot read back.
	body, err := json.Marshal(freshRegisterLineage(&mqttInflightRecord{
		PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1, Nonce: "xxxxxxxxxxxxxxxxxxxxxx",
		State: mqttInflightPublish, Claim: "c", ClaimSeq: 3,
		Cancelled:    true,
		CancelOrigin: mqttCancelOriginOccupant, // issue #90: the provenance member marshals too
		ActionToken:  "t", ActionClaim: "c", ActionClaimSeq: 3,
		Payload: "p", Digest: "d", Body: "b", RelSubj: "rs", RelID: "ri",
		AbandonReason: "r", AbandonTenure: "t",
	}))
	if err != nil {
		t.Fatalf("marshal a fully populated record: %v", err)
	}
	var raw map[string]json.RawMessage
	if uerr := json.Unmarshal(body, &raw); uerr != nil {
		t.Fatalf("unmarshal it back to keys: %v", uerr)
	}
	if len(raw) == 0 {
		t.Fatal("a fully populated record marshalled to no keys, so this check proves nothing")
	}
	for k := range raw {
		if _, ok := keys[k]; !ok {
			t.Errorf("the record marshals key %q, which the key walk would refuse", k)
		}
	}
}

// TestInflightSlotPhaseGate pins the phase gate per disposition and per state, because it
// is what stops every path written when a register's life ended at PUBREC from vacating a
// slot mid-exchange.
//
// The unsupported-state refusal is asserted separately because a table full of known-state
// answers can obscure it: a record from elsewhere must authorize no disposition at all.
func TestInflightSlotPhaseGate(t *testing.T) {
	t.Parallel()

	// THE WHOLE MATRIX, one expectation per (disposition, state) pair. Written as a table
	// rather than as loops with exceptions, because the defect this gate exists to stop is
	// a single pair silently reading the wrong way, and a loop with an exception list
	// hides exactly that.
	type want struct {
		publish, publishTerminal, ready, terminal bool
	}
	for _, tc := range []struct {
		name string
		d    mqttInflightDisposition
		w    want
	}{
		{
			// "Never transmitted" is false past PUBREC by construction: the client
			// answered under this identifier.
			name: "delete-never-transmitted", d: mqttSlotDeleteNeverTransmitted,
			w: want{publish: true},
		},
		{
			// Same claim, same refusal.
			name: "mark-cancelled", d: mqttSlotMarkCancelled,
			w: want{publish: true},
		},
		{
			// Source completion settles only a PUBLISH-phase slot. Terminal has a distinct
			// disposition so this path cannot bypass its record-side obligations.
			name: "delete-complete", d: mqttSlotDeleteComplete,
			w: want{publish: true},
		},
		{
			// PUBCOMP plus terminal cleanup's source/record/freshness proofs.
			name: "delete-terminal", d: mqttSlotDeleteTerminal,
			w: want{terminal: true},
		},
		{
			// An action is legal in EVERY phase now that the token is its own field, so
			// draining is a thing that may happen in any of them. What actually fences a
			// drain is the EXACT token match at the CAS boundary, not this gate.
			name: "drain-action", d: mqttSlotDrainAction,
			w: want{publish: true, publishTerminal: true, ready: true, terminal: true},
		},
		{
			// A fresh allocation may replace only a PUBLISH occupant for the same source;
			// replacing a later phase would erase its canonical/action identity.
			name: "replace-publish", d: mqttSlotReplacePublish,
			w: want{publish: true},
		},
		{
			// Every supported state is a legal ORIGIN for some arrow; which arrow is
			// legal is the CAS's business, since only it knows the target.
			name: "advance-phase", d: mqttSlotAdvancePhase,
			w: want{publish: true, publishTerminal: true, ready: true, terminal: true},
		},
		{
			// The PUBLISH branch of terminal, and ONLY that phase. It may not borrow the
			// PUBREL branch's disposition, which presupposes a canonical record it never has.
			name: "delete-publish-terminal", d: mqttSlotDeletePublishTerminal,
			w: want{publishTerminal: true},
		},
	} {
		for _, st := range []struct {
			state mqttInflightState
			want  bool
		}{
			{mqttInflightPublish, tc.w.publish},
			{mqttInflightPublishTerminal, tc.w.publishTerminal},
			{mqttInflightPubRelReady, tc.w.ready},
			{mqttInflightPubRelTerminal, tc.w.terminal},
		} {
			if got := mqttInflightTransitionAllowed(tc.d, st.state); got != st.want {
				t.Errorf("%s from %q: allowed=%v, want %v", tc.name, st.state, got, st.want)
			}
		}
	}

	// AN UNSUPPORTED STATE AUTHORISES NOTHING, for every disposition. This is the clause
	// the per-state arms make easiest to lose — a table full of answers reads as though
	// the refusal came from the table rather than from the guard above it — so it is
	// asserted separately and against every disposition the type has.
	for _, st := range []mqttInflightState{_EMPTY_, "not-a-state", "PUBLISH", "pubrel"} {
		for d := mqttSlotDeleteComplete; d <= mqttSlotDeletePendingFence; d++ {
			if mqttInflightTransitionAllowed(d, st) {
				t.Errorf("disposition %v must be refused on unsupported state %q", d, st)
			}
		}
	}
}

// TestMQTTInflightRecordsAreDecodedThroughOneAPI holds the READ boundary closed.
//
// A holistic round found shape validation added to the recovery scan and nowhere else, so
// mqttSlotAdmitsDisposition, the generic gated reap and the generation teardown all still
// authorized irreversible work — a register delete, a claim release, a consumer removal —
// from a body that was identity-valid and otherwise illegal. The finding named the real
// defect: enumerating the destructive readers never closes, because the next reader is
// always one call site further out.
//
// So the rule is a property of the DECODER, and this guard is what makes it a property
// rather than a convention: exactly one production function may turn `$MQTT.inflight.` bytes
// into a record, and it validates. Any new reader inherits the refusal by construction.
//
// The pattern matched is an `mqttInflightRecord` handed to a DECODE call — `Unmarshal` or a
// decoder's `Decode` — as a named variable or inline. That is narrower than "any record
// literal", which would flag every WRITER that fills a record from arguments; a writer is
// governed by the other boundary, storeInflightCAS.
//
// Both call forms are matched because the decoder changed from json.Unmarshal to a
// json.Decoder when the schema was closed with DisallowUnknownFields, and an
// Unmarshal-only guard went instantly VACUOUS — it found zero decodes and its own
// "checks nothing" assertion is what caught that. A guard that silently stops matching is
// worse than no guard, so the seen counter below is load-bearing rather than a nicety.
func TestMQTTInflightRecordsAreDecodedThroughOneAPI(t *testing.T) {
	t.Parallel()
	owners := map[string]struct{}{"mqttDecodeInflightRecord": {}}
	seen := 0
	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			fn, _ := decl.(*ast.FuncDecl)
			if fn == nil || fn.Body == nil {
				continue
			}
			qualified := testQualifiedFuncName(fn)
			_, owner := owners[qualified]

			// Names in THIS function bound to an mqttInflightRecord, so a two-step
			// decode — build the record, unmarshal into it later — is caught as well
			// as an inline one.
			//
			// All four binding forms, and the list is exhaustive rather than
			// representative because a guard that misses one is a guard that permits
			// it. A round-13 finding caught exactly that: only a bare-identifier
			// target was resolved, so `r := mqttInflightRecord{}` followed by
			// `json.Unmarshal(data, &r)` — the most ordinary form there is — passed.
			//
			//	r := mqttInflightRecord{}        // composite literal
			//	r := &mqttInflightRecord{}       // address of one
			//	var r mqttInflightRecord         // typed declaration, no value
			//	r := new(mqttInflightRecord)     // new()
			//	func f(r *mqttInflightRecord)    // a typed PARAMETER
			//
			// The parameter form is the fifth, and a later round found it missing: a helper
			// taking `r *mqttInflightRecord` and unmarshalling into it introduced no local
			// binding at all, so the guard saw nothing. It is the most natural shape for
			// someone factoring a decode out, which makes it the one most likely to be
			// written next.
			bound := map[string]bool{}
			for _, field := range fn.Type.Params.List {
				if !testNamesInflightRecordType(field.Type) {
					continue
				}
				for _, id := range field.Names {
					bound[id.Name] = true
				}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				var names []ast.Expr
				var values []ast.Expr
				switch d := n.(type) {
				case *ast.AssignStmt:
					names, values = d.Lhs, d.Rhs
				case *ast.ValueSpec:
					for _, id := range d.Names {
						names = append(names, id)
					}
					// `var r mqttInflightRecord` has a TYPE and no value, which is a
					// perfectly good decode target.
					if len(d.Values) == 0 && testNamesInflightRecordType(d.Type) {
						for _, id := range d.Names {
							bound[id.Name] = true
						}
						return true
					}
					values = d.Values
				default:
					return true
				}
				for i, v := range values {
					if i >= len(names) {
						break
					}
					if !testNamesInflightRecord(v) {
						continue
					}
					if id, _ := names[i].(*ast.Ident); id != nil {
						bound[id.Name] = true
					}
				}
				return true
			})

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, _ := n.(*ast.CallExpr)
				// Unmarshal takes (data, target); Decode takes (target) alone.
				if call == nil || len(call.Args) == 0 || len(call.Args) > 2 {
					return true
				}
				sel, _ := call.Fun.(*ast.SelectorExpr)
				if sel == nil {
					return true
				}
				switch sel.Sel.Name {
				case "Unmarshal":
					// Package-qualified: json.Unmarshal(data, target).
					if pkg, _ := sel.X.(*ast.Ident); pkg == nil || pkg.Name != "json" {
						return true
					}
				case "Decode":
					// A decoder method, so the receiver is a value rather than the package
					// name. Not qualified further: any Decode into this record type is a
					// decode of a persisted register whatever the codec.
				default:
					return true
				}
				// The target is resolved THROUGH an address-of, which is what
				// `json.Unmarshal(data, &r)` is: unwrapping first and then asking
				// whether the name is bound is the step the round-13 finding named.
				target := call.Args[len(call.Args)-1]
				if u, _ := target.(*ast.UnaryExpr); u != nil && u.Op == token.AND {
					target = u.X
				}
				id, _ := target.(*ast.Ident)
				if !testNamesInflightRecord(target) && (id == nil || !bound[id.Name]) {
					return true
				}
				seen++
				if !owner {
					t.Errorf("%s: %s decodes persisted bytes into an mqttInflightRecord directly; "+
						"it must go through mqttDecodeInflightRecord, which is the ONE place the "+
						"closed schema and the legal-shape matrix are applied on read",
						fset.Position(call.Pos()), qualified)
				}
				return true
			})
		}
	}
	if seen == 0 {
		t.Error("no register decode was found at all, so this guard checks nothing")
	}
}

// testNamesInflightRecord reports whether an expression YIELDS an mqttInflightRecord: a
// literal, the address of one, or new(mqttInflightRecord).
func testNamesInflightRecord(e ast.Expr) bool {
	if u, _ := e.(*ast.UnaryExpr); u != nil && u.Op == token.AND {
		e = u.X
	}
	if lit, _ := e.(*ast.CompositeLit); lit != nil {
		return testNamesInflightRecordType(lit.Type)
	}
	if call, _ := e.(*ast.CallExpr); call != nil && len(call.Args) == 1 {
		if fn, _ := call.Fun.(*ast.Ident); fn != nil && fn.Name == "new" {
			return testNamesInflightRecordType(call.Args[0])
		}
	}
	return false
}

// testNamesInflightRecordType reports whether a type expression names the record type,
// through a pointer if need be.
func testNamesInflightRecordType(e ast.Expr) bool {
	if st, _ := e.(*ast.StarExpr); st != nil {
		e = st.X
	}
	id, _ := e.(*ast.Ident)
	return id != nil && id.Name == "mqttInflightRecord"
}

// A MANDATORY REGISTER MEMBER MAY NOT BE NULL (issue #100 compatibility boundary, holistic review
// round 6, finding 5). The presence walk accepted `"acq":null`, and the typed decode then turns
// it into the zero value — which for the transmission counter is a REAL value, the one a fresh
// allocation carries. An unsupported record would be handed a new exchange's identity, and the
// next save would write it back as an explicit zero: migration by normalization.
//
// Explicit numeric zero stays supported, and that pairing is the point: only the unwritable
// spelling is refused.
//
// Mutation M132: accept null again.
func TestInflightRecordRequiresNonNullMandatoryMembers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		body     string
		wantErr  bool
		whyClaim string
	}{
		{
			name:     "a null counter is refused",
			body:     `{"source_ack_reply":"$JS.ACK.$MQTT_msgs.SRC.1.41.41.0.0","pi":7,"dur":"SRC","seq":41,"qos":2,"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx","claim":"yyyyyyyyyyyyyyyyyyyyyy","claimseq":3,"acq":null,"state":"publish"}`,
			wantErr:  true,
			whyClaim: "null decodes to a counter this broker writes for a fresh allocation",
		},
		{
			name:    "an explicit zero counter is accepted",
			body:    `{"source_ack_reply":"$JS.ACK.$MQTT_msgs.SRC.1.41.41.0.0","pi":7,"dur":"SRC","seq":41,"qos":2,"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx","claim":"yyyyyyyyyyyyyyyyyyyyyy","claimseq":3,"acq":0,"state":"publish"}`,
			wantErr: false,
		},
		{
			name:     "an absent counter is refused",
			body:     `{"source_ack_reply":"$JS.ACK.$MQTT_msgs.SRC.1.41.41.0.0","pi":7,"dur":"SRC","seq":41,"qos":2,"nonce":"xxxxxxxxxxxxxxxxxxxxxx","lin":"xxxxxxxxxxxxxxxxxxxxxx","claim":"yyyyyyyyyyyyyyyyyyyyyy","claimseq":3,"state":"publish"}`,
			wantErr:  true,
			whyClaim: "absence and zero are indistinguishable after the typed decode",
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := mqttJSONMembersArePresent([]byte(tc.body), mqttInflightRecordRequiredJSONKeys, "register")
			if tc.wantErr && err == nil {
				t.Fatalf("the shape was accepted: %s", tc.whyClaim)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("a supported shape was refused: %v", err)
			}
		})
	}
}
