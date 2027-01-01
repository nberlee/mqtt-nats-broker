package mqtt

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestSessGenNamingIsScoped pins the property every generation-scoped name must
// have: a generation makes the name distinct from every other INCARNATION's, so a
// delete issued by a retired incarnation cannot name a fresh incarnation's resource.
// It says nothing about a peer still serving the retiring generation, which a resume
// preserves (issue #66); this test pins the naming property only.
//
// There is no legacy counterpart to be compatible with. An absent generation is
// rejected at the record boundary (mqttSessGenFromRecord), so no live session can
// carry one, and no name here is ever built without one.
func TestSessGenNamingIsScoped(t *testing.T) {
	t.Parallel()
	const idHash = "abcdefghijklmnop"
	g1, g2 := mqttNewSessGen(), mqttNewSessGen()
	if g1 == g2 {
		t.Fatal("two minted generations collided")
	}
	for _, g := range []string{g1, g2} {
		if !mqttValidSessGen(g) {
			t.Fatalf("mqttNewSessGen produced %q, which mqttValidSessGen rejects", g)
		}
	}
	for _, bad := range []string{
		_EMPTY_,
		strings.Repeat("a", mqttSessGenLen-1),
		strings.Repeat("a", mqttSessGenLen+1),
		strings.Repeat(".", mqttSessGenLen), // right length, out of alphabet
		strings.Repeat("-", mqttSessGenLen),
	} {
		if mqttValidSessGen(bad) {
			t.Fatalf("mqttValidSessGen accepted %q", bad)
		}
	}

	// The generation's own records on $MQTT_sess: its registers, its QoS 1 checkpoint and its QoS 2
	// window, each on a name a retired incarnation cannot reach.
	for _, p := range []struct{ what, a, b string }{
		{"register subject", mqttInflightSubject(idHash, g1, 7), mqttInflightSubject(idHash, g2, 7)},
		{"QoS 1 checkpoint subject", mqttQoS1CheckpointSubject(idHash, g1), mqttQoS1CheckpointSubject(idHash, g2)},
		{"QoS 2 window subject", mqttQoS2WindowSubject(idHash, g1), mqttQoS2WindowSubject(idHash, g2)},
	} {
		if p.a == p.b {
			t.Fatalf("%s is shared across incarnations: %q", p.what, p.a)
		}
		if !strings.Contains(p.a, g1) || !strings.Contains(p.b, g2) {
			t.Fatalf("%s %q / %q does not carry its generation", p.what, p.a, p.b)
		}
	}

	// A hold subject and its release claim must both be scoped by generation, and
	// the discard's enumeration filter must reach one incarnation's holds and no
	// other's — it is the only thing that touches $MQTT_qos2in on a discard now, so
	// a filter that widened would destroy another incarnation's session state.
	if a, b := mqttQoS2HoldSubject(idHash, g1, 7), mqttQoS2HoldSubject(idHash, g2, 7); a == b {
		t.Fatalf("hold subject is shared across incarnations: %q", a)
	}
	if a, b := mqttQoS2ClaimSubject(idHash, g1, 7), mqttQoS2ClaimSubject(idHash, g2, 7); a == b {
		t.Fatalf("release claim subject is shared across incarnations: %q", a)
	}
	own := mqttQoS2HoldWalkFilter(idHash, g1)
	if !testSubjectMatchesFilter(mqttQoS2HoldSubject(idHash, g1, 7), own) {
		t.Fatalf("%q must match its own incarnation's hold subject", own)
	}
	if testSubjectMatchesFilter(mqttQoS2HoldSubject(idHash, g2, 7), own) {
		t.Fatalf("%q must NOT be able to reach another incarnation's hold subject", own)
	}
	if testSubjectMatchesFilter(mqttQoS2ClaimSubject(idHash, g1, 7), own) {
		t.Fatalf("%q must NOT match a release claim; claims are not walked as holds", own)
	}
}

// testSubjectMatchesFilter applies NATS subject-filter semantics ("*" matches
// exactly one token, ">" matches one or more trailing tokens). The server's own
// matcher lives in a package this one cannot import, and the purge filters here
// only ever use those two forms.
func testSubjectMatchesFilter(subject, filter string) bool {
	st, ft := strings.Split(subject, "."), strings.Split(filter, ".")
	for i, tok := range ft {
		if tok == ">" {
			return i < len(st) // ">" needs at least one token to consume
		}
		if i >= len(st) {
			return false
		}
		if tok != "*" && tok != st[i] {
			return false
		}
	}
	return len(st) == len(ft)
}

// TestSessGenContinuity is test 0f: a persistent session keeps its incarnation
// generation across a resume — so it still finds its own PUBRELs and QoS 2 holds —
// and gets a new one only when it is discarded. A record carrying no generation is
// refused outright.
func TestSessGenContinuity(t *testing.T) {
	t.Parallel()
	_, nc := runNATS(t)

	s := testRigServer(t, nc, "node1")

	c := s.createInternalAccountClient()
	asm, err := s.getOrCreateMQTTAccountSessionManager(c)
	if err != nil {
		t.Fatalf("getOrCreateMQTTAccountSessionManager: %v", err)
	}
	opts := s.getOpts()

	const clientID = "continuity"
	sess, existed, err := asm.createOrRestoreSession(clientID, opts)
	if err != nil || existed {
		t.Fatalf("createOrRestoreSession: existed=%v err=%v", existed, err)
	}
	testAcceptRigConnection(t, asm, sess, s.createInternalAccountClient())
	gen := sess.gen
	if !mqttValidSessGen(gen) {
		t.Fatalf("a new session must mint a generation, got %q", gen)
	}
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("save: %v", err)
	}

	// A resume must PRESERVE the generation, or the session would look for its
	// PUBRELs and QoS 2 holds under names nothing ever wrote.
	asm.removeSession(sess, true)
	resumed, existed, err := asm.createOrRestoreSession(clientID, opts)
	if err != nil || !existed {
		t.Fatalf("createOrRestoreSession (resume): existed=%v err=%v", existed, err)
	}
	if resumed.gen != gen {
		t.Fatalf("resume re-minted the generation: %q -> %q", gen, resumed.gen)
	}

	// A discard re-mints, and everything derived from the generation moves with it.
	if err := resumed.clear(false); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if resumed.gen == gen {
		t.Fatal("clear() must re-mint the incarnation generation")
	}
	if !mqttValidSessGen(resumed.gen) {
		t.Fatalf("clear() minted an invalid generation %q", resumed.gen)
	}

	// A record written before generations existed is REJECTED rather than resumed on
	// hash-only names. Such a session has no identity to scope an arbitration with,
	// so its inbound QoS 2 release could not be arbitrated against a discard and the
	// discard would fall back to a blind hash-wide purge — destroying a held payload
	// whose releaser claimed it and then died. Refusing the record is the alternative
	// to that silent loss; the broker is pre-release, so the store is recreated.
	const noGenID = "no-generation"
	ps := mqttPersistedSession{ID: noGenID, Subs: map[string]byte{"foo": 1}}
	b, err := json.Marshal(&ps)
	if err != nil {
		t.Fatalf("marshal generation-less record: %v", err)
	}
	if bytes := string(b); strings.Contains(bytes, `"gen"`) {
		t.Fatalf("an empty generation must be omitted from the record, got %s", bytes)
	}
	if _, err := asm.jsa.storeSessionMsg(asm.domainTk, getHash(noGenID), 0, b); err != nil {
		t.Fatalf("store generation-less session record: %v", err)
	}
	if _, _, err := asm.createOrRestoreSession(noGenID, opts); err == nil {
		t.Fatal("a session record with no incarnation generation must fail closed, not resume on hash-only names")
	}
}

// TestSessGenFromRecordFailsClosed pins that a stored incarnation generation is
// validated before any name or purge filter is built from it.
//
// The record is not a trusted input — a future broker or a hand edit can put
// anything there — and everything downstream is built by
// concatenation. A value carrying a wildcard or a subject separator would either
// produce an unusable durable name or, far worse, WIDEN the QoS 2 hold
// enumeration filter beyond this incarnation, reaching records the session has no
// claim on.
//
// EMPTY fails closed too, and that is deliberate rather than incidental: it is the
// shape of a record written before generations existed, and such a session has no
// identity to scope an arbitration with — so its inbound QoS 2 release could not be
// arbitrated against a discard, and the discard would fall back to a blind
// hash-wide purge that destroys a held payload whose releaser claimed it and then
// died. Rejecting the record is the alternative to that silent loss.
func TestSessGenFromRecordFailsClosed(t *testing.T) {
	t.Parallel()
	good := mqttNewSessGen()
	if got, err := mqttSessGenFromRecord(good); err != nil || got != good {
		t.Fatalf("a well-formed generation must be accepted, got %q err=%v", got, err)
	}
	for _, bad := range []string{
		_EMPTY_,
		"*",
		">",
		"a.b",
		good + ".>",
		good[:len(good)-1] + ".",
		good[:len(good)-1],
		good + "x",
		"!!!!!!!!!!!!!!!!!!!!!!",
	} {
		got, err := mqttSessGenFromRecord(bad)
		if err == nil {
			t.Errorf("generation %q was accepted; a malformed one must fail closed", bad)
		}
		if got != _EMPTY_ {
			t.Errorf("a rejected generation must not be coerced to a usable value, got %q", got)
		}
	}

	// The specific hazard, stated as the property it protects: an accepted
	// generation's enumeration filter must never reach outside this client's
	// namespace, nor past this one incarnation.
	f := mqttQoS2HoldWalkFilter("HASH", good)
	if !strings.HasPrefix(f, mqttQoS2IncomingMsgsStreamSubjectPrefix+"HASH.") {
		t.Fatalf("walk filter %q escapes the client's namespace", f)
	}
	if testSubjectMatchesFilter(mqttQoS2HoldSubject("HASH", mqttNewSessGen(), 1), f) {
		t.Fatalf("walk filter %q reaches another incarnation's hold subject", f)
	}
}
