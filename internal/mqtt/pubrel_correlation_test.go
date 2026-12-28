package mqtt

import (
	"strings"
	"testing"
)

// TestPubRelCorrelationRoundTrip pins that a stored PUBREL names the source
// delivery it completes, and that the identifier itself still parses exactly as
// before.
//
// Regression: a PUBREL carried only the packet identifier, so after a restart
// nothing linked it back to the delivery it completed — cpending is memory-only.
// A redelivery of that source then allocated a FRESH identifier and resent the
// payload of an exchange already past PUBREC.
func TestPubRelCorrelationRoundTrip(t *testing.T) {
	t.Parallel()
	const (
		pi     = uint16(4242)
		srcDur = "abcdef0123456789_XYZ"
		srcSeq = uint64(987654321)
	)
	msg, hdrLen := mqttNewCorrelatedPubRel(pi, "xxxxxxxxxxxxxxxxxxxxxx", srcDur, srcSeq, _EMPTY_)
	hdr := msg[:hdrLen]

	if got := mqttParsePubRelNATSHeader(hdr); got != pi {
		t.Fatalf("packet identifier = %v, want %v", got, pi)
	}
	corr := mqttParsePubRelCorrelation(hdr)
	if !corr.Ok {
		t.Fatal("a correlated PUBREL must parse as correlated")
	}
	if corr.SrcDur != srcDur || corr.SrcSeq != srcSeq {
		t.Fatalf("correlation = (%q, %v), want (%q, %v)", corr.SrcDur, corr.SrcSeq, srcDur, srcSeq)
	}

	// The header length must cover exactly the headers, and the body must be empty
	// — a PUBREL record carries no payload.
	if hdrLen != len(msg) {
		t.Errorf("headerLen = %v, want the whole message (%v)", hdrLen, len(msg))
	}
}

// TestPubRelUncorrelatedCarriesItsOwner pins what replaced the old byte-identity
// contract, and the replacement is the point.
//
// An uncorrelated PUBREL — which a retained QoS 2 send produces — used to be
// byte-identical to the plain form. It is not any more, and must not be: every
// stored PUBREL now carries a MANDATORY owner identity, because that is what
// makes the record evidence about one exchange rather than a bare claim on a
// packet identifier. A record with no owner is refused by every reader, so
// producing one would only create residue.
//
// The parse direction is unchanged and still asserted: a record carrying no
// correlation headers parses as uncorrelated rather than as a correlation to
// some sequence 0.
func TestPubRelUncorrelatedCarriesItsOwner(t *testing.T) {
	t.Parallel()
	const pi = uint16(7)
	const owner = "xxxxxxxxxxxxxxxxxxxxxx"
	plain, plainLen := mqttNewDeliverablePubRel(pi)
	got, gotLen := mqttNewCorrelatedPubRel(pi, owner, _EMPTY_, 0, _EMPTY_)
	if gotLen != len(got) {
		t.Fatalf("headerLen = %v, want the whole message (%v)", gotLen, len(got))
	}
	// It differs from the plain form by exactly the owner header, and nothing else.
	if string(got) == string(plain) {
		t.Fatal("an uncorrelated PUBREL must now carry its owner identity, not be byte-identical to the plain form")
	}
	if o := mqttParsePubRelOwner(got[:gotLen]); !o.valid() || o.Nonce != owner {
		t.Fatalf("the owner identity must round-trip on an uncorrelated record, got %+v", o)
	}
	if corr := mqttParsePubRelCorrelation(got[:gotLen]); corr.Ok {
		t.Errorf("a record with no source headers must parse as uncorrelated, got %+v", corr)
	}
	// And an owner-less build is REFUSED rather than silently producing the old form.
	if msg, n := mqttNewCorrelatedPubRel(pi, _EMPTY_, _EMPTY_, 0, _EMPTY_); msg != nil || n != 0 {
		t.Fatalf("building a PUBREL with no owner identity must be refused, got %q/%v", msg, n)
	}
	if corr := mqttParsePubRelCorrelation(plain[:plainLen]); corr.Ok {
		t.Errorf("a PUBREL carrying no correlation headers must parse as uncorrelated, got %+v", corr)
	}
	if got := mqttParsePubRelNATSHeader(plain[:plainLen]); got != pi {
		t.Errorf("packet identifier = %v, want %v", got, pi)
	}
}

// TestPubRelCorrelationRejectsPartialRecords: a half-correlated record must be
// treated as uncorrelated, never as a correlation to a sequence no delivery has.
func TestPubRelCorrelationRejectsPartialRecords(t *testing.T) {
	t.Parallel()
	for name, hdr := range map[string]string{
		"no headers at all": hdrLine + _CRLF_,
		"durable only":      hdrLine + mqttPubRelSrcDurHeader + ":DUR" + _CRLF_ + _CRLF_,
		"sequence only":     hdrLine + mqttPubRelSrcSeqHeader + ":5" + _CRLF_ + _CRLF_,
		"zero sequence":     hdrLine + mqttPubRelSrcDurHeader + ":DUR" + _CRLF_ + mqttPubRelSrcSeqHeader + ":0" + _CRLF_ + _CRLF_,
		"malformed sequence": hdrLine + mqttPubRelSrcDurHeader + ":DUR" + _CRLF_ +
			mqttPubRelSrcSeqHeader + ":notanumber" + _CRLF_ + _CRLF_,
	} {
		if corr := mqttParsePubRelCorrelation([]byte(hdr)); corr.Ok {
			t.Errorf("%s: parsed as correlated (%+v); a partial record must be uncorrelated", name, corr)
		}
	}
	if corr := mqttParsePubRelCorrelation(nil); corr.Ok {
		t.Error("a nil header block must parse as uncorrelated")
	}
}

// TestPubRelMsgIdIdentity pins what the deduplication identity distinguishes. It
// must separate different exchanges — otherwise one exchange's store would
// suppress another's — and it must separate ATTEMPTS of the same exchange, which
// is what lets a recreate escape a poisoned identity.
//
// Deduplication entries outlive their messages, so re-storing under the same id
// inside the window is accepted as a duplicate that stores nothing. A recreate
// that has verified its record absent therefore bumps the attempt rather than
// retrying under an id the server will swallow.
func TestPubRelMsgIdIdentity(t *testing.T) {
	t.Parallel()
	base := mqttPubRelMsgId("hash", "DUR", 5, 0)
	for name, other := range map[string]string{
		"different client":   mqttPubRelMsgId("other", "DUR", 5, 0),
		"different durable":  mqttPubRelMsgId("hash", "OTHER", 5, 0),
		"different sequence": mqttPubRelMsgId("hash", "DUR", 6, 0),
		"different attempt":  mqttPubRelMsgId("hash", "DUR", 5, 1),
	} {
		if other == base {
			t.Errorf("%s produced the same identity %q", name, other)
		}
	}
	if again := mqttPubRelMsgId("hash", "DUR", 5, 0); again != base {
		t.Errorf("the identity must be deterministic: %q vs %q", again, base)
	}
	// It has to be usable as a NATS header value.
	if strings.ContainsAny(base, "\r\n :") {
		t.Errorf("identity %q contains characters that cannot appear in a header value", base)
	}
}

// TestCorrelatedPubRelCarriesMsgIdOnlyWhenAsked: the deduplication identity is
// opt-in per store, because it is only safe where a presence check backs it up.
// The ordinary PUBREC path deliberately omits it — there, the only legitimate
// re-store of the same (durable, sequence) is the post-restart one that follows a
// redelivery, and a surviving dedupe entry would silently drop it, leaving the
// client waiting for a PUBREL that will never exist.
func TestCorrelatedPubRelCarriesMsgIdOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	without, wl := mqttNewCorrelatedPubRel(9, "xxxxxxxxxxxxxxxxxxxxxx", "DUR", 3, _EMPTY_)
	if got := getHeader(JSMsgId, without[:wl]); len(got) != 0 {
		t.Errorf("an unasked-for deduplication identity was written: %q", got)
	}
	id := mqttPubRelMsgId("hash", "DUR", 3, 2)
	with, l := mqttNewCorrelatedPubRel(9, "xxxxxxxxxxxxxxxxxxxxxx", "DUR", 3, id)
	if got := string(getHeader(JSMsgId, with[:l])); got != id {
		t.Errorf("deduplication identity = %q, want %q", got, id)
	}
	// The correlation must survive alongside it.
	if corr := mqttParsePubRelCorrelation(with[:l]); !corr.Ok || corr.SrcDur != "DUR" || corr.SrcSeq != 3 {
		t.Errorf("correlation was disturbed by the deduplication identity: %+v", corr)
	}
	if got := mqttParsePubRelNATSHeader(with[:l]); got != 9 {
		t.Errorf("packet identifier = %v, want 9", got)
	}
}

// A stored PUBREL differs from the deliverable form by the owner header ALONE, which is mandatory:
// the owner identity is what turns a stored PUBREL from a claim on a packet identifier into evidence
// about one exchange.
func TestOrdinaryPubRelFormsAreUnchanged(t *testing.T) {
	t.Parallel()
	const owner = "xxxxxxxxxxxxxxxxxxxxxx"
	plain, plainLen := mqttNewDeliverablePubRel(9)
	got, gotLen := mqttNewCorrelatedPubRel(9, owner, _EMPTY_, 0, _EMPTY_)
	if string(got) == string(plain) {
		t.Fatalf("the owner header is mandatory, so the stored form cannot equal the "+
			"deliverable one: %q", got)
	}
	// And it differs by the owner header ALONE: removing it recovers the plain form
	// exactly, which is what "an addition to the encoding, not a change to it" means.
	ownerHdr := mqttPubRelOwnerHeader + ":" + owner + _CRLF_
	if stripped := strings.Replace(string(got[:gotLen]), ownerHdr, _EMPTY_, 1); stripped != string(plain[:plainLen]) {
		t.Fatalf("the stored form differs from the deliverable one by more than the owner "+
			"header:\n want %q\n got  %q", plain[:plainLen], stripped)
	}
	// The owner round-trips, so the header is evidence rather than padding.
	if o := mqttParsePubRelOwner(got[:gotLen]); !o.valid() || o.Nonce != owner {
		t.Fatalf("the owner identity does not round-trip: %+v", o)
	}
	// The builder REFUSES a form with no owner, which is the property that makes the
	// inequality above a rule rather than an accident.
	if msg, _ := mqttNewCorrelatedPubRel(9, _EMPTY_, _EMPTY_, 0, _EMPTY_); msg != nil {
		t.Fatalf("a stored PUBREL with no exchange identity must not be built: %q", msg)
	}
	// A correlated PUBREL: the two source headers and the
	// deduplication identity, in the order they have always been written.
	corr, corrLen := mqttNewCorrelatedPubRel(9, "xxxxxxxxxxxxxxxxxxxxxx", "$MQTT_SHARED_0123456789abcdef_1", 17, "q2rel.x.y.17.0")
	hdr := string(corr[:corrLen])
	if strings.Contains(hdr, mqttPubRelRetiredAffClaimHeader) || strings.Contains(hdr, mqttPubRelRetiredAffCopyHeader) {
		t.Fatalf("a correlated PUBREL grew a retired header: %q", hdr)
	}
	if c := mqttParsePubRelCorrelation(corr[:corrLen]); !c.Ok || c.SrcDur != "$MQTT_SHARED_0123456789abcdef_1" || c.SrcSeq != 17 {
		t.Fatalf("the source correlation no longer round-trips: %+v", c)
	}
	if _, err := mqttDecodeStoredPubRel(corr[:corrLen]); err != nil {
		t.Fatalf("the form this broker writes was refused by its own decode: %v", err)
	}
}
