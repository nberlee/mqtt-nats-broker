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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"strings"
	"testing"
)

// T13d (issue #90 WP3, plan rev 20, N3): EVERY production reader of a register's `Cancelled` bit has
// an EVIDENCE DISPOSITION. The bit is no longer evidence that a PUBLISH was never sent (arm 4 is
// marker-only, WP3 edit 1): a reader may treat it as a shape constraint, a provenance check, a
// trigger for a MARKER probe, the recogniser of a refuted (marker-absent) clearance, its own
// write's idempotence, the tombstone of an exchange a withdrawal positively ENDED, a conservative
// exclusion that destroys nothing, or issue #300's experimental affine class — and never as a
// licence to destroy or free an ordinary register on the bit alone. A new reader fails this census
// until it is classified here. Writers are T32's (TestCancellationRegisterProducersAreFrozen).

// cancelledDisposition is what a read of the bit decides.
type cancelledDisposition string

const (
	// A SHAPE rule (decode validation, a transition kind's body rule, a boundary refusal): the bit
	// constrains which bodies are writable; it licenses nothing.
	cancelledShape cancelledDisposition = "shape"
	// The written PROVENANCE decides (a pending fence), never the bit's presence.
	cancelledProvenance cancelledDisposition = "provenance"
	// The bit only TRIGGERS or routes a decision taken on the allocation's unsent MARKER
	// (standing: genuine cancellation; absent: possibly attempted; unread: nothing concluded).
	cancelledMarkerGated cancelledDisposition = "marker-gated"
	// The recogniser or builder of a REFUTED cancellation's clearance, admitted by the write
	// boundary only on the marker's authoritative absence (WP3 edit 3).
	cancelledRefutedClearance cancelledDisposition = "refuted-clearance"
	// The writer recognising an existing tombstone of its own allocation (idempotence): nothing is
	// destroyed or freed on it.
	cancelledIdempotence cancelledDisposition = "idempotence"
	// The tombstone a WITHDRAWAL wrote beside an exchange it positively ended: the decision rests
	// on the ended exchange (or is routed through the door, which re-checks marker and phase).
	cancelledEndedWithdrawal cancelledDisposition = "ended-withdrawal"
	// Conservative: the bit EXCLUDES the record from a claim, contest or admission, or retains
	// it; nothing is destroyed or freed on it.
	cancelledConservative cancelledDisposition = "conservative"
	// Issue #300's EXPERIMENTAL AFFINE claim pass: a matching-nonce slot-only tombstone is that
	// class's close decision and its exact generation is DELETED on the bit. Outside the ordinary
	// contract (P-f); recorded here so the uniform rule (Q3) can see it, not classified as evidence-safe.
	cancelledAffineClaimClose cancelledDisposition = "affine-claim-close"
)

// cancelledBacking names the behavioural tests that witness each disposition.
var cancelledBacking = map[cancelledDisposition][]string{
	cancelledShape:      {"TestUnmarkedCancelledRegisterIsRefused", "TestPendingFenceProvenanceIsEnforcedAtTheBoundary"},
	cancelledProvenance: {"TestCopiedFreshAdmissionTombstoneIsNotAFence"},
	cancelledMarkerGated: {"TestMarkerlessCancelledRegisterRestoresActingOnColdResume",
		"TestMarkerBackedCancellationStillWithdraws", "TestMQTTSlotAuthorityCancellationIsNotNonTransmission",
		"TestALateAdmissionsMovedTombstoneWithoutItsMarkerIsPreserved"},
	cancelledRefutedClearance: {"TestMQTTAckArrowClearsAKnownFalseCancellation",
		"TestMQTTAcquisitionOverAGenuineCancellationIsRefused"},
	cancelledIdempotence:     {"TestWithdrawCancellationTombstoneEndsTheObligation"},
	cancelledEndedWithdrawal: {"TestWithdrawLandedBeforeACrashIsFinishedByTheNextPass"},
	cancelledConservative:    {"TestPendingFenceFromTheProducerIsDroppedOnColdResume"},
	cancelledAffineClaimClose: {"TestPendingFenceFromTheProducerIsDroppedOnColdResume",
		"TestMarkerBackedCancellationStillWithdraws"},
}

// frozenCancelledReaders is the FROZEN census: every production function reading `.Cancelled`
// (outside an assignment's left-hand side), the number of reads, its disposition, and why. Frozen
// against the issue #99/issue #90 working tree of 2026-10-08 (base HEAD 660a82e plus the uncommitted
// WP2/WP3 edits).
var frozenCancelledReaders = map[string]struct {
	n    int
	disp cancelledDisposition
	why  string
}{
	"mqttValidateInflightShape": {3, cancelledShape,
		"decode validation: a pending store body carries no cancellation; a cancelled record cannot sit past PUBLISH with a stored PUBREL"},
	"mqttValidateCancelOrigin": {2, cancelledShape, "Cancelled iff CancelOrigin: an unmarked cancellation is refused, never inferred"},
	"mqttCheckTransitionKindRules": {1, cancelledShape,
		"the tombstone-register kind's body rule: only an untokened ordinary publish cancellation"},
	"checkPairBindings": {1, cancelledShape, "a tombstone-register create allocates nothing"},
	"checkRegisterReplacements": {3, cancelledShape,
		"only the tombstone kinds may set the bit, and only over an uncancelled untokened publish occupant"},
	"mqttPendingFenceBodyOK": {1, cancelledProvenance, "a pending fence is identified by CancelOrigin = pending-create, never by sparsity"},
	"mqttClassifyInflightSlot": {1, cancelledMarkerGated,
		"a cancelled occupant is decided by its probed marker: standing reaps (through the door), absent falls through as possibly attempted, unread abandons"},
	"runInflightAdmission": {1, cancelledMarkerGated,
		"the pre-classification marker probe's trigger"},
	"settleOwnLandedRegister": {1, cancelledMarkerGated,
		"our own ended (withdrawn) tombstone is reaped only through the gated door and the allocation abandoned"},
	"recoverInflightRegistersOnce": {6, cancelledMarkerGated,
		"the genuine-cancellation arm requires the walked marker (edit 4; and its observation seam); the custody-contest exclusions are conservative routings. (The exchange-reach exemption for a cancelled register was REMOVED: an occupant cancellation without its exchange is P-d2 and reserved like any register.)"},
	"mqttClearsCancellation": {2, cancelledRefutedClearance, "the SHAPE half of the clearance; the boundary's evidence half requires the marker absent"},
	"mqttAdvanceExchangeAckTransition": {1, cancelledRefutedClearance,
		"the acknowledgement's builder clears an occupant cancellation; checkRefutedCancellation admits it only on the marker's absence"},
	"composeAcquisition": {1, cancelledRefutedClearance,
		"a retransmission's acquisition clears an occupant cancellation; refused at the boundary while the marker stands"},
	"mqttOwnOccupantCancellation": {1, cancelledMarkerGated,
		"selects only our own moved occupant cancellation to hand back to the gated door, which decides on the standing marker (issue #207)"},
	"markInflightRegisterCancelled": {1, cancelledIdempotence, "an already-cancelled occupant of ours: AlreadySet, nothing destroyed"},
	"markInflightRegisterCancelledPending": {1, cancelledIdempotence,
		"the conflict branch meets our own same-nonce tombstone: nothing rewritten"},
	"landedRegisterSeq": {1, cancelledEndedWithdrawal,
		"our landed register already withdrawn: not confirmed (no live entry for an ended exchange)"},
	"endUnsentBeforeDestroy": {1, cancelledEndedWithdrawal,
		"after a LANDED withdrawal, only OUR tombstone (by identity) may be deleted"},
	"retainedPairVerdict": {1, cancelledEndedWithdrawal, "a tombstone over an ENDED retained exchange"},
	"claimRecoveredInflight": {2, cancelledAffineClaimClose,
		"issue #300's slot-only claim pass: a cancelled record is never a transferable claim (conservative), but a " +
			"matching-nonce affine tombstone is that class's close decision and is DELETED on the bit (open Q3 question)"},
	"disposeSettledAffineRegister": {1, cancelledConservative, "a cancelled register is RETAINED by the orphan sweep"},
	"pubRelAdmissionContext":       {1, cancelledConservative, "a cancelled slot contradicts a stored PUBREL: admission refused"},
}

// scanCancelledReaders counts, per enclosing production function, the `.Cancelled` selectors
// that are not an assignment's target.
func scanCancelledReaders(t *testing.T) map[string]int {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	out := map[string]int{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(fset, name, nil, 0)
		if perr != nil {
			t.Fatalf("parsing %s: %v", name, perr)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			lhs := map[ast.Expr]bool{}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				if as, ok := n.(*ast.AssignStmt); ok {
					for _, l := range as.Lhs {
						lhs[l] = true
					}
				}
				return true
			})
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "Cancelled" && !lhs[sel] {
					out[fd.Name.Name]++
				}
				return true
			})
		}
	}
	return out
}

// TestEveryCancelledReaderHasAnEvidenceDisposition is T13d.
func TestEveryCancelledReaderHasAnEvidenceDisposition(t *testing.T) {
	t.Parallel()
	got := scanCancelledReaders(t)
	var diffs []string
	for fn, n := range got {
		if want, ok := frozenCancelledReaders[fn]; !ok || want.n != n {
			diffs = append(diffs, fn+": source has "+itoa(n)+" read(s) of Cancelled, frozen has "+itoa(want.n))
		}
	}
	for fn, want := range frozenCancelledReaders {
		if _, ok := got[fn]; !ok {
			diffs = append(diffs, fn+": frozen with "+itoa(want.n)+" read(s) but gone from the source (stale row)")
		}
	}
	sort.Strings(diffs)
	for _, d := range diffs {
		t.Errorf("Cancelled reader census: %s", d)
	}
	exists := testNames(t)
	for disp, tests := range cancelledBacking {
		for _, name := range tests {
			if !exists[name] {
				t.Errorf("disposition %s is backed by %s, which does not exist", disp, name)
			}
		}
	}
	for fn, row := range frozenCancelledReaders {
		if len(cancelledBacking[row.disp]) == 0 {
			t.Errorf("%s: disposition %s has no behavioural backing", fn, row.disp)
		}
		if row.why == _EMPTY_ {
			t.Errorf("%s: a disposition without its reason", fn)
		}
	}
}
