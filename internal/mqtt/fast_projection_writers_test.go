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
	"slices"
	"sort"
	"strings"
	"testing"
)

// mqttFastProjectionWriters is the closed census of production code that creates, replaces or ends
// a fast projection or its recovery state: a key is "function|operation", the value how many times
// the function performs it. A new site, or a function performing one more time, fails the test until
// its row is added here with the transition it implements in the recovery model.
var mqttFastProjectionWriters = map[string]int{
	// Creation of a fast allocation, a restored one, a Fast Hold.
	"trackPublishAs|mqttNewFastAllocation":                          1, // fresh fast allocation (F)
	"mqttNewRestoredFastAllocation|mqttNewFastAllocation":           1, // the restored constructor
	"maybeCompleteFastRecoveryLocked|mqttNewRestoredFastAllocation": 1, // install (Blocked->Installed)
	"endSendCore|mqttNewRestoredFastAllocation":                     1, // uncovered old section restored where nothing is unresolved
	"untrackPublishEntry|mqttNewFastHold":                           1, // consumed here, unanswered: X's own Hold (C->H)
	"settleUnsentRestoredLocked|mqttNewFastHold":                    1, // teardown (immediate or at token close) of a predecessor-attempted X: X's own Hold (I->H)
	// Settlements.
	"beginFastSettlementLocked|fastSettling[]=":        1, // PUBACK (C->S)
	"beginDemotedFastSettlementLocked|fastSettling[]=": 1, // a parked PUBACK on a section quarantine demoted (C->S, reservation kept)
	"beginDeniedFastSettlementLocked|fastSettling[]=":  1, // deny of a restored, unsent X (I->denied)
	"endConfirmedFastSettlement|delete fastSettling":   1, // confirmation / floor / deletion (S->gone)
	"beginDeniedFastSettlementLocked|fast.denied=":     1,
	// The recovery set (qos1_recovery_set.go): its records and their states.
	"recSetLocked|fastRec=":                             1, // the generation's set, on first use
	"resetForReuseLocked|fastRec=":                      1, // generation end, first before any hold release can install
	"fastRecoveryAcceptLocked|bySrc[]=":                 1, // an accepted entry becomes a Blocked record
	"fastRecoveryAcceptLocked|rec.state=":               3, // Installed -> Blocked; Held -> Proven (a torn-down source is never restored); accepted -> Blocked
	"fastRecoveryAcceptLocked|rec.oldSection=":          2, // the old binding's open section at its identifier is its own
	"maybeCompleteFastRecoveryLocked|rec.state=":        1, // Blocked -> Installed
	"fastRecoveryProveSourceLocked|bySrc[]=":            1, // a proof met by no accepted entry yet
	"fastRecoveryProveSourceLocked|rec.state=":          1, // -> Proven
	"fastRecoveryLandedLocked|delete bySrc":             1, // Proven -> gone, once a landed snapshot omits it
	"fastRecoveryOldSectionEndedLocked|rec.oldSection=": 1, // its own old section ended, whatever its parked settle
	"fastRecoveryAfterSectionLocked|delete bySrc":       1, // Installed -> handed off (a frame consumed here)
	"fastRecoveryProjectionGoneLocked|delete bySrc":     1, // its projection consumed here left: handed off
	"fastRecoveryProjectionGoneLocked|rec.state=":       1, // Installed -> Blocked (projection removed, nothing proven)
	"fastRecoveryTeardownLocked|rec.state=":             1, // Blocked -> Held (consumer torn down)
	"withholdForFastRecoveryLocked|orderReplies=":       1,
	"withholdForFastRecoveryLocked|orderReplies[]=":     1, // a later first delivery waits behind a record
	"wakeRecoveryRepliesLocked|delete orderReplies":     1,
	"excludeRestoredHintLocked|delete orderReplies":     1, // a source found gone gives up its place in the order
	"mqttClassifyQoS2Record|rec.state=":                 4, // unrelated: a QoS 2 record's phase (a variable also named rec)
}

func TestFastProjectionWritersAreClosed(t *testing.T) {
	ents, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	found := map[string]int{}
	ctors := map[string]bool{"mqttNewFastAllocation": true, "mqttNewRestoredFastAllocation": true, "mqttNewFastHold": true}
	// The recovery state every write of which is a modeled transition: the barrier's body and its
	// withheld replies, the order hold's replies, the proof set, the owned old sections.
	recoveryState := map[string]bool{"bySrc": true, "orderReplies": true, "fastRec": true}
	for _, e := range ents {
		n := e.Name()
		if !strings.HasSuffix(n, ".go") || strings.HasSuffix(n, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, n, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			fn := fd.Name.Name
			ast.Inspect(fd.Body, func(node ast.Node) bool {
				switch x := node.(type) {
				case *ast.CallExpr:
					if id, ok := x.Fun.(*ast.Ident); ok && ctors[id.Name] {
						found[fn+"|"+id.Name]++
					}
					if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "delete" && len(x.Args) > 0 {
						if sel, ok := x.Args[0].(*ast.SelectorExpr); ok && (sel.Sel.Name == "fastSettling" || recoveryState[sel.Sel.Name]) {
							found[fn+"|delete "+sel.Sel.Name]++
						}
					}
				case *ast.AssignStmt:
					for _, l := range x.Lhs {
						switch lv := l.(type) {
						case *ast.IndexExpr:
							if sel, ok := lv.X.(*ast.SelectorExpr); ok && (sel.Sel.Name == "fastSettling" || recoveryState[sel.Sel.Name]) {
								found[fn+"|"+sel.Sel.Name+"[]="]++
							}
						case *ast.SelectorExpr:
							switch lv.Sel.Name {
							case "fastRecovery":
								found[fn+"|fastRecovery="]++
							case "denied":
								if inner, ok := lv.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "fast" {
									found[fn+"|fast.denied="]++
								}
							case "E":
								if inner, ok := lv.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "body" {
									found[fn+"|body.E="]++
								}
							case "state", "oldSection", "reply":
								if id, ok := lv.X.(*ast.Ident); ok && id.Name == "rec" && lv.Sel.Name != "reply" {
									found[fn+"|rec."+lv.Sel.Name+"="]++ // a recovery record's state (rec is its name everywhere)
								}
							default:
								if recoveryState[lv.Sel.Name] {
									found[fn+"|"+lv.Sel.Name+"="]++
								}
							}
						}
					}
				}
				return true
			})
		}
	}
	var diffs []string
	for k, n := range found {
		if mqttFastProjectionWriters[k] != n {
			diffs = append(diffs, k)
		}
	}
	for k, n := range mqttFastProjectionWriters {
		if n != 0 && found[k] != n {
			diffs = append(diffs, k)
		}
	}
	sort.Strings(diffs)
	for _, k := range slices.Compact(diffs) {
		t.Errorf("fast projection writer %q: found %d, recorded %d", k, found[k], mqttFastProjectionWriters[k])
	}
}
