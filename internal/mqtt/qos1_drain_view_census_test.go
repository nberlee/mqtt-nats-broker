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
	"testing"
)

// The decisions that join the QoS 1 fast path and the drains, and the question each must ask
// (qos1_drain_view.go). A drain record never names a fast delivery, so the fast path asks the drains
// only at fresh admission, and every drain decision that would act on a source's absence from its
// claims (acknowledge it away, remove or retire the drain, delete its consumer) asks the FAST-HELD
// question through the two restriction predicates.
var mqttFastDrainDecisions = map[string]struct {
	file  string
	query string
	calls int // one per decision site in the function: an arm dropping its question changes it
}{
	"trackPublishAs":             {"qos_track.go", "fastAdmissionBlockedLocked", 1},
	"fastAdmissionBlockedLocked": {"qos1_drain_view.go", "fastDrainNamesDurableLocked", 1},
	"sourceRestrictedLocked":     {"inflight_register.go", "fastHeldSourceLocked", 1},
	"durableRestrictedLocked":    {"inflight_register.go", "fastHeldDurableLocked", 1},
	"fastHeldDurableLocked":      {"qos1_drain_view.go", "fastRecoveryNamesLocked", 1},
	"fastHeldSourceLocked":       {"qos1_drain_view.go", "fastRecoveryNamesLocked", 1},
	"settleRestoredDowngrades":   {"sub_rollback.go", "fastHeldDurableLocked", 1},
}

// mqttFastDrainInstallers are the only fast-path functions that may read drain state directly.
var mqttFastDrainInstallers = map[string]bool{}

// TestFastPathDrainDecisionsAskTheStoredView: every listed decision calls its question, and no
// fast-path function outside the installers and the query file reads drain state directly.
func TestFastPathDrainDecisionsAskTheStoredView(t *testing.T) {
	fset := token.NewFileSet()
	parsed := map[string]*ast.File{}
	parse := func(name string) *ast.File {
		if f := parsed[name]; f != nil {
			return f
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed[name] = f
		return f
	}
	calls := func(fd *ast.FuncDecl, name string) int {
		n := 0
		ast.Inspect(fd.Body, func(node ast.Node) bool {
			if c, ok := node.(*ast.CallExpr); ok {
				if s, ok := c.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == name {
					n++
				}
			}
			return true
		})
		return n
	}
	for fn, want := range mqttFastDrainDecisions {
		var decl *ast.FuncDecl
		for _, d := range parse(want.file).Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.Name == fn && fd.Body != nil {
				decl = fd
			}
		}
		if decl == nil {
			t.Errorf("%s: no function %s: the census names a decision that no longer exists", want.file, fn)
			continue
		}
		if got := calls(decl, want.query); got != want.calls {
			t.Errorf("%s: %s asks %s at %d site(s), want %d: a decision about a drain claim was added or dropped",
				want.file, fn, want.query, got, want.calls)
		}
	}
	for _, name := range []string{"qos1_fast.go", "qos1_restore.go", "qos1_checkpoint_writer.go", "qos1_checkpoint.go"} {
		for _, d := range parse(name).Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil || mqttFastDrainInstallers[fd.Name.Name] {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.SelectorExpr:
					switch x.Sel.Name {
					case "drainByDur", "seqs", "drainForDurableLocked", "drainSeqLocked", "drains", "adoptedDrains":
						t.Errorf("%s: %s reads drain state (%s) outside the stored view", name, fd.Name.Name, x.Sel.Name)
					}
				}
				return true
			})
		}
	}
}
