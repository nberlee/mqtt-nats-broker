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

// TestEveryLadderExitAfterItsSubjectOwesTheWithdrawal holds the admission ladder to its exit rule:
// once runInflightAdmission knows its register subject, every abandonment goes through
// abandonAdmissionOwingWithdrawal, since an attempt left unsettled across any re-read can land
// after it. A plain abandonInflightRegister is allowed only before the subject is derived, where
// nothing was written.
//
// Mutation: any exit after the subject reverted to the plain abandonment -> this test fails.
func TestEveryLadderExitAfterItsSubjectOwesTheWithdrawal(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "inflight_register.go", nil, 0)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var fn *ast.FuncDecl
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.Name == "runInflightAdmission" {
			fn = fd
		}
	}
	if fn == nil {
		t.Fatal("runInflightAdmission not found")
	}
	subjectAt := token.NoPos
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		as, ok := n.(*ast.AssignStmt)
		if !ok || subjectAt.IsValid() || len(as.Lhs) != 1 || len(as.Rhs) != 1 {
			return true
		}
		if id, ok := as.Lhs[0].(*ast.Ident); ok && id.Name == "subject" {
			if call, ok := as.Rhs[0].(*ast.CallExpr); ok {
				if fid, ok := call.Fun.(*ast.Ident); ok && fid.Name == "mqttInflightSubject" {
					subjectAt = as.Pos()
				}
			}
		}
		return true
	})
	if !subjectAt.IsValid() {
		t.Fatal("the ladder's subject derivation was not found")
	}
	owing := 0
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		switch sel.Sel.Name {
		case "abandonInflightRegister":
			if call.Pos() > subjectAt {
				t.Errorf("%s: a ladder exit after the subject abandons without the withdrawal it may owe",
					fset.Position(call.Pos()))
			}
		case "abandonAdmissionOwingWithdrawal", "releaseUnsubmittedAllocation":
			if call.Pos() > subjectAt {
				owing++
			}
		}
		return true
	})
	// Exhaustion, receipt pressure and the classifier's give-up dispositions: fewer means the scan
	// stopped reaching them.
	if owing < 10 {
		t.Fatalf("the scan found only %d owing exits after the subject: it is not reaching the ladder", owing)
	}
}
