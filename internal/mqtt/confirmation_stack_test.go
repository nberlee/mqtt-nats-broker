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
	"os/exec"
	"strings"
	"testing"
	"unsafe"
)

// testConfirmationNeeds is a frame as large as the calls of a confirmation may be together without
// copying the stack that mqttGrowStackForConfirmation left: its own frame, less what the test's calls
// around it take.
const testConfirmationNeeds = mqttConfirmationStackBytes - 256

// testNeedStack calls with a frame of testConfirmationNeeds bytes.
//
//go:noinline
func testNeedStack() {
	var frame [testConfirmationNeeds]byte
	testHoldFrame(&frame)
}

//go:noinline
func testHoldFrame(*[testConfirmationNeeds]byte) {}

// testAddressOf is where p points, as a number: the runtime corrects a pointer when it copies a stack,
// and leaves a number as it was.
//
//go:noinline
func testAddressOf(p *byte) uintptr { return uintptr(unsafe.Pointer(p)) }

// testStackCopiedBy reports whether the calling goroutine's stack was copied while f ran: a copy puts
// every variable on it at another address.
//
//go:noinline
func testStackCopiedBy(f func()) bool {
	var here byte
	before := testAddressOf(&here)
	f()
	return testAddressOf(&here) != before
}

// A confirmation's goroutine that had its stack grown first is not copied again by calls that need as
// much as the grown frame holds: the copy happened before any lock. Without the growth the same calls copy
// the stack of a new goroutine, which is what a confirmation did under the session lock.
func TestAConfirmationsStackIsGrownBeforeItsCalls(t *testing.T) {
	if os.Getenv(testStackProbeEnv) == "" {
		testRunStackProbeInItsOwnProcess(t)
		return
	}
	copied := func(grown bool) bool {
		res := make(chan bool)
		go func() {
			if grown {
				mqttGrowStackForConfirmation()
			}
			res <- testStackCopiedBy(testNeedStack)
		}()
		return <-res
	}
	for i := 0; i < 100; i++ {
		if copied(true) {
			t.Fatalf("goroutine %d: its stack was copied by calls that need %d bytes, after it was grown for %d",
				i, testConfirmationNeeds, mqttConfirmationStackBytes)
		}
	}
	// What the growth is for, where it can be seen: the runtime starts goroutines on a larger stack once the
	// goroutines of the process use more on average, and then neither one copies.
	if !copied(false) {
		t.Logf("a new goroutine of this process holds %d bytes without a copy: the growth has nothing to move here",
			testConfirmationNeeds)
	}
}

// testStackProbeEnv marks the process that testRunStackProbeInItsOwnProcess starts.
const testStackProbeEnv = "MQTTNB_TEST_CONFIRMATION_STACK_PROBE"

// testRunStackProbeInItsOwnProcess runs the calling test again in a process of its own, in which a stack
// moves only when it grows. The probe tells a copy by an address, and a shrink is a copy too: a collection
// shrinks a stack it finds almost unused, and a goroutine that the runtime uses again can carry a shrink
// that an earlier collection asked for, carried out at some later call. Nothing set from inside a test
// takes that back. So this process never shrinks a stack, from its start; it starts every goroutine on the
// runtime's smallest stack, not on one sized by what earlier goroutines used; and it does not collect.
func testRunStackProbeInItsOwnProcess(t *testing.T) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("the test binary's path: %v", err)
	}
	godebug := "gcshrinkstackoff=1,adaptivestackstart=0"
	if set := os.Getenv("GODEBUG"); set != "" {
		godebug = set + "," + godebug // the runtime reads it left to right, and the later setting holds
	}
	cmd := exec.Command(exe, "-test.run=^"+t.Name()+"$", "-test.count=1", "-test.v", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), testStackProbeEnv+"=1", "GODEBUG="+godebug, "GOGC=off", "GOMEMLIMIT=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the probe's process: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "--- PASS: "+t.Name()+" ") {
		t.Fatalf("the probe's process ended without running the probe:\n%s", out)
	}
	t.Logf("the probe's process:\n%s", out)
}

// Every goroutine that is started for a confirmation grows its stack before anything of the confirmation
// runs: the first statement of its function that is not a defer.
//
// WHAT THIS PROVES, and what it does not. It reads the package's production syntax, because where the
// runtime copies a stack cannot be seen from a test of the confirmation: without the growth the copy
// lands at whichever call is the first not to fit, under the session lock or not, from one run to the
// next. That the call grows the stack is TestAConfirmationsStackIsGrownBeforeItsCalls; what it is worth
// is the benchmark's to show. A confirmation on a goroutine that was not started for it (the read loop of
// a connection without a server, the settlement driver) is not its subject.
func TestAGoroutineStartedForAConfirmationGrowsItsStackFirst(t *testing.T) {
	calls := func(n ast.Node, name string) (found bool) {
		ast.Inspect(n, func(n ast.Node) bool {
			if c, ok := n.(*ast.CallExpr); ok {
				switch fun := c.Fun.(type) {
				case *ast.Ident:
					found = found || fun.Name == name
				case *ast.SelectorExpr:
					found = found || fun.Sel.Name == name
				}
			}
			return !found
		})
		return found
	}
	started := 0
	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		// A function literal is a goroutine's when a go statement calls it or startGoRoutine is given it.
		check := func(lit *ast.FuncLit) {
			if !calls(lit.Body, "confirmFastSettlement") {
				return
			}
			started++
			for _, st := range lit.Body.List {
				if _, deferred := st.(*ast.DeferStmt); deferred {
					continue
				}
				if e, ok := st.(*ast.ExprStmt); !ok || !calls(e, "mqttGrowStackForConfirmation") || calls(e, "confirmFastSettlement") {
					t.Errorf("%s: a goroutine started for a confirmation runs it before its stack is grown",
						fset.Position(st.Pos()))
				}
				break
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.GoStmt:
				if lit, ok := n.Call.Fun.(*ast.FuncLit); ok {
					check(lit)
				}
			case *ast.CallExpr:
				if sel, ok := n.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "startGoRoutine" && len(n.Args) == 1 {
					if lit, ok := n.Args[0].(*ast.FuncLit); ok {
						check(lit)
					}
				}
			}
			return true
		})
	}
	if started == 0 {
		t.Fatal("no goroutine is started for a confirmation: this test reads nothing")
	}
}
