// Copyright 2026 The mqtt-nats-broker Authors
//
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
	"bytes"
	"fmt"
	"runtime"
	"strconv"
)

// testGoroutineID is the calling goroutine's runtime identifier.
//
// The store hooks are process-global, and every account manager has background walkers
// that read and write the same session records a test drives: the startup sweeps, the
// record watch's workers, a peer's expiry reconciliation. A test asserting what ONE
// synchronous pass did counts only what the goroutine running that pass did, and this is
// the identity it compares. It panics rather than return a value no goroutine has, so a
// changed stack header fails the test instead of silently counting nothing.
func testGoroutineID() uint64 {
	var buf [64]byte
	header := buf[:runtime.Stack(buf[:], false)]
	b := bytes.TrimPrefix(header, []byte("goroutine "))
	i := bytes.IndexByte(b, ' ')
	if len(b) == len(header) || i <= 0 {
		panic(fmt.Sprintf("testGoroutineID: unexpected stack header %q", header))
	}
	n, err := strconv.ParseUint(string(b[:i]), 10, 64)
	if err != nil || n == 0 {
		panic(fmt.Sprintf("testGoroutineID: unexpected stack header %q: %v", header, err))
	}
	return n
}

// testRunningOn reports whether the caller is the goroutine owner, the one identity check
// every process-global store hook uses to observe only the operation its test drives. A hook
// that matched on the subject alone would also observe a background walker reading the
// same record, and could count, consume or be released by that reader instead.
func testRunningOn(owner uint64) bool {
	return testGoroutineID() == owner
}
