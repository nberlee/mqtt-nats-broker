//go:build mqtt_fulltests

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
	"fmt"
	"runtime"
	"strings"
)

// testSaveOnAnotherGoroutine creates or restores clientID's session on asm and saves its record
// on another goroutine, as a background writer would, returning the save's outcome. A test
// whose save hook must observe only the operation it drives uses it to show that a save by
// someone else is not taken for that operation's.
func testSaveOnAnotherGoroutine(asm *mqttAccountSessionManager, clientID string, opts *Options) error {
	other, _, err := asm.createOrRestoreSession(clientID, opts)
	if err != nil {
		return fmt.Errorf("createOrRestoreSession: %w", err)
	}
	saved := make(chan error)
	go func() {
		tok := other.beginRecordTx()
		err := other.save(tok)
		if terr := other.endRecordTx(tok); terr != nil && err == nil {
			err = fmt.Errorf("endRecordTx: %w", terr)
		}
		saved <- err
	}()
	return <-saved
}

// testCalledFrom reports whether the caller runs inside a call of the function or method
// named fn (its bare name, "recoverDrainPubRels"). A hook observing one PHASE of an operation
// uses it where another phase of the same operation reads the same subject on the same
// goroutine, so that neither the goroutine nor the subject can tell them apart.
func testCalledFrom(fn string) bool {
	var pcs [128]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, "."+fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

// testDiscardOnAnotherGoroutine creates or restores clientID's session on asm and discards
// it on another goroutine, as an expiry worker would, returning the discard's outcome. It
// passes through every clear() window a discard of the operation under test passes through.
func testDiscardOnAnotherGoroutine(asm *mqttAccountSessionManager, clientID string, opts *Options) error {
	other, _, err := asm.createOrRestoreSession(clientID, opts)
	if err != nil {
		return fmt.Errorf("createOrRestoreSession: %w", err)
	}
	discarded := make(chan error)
	go func() { discarded <- other.clear(true) }()
	return <-discarded
}
