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
	"os"
	"testing"
)

// TestMain runs the package's tests with background consumer deletes UNPACED (issue #212): the
// production spacing would make every test that retires several consumers wait seconds per delete,
// and a test that expects one sweep to delete several consumers would depend on the clock. Tests of
// the pacing itself enable it and control the slot explicitly (consumer_delete_pace_test.go). The
// process tests in cmd/mqtt-nats-broker run the production default.
func TestMain(m *testing.M) {
	mqttBackgroundDeleteSpacing.Set(0)
	os.Exit(m.Run())
}
