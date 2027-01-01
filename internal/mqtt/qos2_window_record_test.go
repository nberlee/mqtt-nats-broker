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
	"errors"
	"strings"
	"testing"
)

func qos2WindowTestEntries() []mqttQoS2WindowEntry {
	return []mqttQoS2WindowEntry{
		{S: mqttQoS2WinReleased, P: 7, N: mqttNewInflightNonce(), U: "dur", Q: 3, D: 3, O: 1},
		{S: mqttQoS2WinPublish, P: 2, N: mqttNewInflightNonce(), U: "dur", Q: 5, D: 6},
		{S: mqttQoS2WinGivenUp, P: 8, N: mqttNewInflightNonce(), U: "dur", Q: 4, D: 4},
		{S: mqttQoS2WinEnded, P: 9, N: mqttNewInflightNonce(), U: "other", Q: 5, D: 1},
	}
}

func TestQoS2WindowRoundTripsInIdentifierOrder(t *testing.T) {
	w := mqttNewQoS2Window("ten")
	w.E, w.L = qos2WindowTestEntries(), 65535
	b, err := mqttEncodeQoS2Window(w)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mqttDecodeQoS2Window(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.L != w.L || len(got.E) != 4 || got.E[0] != w.E[1] || got.E[1] != w.E[0] || got.E[2] != w.E[2] || got.E[3] != w.E[3] {
		t.Fatalf("decoded %+v from %+v", got, w)
	}
}

func TestQoS2WindowRefusesAShapeThisFormatNeverWrites(t *testing.T) {
	for name, edit := range map[string]func(w *mqttQoS2Window){
		"no tenure":                func(w *mqttQoS2Window) { w.T = "" },
		"closed with entries":      func(w *mqttQoS2Window) { w.C = true },
		"identifier twice":         func(w *mqttQoS2Window) { w.E[1].P = w.E[0].P },
		"identifier zero":          func(w *mqttQoS2Window) { w.E[0].P = 0 },
		"source twice":             func(w *mqttQoS2Window) { w.E[1].Q = w.E[0].Q },
		"no source":                func(w *mqttQoS2Window) { w.E[1].U = "" },
		"no delivery sequence":     func(w *mqttQoS2Window) { w.E[1].D = 0 },
		"released without order":   func(w *mqttQoS2Window) { w.E[0].O = 0 },
		"publish with order":       func(w *mqttQoS2Window) { w.E[1].O = 4 },
		"given up with order":      func(w *mqttQoS2Window) { w.E[2].O = 4 },
		"ended with order":         func(w *mqttQoS2Window) { w.E[3].O = 4 },
		"two releases, one order":  func(w *mqttQoS2Window) { w.E[1].S, w.E[1].O = mqttQoS2WinReleased, w.E[0].O },
		"unknown phase":            func(w *mqttQoS2Window) { w.E[1].S = "q" },
		"nonce of the wrong shape": func(w *mqttQoS2Window) { w.E[1].N = "short" },
	} {
		w := mqttNewQoS2Window("ten")
		w.E = qos2WindowTestEntries()
		edit(w)
		if _, err := mqttEncodeQoS2Window(w); !errors.Is(err, errMQTTQoS2WindowMalformed) {
			t.Errorf("%s: encoded, err=%v", name, err)
		}
	}
	w := mqttNewQoS2Window("ten")
	w.E = qos2WindowTestEntries()
	b, err := mqttEncodeQoS2Window(w)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for name, body := range map[string]string{
		"no last identifier": strings.Replace(s, `"l":0,`, ``, 1),
		"unknown member":     strings.Replace(s, `{"v":1`, `{"z":1,"v":1`, 1),
		"trailing data":      s + `]`,
		"whitespace":         strings.Replace(s, `{"v":1`, `{ "v":1`, 1),
		"another version":    strings.Replace(s, `{"v":1`, `{"v":2`, 1),
		"null entries":       `{"v":1,"t":"ten","c":false,"l":0,"e":null}`,
		"repeated member":    strings.Replace(s, `"t":"ten"`, `"t":"ten","t":"ten"`, 1),
		"truncated":          s[:len(s)-4],
		"nothing":            ``,
		"larger than fits":   `{"v":1,"t":"` + strings.Repeat("t", mqttQoS2WindowMaxBytes) + `","c":false,"l":0,"e":[]}`,
	} {
		if _, err := mqttDecodeQoS2Window([]byte(body)); !errors.Is(err, errMQTTQoS2WindowMalformed) {
			t.Errorf("%s: decoded, err=%v", name, err)
		}
	}
}

func TestQoS2WindowEntryNeverExceedsItsReservation(t *testing.T) {
	dur := strings.Repeat("d", 40)
	w := mqttNewQoS2Window("ten")
	w.L = 65535
	max := ^uint64(0)
	w.E = []mqttQoS2WindowEntry{
		{S: mqttQoS2WinReleased, P: 65535, N: mqttNewInflightNonce(), U: dur, Q: max, D: max, O: max},
		{S: mqttQoS2WinReleased, P: 65534, N: mqttNewInflightNonce(), U: dur, Q: max - 1, D: max, O: max - 1},
	}
	b, err := mqttEncodeQoS2Window(w)
	if err != nil {
		t.Fatal(err)
	}
	// One separator between two entries, so the reservation is one byte above the exact worst case.
	if want := mqttQoS2WindowFrameBytes(3) + 2*mqttQoS2WindowEntryWorstCase(len(dur)) - 1; len(b) != want {
		t.Fatalf("two entries of the worst case take %d bytes, reserved %d", len(b), want)
	}
}
