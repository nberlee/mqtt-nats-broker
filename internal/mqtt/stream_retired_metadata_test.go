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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// TestMQTTStartupRefusesTheRetiredMetadataStreams covers the preflight's outcome matrix
// for $MQTT_inflight and $MQTT_shared, whose subject spaces now live on $MQTT_sess.
//
// The layout that still carries either is an unsupported persisted shape: refused, never
// read or migrated. Each name is decided on the same (info, error) pair matrix as the
// retired origin register, and the check creates nothing on any arm.
func TestMQTTStartupRefusesTheRetiredMetadataStreams(t *testing.T) {
	t.Parallel()

	notFound := ApiErrors[JSStreamNotFoundErr]
	other := errors.New("no responders")
	present := func(name string) func() (*StreamInfo, error) {
		return func() (*StreamInfo, error) { return &StreamInfo{Config: StreamConfig{Name: name}}, nil }
	}
	absent := func() (*StreamInfo, error) { return nil, notFound }

	for _, tc := range []struct {
		name    string
		replies []func() (*StreamInfo, error)
		refuse  bool
		mention []string
		lookups int
	}{
		{"all absent", []func() (*StreamInfo, error){absent, absent, absent}, false, nil, 3},
		{"in-flight present", []func() (*StreamInfo, error){present(mqttRetiredInflightStreamName), absent, absent},
			true, []string{mqttRetiredInflightStreamName}, 3},
		{"shared present", []func() (*StreamInfo, error){absent, present(mqttRetiredSharedStreamName), absent},
			true, []string{mqttRetiredSharedStreamName}, 3},
		{"teardown present", []func() (*StreamInfo, error){absent, absent, present(mqttRetiredTeardownStreamName)},
			true, []string{mqttRetiredTeardownStreamName}, 3},
		{"both present", []func() (*StreamInfo, error){present(mqttRetiredInflightStreamName), present(mqttRetiredSharedStreamName), absent},
			true, []string{mqttRetiredInflightStreamName, mqttRetiredSharedStreamName}, 3},
		// Info alongside a not-found error is decided by the half that says it EXISTS.
		{"in-flight present with a not-found error", []func() (*StreamInfo, error){
			func() (*StreamInfo, error) {
				return &StreamInfo{Config: StreamConfig{Name: mqttRetiredInflightStreamName}}, notFound
			}, absent, absent,
		}, true, []string{mqttRetiredInflightStreamName}, 3},
		// An undecided lookup fails startup at once: absence is not the default.
		{"in-flight undecided: no info, no error", []func() (*StreamInfo, error){
			func() (*StreamInfo, error) { return nil, nil },
		}, true, []string{mqttRetiredInflightStreamName}, 1},
		{"shared undecided: some other error", []func() (*StreamInfo, error){
			absent, func() (*StreamInfo, error) { return nil, other },
		}, true, []string{mqttRetiredSharedStreamName}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stub := &stubStreamAPI{lookupResults: tc.replies}
			err := mqttRefuseRetiredMetadataStreams(stub)
			if tc.refuse != (err != nil) {
				t.Fatalf("refuse=%v, got %v", tc.refuse, err)
			}
			for _, name := range tc.mention {
				if !strings.Contains(err.Error(), name) {
					t.Fatalf("the refusal must name %s, got %v", name, err)
				}
			}
			if stub.creates != 0 {
				t.Fatalf("the preflight must create nothing, got %d create(s)", stub.creates)
			}
			if stub.lookups != tc.lookups {
				t.Fatalf("the preflight looked up %d time(s), want %d", stub.lookups, tc.lookups)
			}
		})
	}
}

// TestMQTTStartupRefusesALayoutHoldingARetiredMetadataStream is the preflight's
// integration half: a live JetStream holding the retired streams, and the assertion that
// account-manager initialization fails with the retired-name diagnostic before anything is
// created.
//
// The diagnostic is what discriminates. Without the preflight an old layout still fails to
// initialize, but for another reason: the session-stream create is rejected by the
// server's subject-overlap check against a leftover, or an old session stream fails its
// subject-set validator. Neither names the stream to delete, so asserting failure alone
// would pass against a broker that never calls the preflight.
func TestMQTTStartupRefusesALayoutHoldingARetiredMetadataStream(t *testing.T) {
	t.Parallel()

	inflight := jetstream.StreamConfig{
		Name:     mqttRetiredInflightStreamName,
		Subjects: []string{mqttInflightStreamSubjectPrefix + ">"},
		Storage:  jetstream.FileStorage,
	}
	shared := jetstream.StreamConfig{
		Name:     mqttRetiredSharedStreamName,
		Subjects: []string{mqttSharedLifecycleStreamSubjectPrefix + ">"},
		Storage:  jetstream.FileStorage,
	}
	// The session stream as it was before the merge: four subject spaces.
	oldSess := jetstream.StreamConfig{
		Name: mqttSessStreamName,
		Subjects: []string{
			mqttSessStreamSubjectPrefix + ">",
			"$MQTT.accept.>", // the retired acceptance-fact space
			"$MQTT.trcpt.>",  // the retired teardown-receipt space
		},
		Storage: jetstream.FileStorage,
	}

	for _, tc := range []struct {
		name    string
		plant   []jetstream.StreamConfig
		retired []string
	}{
		{"a fresh account with a leftover in-flight stream", []jetstream.StreamConfig{inflight},
			[]string{mqttRetiredInflightStreamName}},
		{"a fresh account with a leftover shared stream", []jetstream.StreamConfig{shared},
			[]string{mqttRetiredSharedStreamName}},
		{"the layout before the merge", []jetstream.StreamConfig{oldSess, inflight, shared},
			[]string{mqttRetiredInflightStreamName, mqttRetiredSharedStreamName}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, c, nc := newBringUpServer(t)
			js, ctx := newJS(t, nc)
			for _, cfg := range tc.plant {
				if _, err := js.CreateStream(ctx, cfg); err != nil {
					t.Fatalf("planting %s: %v", cfg.Name, err)
				}
			}
			_, err := s.getOrCreateMQTTAccountSessionManager(c)
			if err == nil {
				t.Fatal("an account holding a retired metadata stream must not initialize")
			}
			for _, name := range tc.retired {
				if !strings.Contains(err.Error(), "still holds") || !strings.Contains(err.Error(), name) {
					t.Fatalf("the failure must be the retired-stream diagnostic naming %s, got %v", name, err)
				}
			}
			// Refused BEFORE provisioning: the first stream the loop would create, and
			// one later in the table, must not exist unless planted.
			planted := map[string]bool{}
			for _, cfg := range tc.plant {
				planted[cfg.Name] = true
			}
			for _, name := range []string{mqttSessStreamName, mqttWillQStreamName, mqttRetainedMsgsStreamName} {
				if planted[name] {
					continue
				}
				if _, serr := js.Stream(ctx, name); serr == nil {
					t.Fatalf("the refusal must precede the provisioning loop, but %s was created", name)
				}
			}
		})
	}
}

// Each leftover stream of an earlier format is decided on the same (info, error) matrix as every
// retired stream, and its guidance deletes the leftovers present and no other stream: nothing in a
// bundle of this format refers to one, so telling an operator to delete the bundle would destroy
// state for nothing.
func TestMQTTStartupRefusesALeftoverStream(t *testing.T) {
	t.Parallel()
	notFound := ApiErrors[JSStreamNotFoundErr]
	leftovers := mqttLeftoverStreamNames()
	if want := []string{mqttRetiredQoS2AssignStreamName, mqttRetiredOutStreamName}; !slices.Equal(leftovers, want) {
		t.Fatalf("the start checks %v for leftovers, want %v", leftovers, want)
	}
	info := func(name string) *StreamInfo { return &StreamInfo{Config: StreamConfig{Name: name}} }
	// check runs the refusal against an account answering lookup for each leftover in turn.
	check := func(t *testing.T, lookup func(name string) (*StreamInfo, error)) error {
		t.Helper()
		stub := &stubStreamAPI{}
		for _, name := range leftovers {
			stub.lookupResults = append(stub.lookupResults, func() (*StreamInfo, error) { return lookup(name) })
		}
		err := mqttRefuseLeftoverStreams(stub)
		if stub.creates != 0 {
			t.Fatalf("the check must create nothing, got %d create(s)", stub.creates)
		}
		return err
	}
	// deletes requires the guidance to delete exactly held.
	deletes := func(t *testing.T, err error, held ...string) {
		t.Helper()
		if !strings.Contains(err.Error(), "delete "+strings.Join(held, " and ")+" and no other stream") {
			t.Fatalf("the refusal must delete %v alone, got %v", held, err)
		}
		for _, name := range append(slices.Clone(mqttTestBrokerStreamNames), leftovers...) {
			if !slices.Contains(held, name) && strings.Contains(err.Error(), name) {
				t.Fatalf("the refusal names %s, which is not a stream to delete: %v", name, err)
			}
		}
	}
	for _, leftover := range leftovers {
		for _, tc := range []struct {
			name          string
			si            *StreamInfo
			err           error
			refuse, holds bool
		}{
			{"absent", nil, notFound, false, false},
			{"present", info(leftover), nil, true, true},
			{"present with a not-found error", info(leftover), notFound, true, true},
			{"undecided: no info, no error", nil, nil, true, false},
			{"undecided: some other error", nil, errors.New("no responders"), true, false},
		} {
			t.Run(leftover+" "+tc.name, func(t *testing.T) {
				t.Parallel()
				err := check(t, func(name string) (*StreamInfo, error) {
					if name != leftover {
						return nil, notFound
					}
					return tc.si, tc.err
				})
				if tc.refuse != (err != nil) {
					t.Fatalf("refuse=%v, got %v", tc.refuse, err)
				}
				if err == nil {
					return
				}
				if !strings.Contains(err.Error(), leftover) {
					t.Fatalf("the refusal must name %s, got %v", leftover, err)
				}
				if tc.holds {
					deletes(t, err, leftover)
				}
			})
		}
	}
	t.Run("both present", func(t *testing.T) {
		t.Parallel()
		err := check(t, func(name string) (*StreamInfo, error) { return info(name), nil })
		if err == nil {
			t.Fatal("an account holding both leftovers was not refused")
		}
		deletes(t, err, leftovers...)
	})
}

// Where the leftover is met decides what an operator is told. In a complete store of the format
// that defined it, the format verdict must win: it names the release that still reads the store.
// Alone, or beside a bundle of this format, the leftover is refused by name, nothing is created,
// and deleting that one stream is the whole recovery.
func TestMQTTStartupOrdersTheFormatVerdictBeforeTheLeftoverStream(t *testing.T) {
	t.Parallel()
	assign := jetstream.StreamConfig{
		Name:     mqttRetiredQoS2AssignStreamName,
		Subjects: []string{"$MQTT.qos2.assign.>"},
		Storage:  jetstream.FileStorage,
	}
	out := jetstream.StreamConfig{
		Name:      mqttRetiredOutStreamName,
		Subjects:  []string{"$MQTT.out.>"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.InterestPolicy,
	}
	for _, tc := range []struct {
		name         string
		leftover     jetstream.StreamConfig
		bundleFormat string // empty: no bundle
		formatFirst  bool
	}{
		{"a complete format 4 store", assign, "4", true},
		{"the assignment stream alone", assign, _EMPTY_, false},
		{"the assignment stream beside a bundle of this format", assign, mqttStoreFormat, false},
		{"a complete format 6 store", out, "6", true},
		{"the PUBREL stream alone", out, _EMPTY_, false},
		{"the PUBREL stream beside a bundle of this format", out, mqttStoreFormat, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, c, nc := newBringUpServer(t)
			js, ctx := newJS(t, nc)
			epoch := _EMPTY_
			if tc.bundleFormat != _EMPTY_ {
				restamp := map[string]func(*StreamConfig){}
				for _, name := range mqttTestBrokerStreamNames {
					restamp[name] = func(cfg *StreamConfig) { cfg.Metadata[mqttStoreFormatMetaKey] = tc.bundleFormat }
				}
				epoch = testCreateBundle(t, nc, restamp)
			}
			if _, err := js.CreateStream(ctx, tc.leftover); err != nil {
				t.Fatalf("planting the leftover: %v", err)
			}
			_, err := s.getOrCreateMQTTAccountSessionManager(c)
			if err == nil {
				t.Fatal("an account holding the leftover stream must not initialize")
			}
			if tc.formatFirst {
				if !strings.Contains(err.Error(), fmt.Sprintf("Run a broker release that reads format %q", tc.bundleFormat)) {
					t.Fatalf("a format %s store must be told which release reads it, got %v", tc.bundleFormat, err)
				}
				if !strings.Contains(err.Error(), tc.leftover.Name) {
					t.Fatalf("the reset must also name %s, which that store holds: %v", tc.leftover.Name, err)
				}
				return
			}
			if !strings.Contains(err.Error(), "still holds "+tc.leftover.Name) {
				t.Fatalf("the failure must be the leftover's own diagnostic, got %v", err)
			}
			if tc.bundleFormat == _EMPTY_ {
				for _, name := range mqttTestBrokerStreamNames {
					if _, serr := js.Stream(ctx, name); serr == nil {
						t.Fatalf("the refused start created %s", name)
					}
				}
			}
			if err := js.DeleteStream(ctx, tc.leftover.Name); err != nil {
				t.Fatalf("following the refusal's guidance: %v", err)
			}
			asm, err := s.getOrCreateMQTTAccountSessionManager(c)
			if err != nil {
				t.Fatalf("the broker must start once the leftover is deleted: %v", err)
			}
			if epoch != _EMPTY_ && asm.sessStreamEpoch != epoch {
				t.Fatalf("the broker serves recovery epoch %q, not the kept bundle's %q", asm.sessStreamEpoch, epoch)
			}
		})
	}
}
