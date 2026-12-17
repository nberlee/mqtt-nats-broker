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
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
)

// TestRetainedReplayVerdict (T24, acl-deny): the carrying connection's judgement of a retained
// PUBLISH before its output is acquired. A subscribe deny over the copy's topic refuses it as
// acl-deny, AHEAD of the size check; a frame over the Maximum Packet Size refuses it as
// packet-too-large; an unusable snapshot decides nothing. What follows a refusal is the shared
// disposition (withdraw or abandon), exercised end to end by the packet-too-large tests.
func TestRetainedReplayVerdict(t *testing.T) {
	e := testNewInflightEnv(t, "ret-verdict")
	e.s.dialClient = func(string, string, string) (*nats.Conn, error) { return nil, nil }
	setServiceAccount(e.s, "RV", true)
	allow := []string{">"}
	setPerms := func(valid bool, deny ...string) {
		perms, err := mqttCompilePermissions(&SubjectPermission{Allow: allow, Deny: deny}, true)
		if err != nil {
			t.Fatal(err)
		}
		e.c.mu.Lock()
		e.c.origin, e.c.nrc = mqttOriginClient, e.s.nrc
		e.c.authzValid, e.c.authzSvcAccount, e.c.mperms = valid, "RV", perms
		e.c.mu.Unlock()
	}
	e.c.mqtt.proto = mqttProtoLevel5
	m := &mqttRetainedManifest{Topic: "rv/t"}
	f := mqttRetainedFrame{pi: 1, qos: 1, mat: &mqttRetainedMaterial{Topic: "rv/t", QoS: 1, Data: []byte(strings.Repeat("x", 100))}}
	for _, tc := range []struct {
		name    string
		valid   bool
		deny    []string
		mps     uint32
		verdict mqttRetainedReplayVerdict
		reason  string
	}{
		{name: "allowed and fits", valid: true, verdict: mqttRetainedReplayServable},
		{name: "denied", valid: true, deny: []string{"rv.t"}, verdict: mqttRetainedReplayRefused, reason: mqttAbandonReasonACLDeny},
		{name: "too large", valid: true, mps: 64, verdict: mqttRetainedReplayRefused, reason: mqttAbandonReasonPacketTooLarge},
		{name: "denied and too large: the deny decides", valid: true, deny: []string{"rv.>"}, mps: 64,
			verdict: mqttRetainedReplayRefused, reason: mqttAbandonReasonACLDeny},
		{name: "unusable snapshot", valid: false, deny: []string{"rv.t"}, verdict: mqttRetainedReplayIndeterminate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setPerms(tc.valid, tc.deny...)
			e.c.mqtt.maxPacketSize = tc.mps
			v, reason := e.c.retainedReplayVerdict(f, m)
			if v != tc.verdict || reason != tc.reason {
				t.Fatalf("verdict %v reason %q, want %v %q", v, reason, tc.verdict, tc.reason)
			}
		})
	}

	// A topic does not keep a subject token's "/", so the subject the replay judges is rebuilt
	// and may not be the one the copy was admitted under. The replay keeps the retained route's
	// rule for it (subject-only DENY entries under SubjectMatchesFilter), never the ALLOW side.
	// At the pin (nats-server v2.15.3 and later) SubjectMatchesFilter reads a token that only
	// begins with "*" literally, so a deny naming the admitted subject reaches the rebuilt one
	// only where the rebuild kept it.
	for _, tc := range []struct {
		name, subject string
		allow, deny   []string
		verdict       mqttRetainedReplayVerdict
	}{
		{name: "allowed only on the admitted subject: kept", subject: "rv.a/b", allow: []string{"rv.a/b"},
			verdict: mqttRetainedReplayServable},
		{name: "a deny naming only the admitted subject, which the rebuild lost: kept", subject: "rv.*a/b",
			allow: []string{">"}, deny: []string{"rv.*a/b"}, verdict: mqttRetainedReplayServable},
		{name: "a deny with a leading * naming the rebuilt subject: refused", subject: "rv.*a/b",
			allow: []string{">"}, deny: []string{"rv.*ab"}, verdict: mqttRetainedReplayRefused},
		{name: "a deny the rebuilt final > would match only token by token: kept", subject: "rv.a/b./>",
			allow: []string{"rv.>"}, deny: []string{"rv.ab.*"}, verdict: mqttRetainedReplayServable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allow = tc.allow
			defer func() { allow = []string{">"} }()
			setPerms(true, tc.deny...)
			e.c.mqtt.maxPacketSize = 0
			m := &mqttRetainedManifest{Topic: string(natsSubjectToMQTTTopic([]byte(tc.subject)))}
			if subj, err := mqttTopicToNATSPubSubject([]byte(m.Topic)); err != nil || string(subj) == tc.subject {
				t.Fatalf("topic %q rebuilds %q (%v): the fixture no longer models a lost subject", m.Topic, subj, err)
			}
			f := mqttRetainedFrame{pi: 1, qos: 1, mat: &mqttRetainedMaterial{Topic: m.Topic, QoS: 1, Data: []byte("x")}}
			if v, reason := e.c.retainedReplayVerdict(f, m); v != tc.verdict {
				t.Fatalf("verdict %v reason %q, want %v", v, reason, tc.verdict)
			}
		})
	}
}

// TestRetainedServeKeepsTheRetainedDenyRule: the retained serve judges a copy's real subject
// with the retained route's DENY rule, the one its transmission applies too, so which copies
// a serve admits, and which take an in-flight slot, is what it was before the ALLOW side
// existed; the ALLOW side only skips a copy outside every allow entry.
func TestRetainedServeKeepsTheRetainedDenyRule(t *testing.T) {
	e := testNewInflightEnv(t, "ret-serve")
	e.s.dialClient = func(string, string, string) (*nats.Conn, error) { return nil, nil }
	setServiceAccount(e.s, "RS", true)
	set := func(allow, deny []string) {
		perms, err := mqttCompilePermissions(&SubjectPermission{Allow: allow, Deny: deny}, true)
		if err != nil {
			t.Fatal(err)
		}
		e.c.mu.Lock()
		e.c.origin, e.c.nrc = mqttOriginClient, e.s.nrc
		e.c.authzValid, e.c.authzSvcAccount, e.c.mperms = true, "RS", perms
		e.c.mu.Unlock()
	}
	for _, tc := range []struct {
		name        string
		allow, deny []string
		subject     string
		want        mqttSubDeliveryVerdict
	}{
		// A deny token that only begins with "*" is literal for the retained rule, as for
		// admitsDelivery and nats-server itself (v2.15.3 and later): it denies only itself.
		{"a leading-* deny token does not reach another token", []string{">"}, []string{"foo.*suffix"}, "foo.xsuffix", mqttSubDeliverAllow},
		{"a leading-* deny token denies itself", []string{">"}, []string{"foo.*suffix"}, "foo.*suffix", mqttSubDeliverDenied},
		{"a deny with a whole * token", []string{">"}, []string{"rv.*.a/b"}, "rv.x.a/b", mqttSubDeliverDenied},
		{"outside every allow entry", []string{"rv.ok.>"}, nil, "rv.x.y", mqttSubDeliverDenied},
		{"allowed", []string{"rv.>"}, []string{"rv.ab"}, "rv.a/b", mqttSubDeliverAllow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set(tc.allow, tc.deny)
			if v := e.c.checkRetainedServeVerdict(tc.subject, ""); v != tc.want {
				t.Fatalf("serve verdict %v, want %v", v, tc.want)
			}
		})
	}
}
