package mqtt

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// TestSubscribeAdmissionAgreesWithNATS: admitsDelivery judges each service-owned delivery,
// its DENY side by nats-server's delivery rule and its ALLOW side as the subject inside some
// allow entry. Where no queue-scoped allow entry is involved, that is NATS's own verdict for
// a SUB of exactly that subject in that queue, so each case is asked of a real server, under
// a user holding exactly that case's permissions, and of admitsDelivery over the same
// entries: allow and deny entries with wildcards, queue-scoped denies, a queue pattern as the
// pinned server reads it; an entry token that only begins with "*" is literal.
func TestSubscribeAdmissionAgreesWithNATS(t *testing.T) {
	type perms struct{ allow, deny []string }
	users := map[string]perms{
		"pattern":    {allow: []string{"foo.>", "_INBOX.>"}},
		"onetoken":   {allow: []string{"foo.*", "_INBOX.>"}},
		"literal":    {allow: []string{"foo.bar", "_INBOX.>"}},
		"denyone":    {deny: []string{"foo.secret"}},
		"queuedeny":  {allow: []string{">"}, deny: []string{"foo.> grp"}},
		"starprefix": {allow: []string{"foo.*abc", "_INBOX.>"}},
		"queuelit":   {allow: []string{">"}, deny: []string{"foo.> *archive"}},
		"queuemixd":  {allow: []string{">"}, deny: []string{"foo.> *archive.*"}},
		"twolevels":  {allow: []string{"foo", "foo.*", "_INBOX.>"}},
	}
	cases := []struct {
		user, subject, queue string
		want                 bool
	}{
		{"pattern", "foo.bar", "", true},
		{"pattern", "bar.x", "", false},
		{"pattern", "foo", "", false},
		{"onetoken", "foo.bar", "", true},
		{"onetoken", "foo.bar.baz", "", false},
		{"literal", "foo.bar", "", true},
		{"denyone", "foo.secret", "", false},
		{"denyone", "foo.public", "", true},
		{"queuedeny", "foo.x", "", true},
		{"queuedeny", "foo.x", "grp", false},
		{"queuedeny", "foo.x", "other", true},
		{"starprefix", "foo.xyz", "", false},
		{"starprefix", "foo.*abc", "", true},
		{"queuelit", "foo.x", "zarchive", true},
		{"queuelit", "foo.x", "*archive", false},
		// "*archive.*" holds a whole "*" token, so it is a pattern; its "*archive" token is
		// literal at the pin (nats-server v2.15.3 and later), so only that literal matches.
		{"queuemixd", "foo.x", "zarchive.q", true},
		{"queuemixd", "foo.x", "other.q", true},
		{"queuemixd", "foo.x", "*archive.q", false},
		{"twolevels", "foo", "", true},
		{"twolevels", "foo.a.b", "", false},
	}

	conf := "port: -1\nhost: \"127.0.0.1\"\nauthorization { users: [\n"
	for name, p := range users {
		conf += fmt.Sprintf("  { user: %s, password: pw, permissions: { subscribe: { allow: %s, deny: %s } } }\n",
			name, natsConfList(p.allow), natsConfList(p.deny))
	}
	conf += "] }\n"
	srv, _ := identityNATS(t, conf)

	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s/%s/%s", tc.user, tc.subject, tc.queue), func(t *testing.T) {
			p := users[tc.user]
			snap, err := mqttCompilePermissions(&server.SubjectPermission{Allow: p.allow, Deny: p.deny}, true)
			if err != nil {
				t.Fatal(err)
			}
			if got := snap.admitsDelivery(tc.subject, tc.queue); got != tc.want {
				t.Errorf("admitsDelivery = %v, want %v", got, tc.want)
			}
			nc := identityConn(t, srv, tc.user, "pw")
			before := nc.LastError()
			if tc.queue != "" {
				_, err = nc.QueueSubscribe(tc.subject, tc.queue, func(*nats.Msg) {})
			} else {
				_, err = nc.Subscribe(tc.subject, func(*nats.Msg) {})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := nc.FlushTimeout(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			after := nc.LastError()
			natsAdmits := !(after != before && errors.Is(after, nats.ErrPermissionViolation))
			if natsAdmits != tc.want {
				t.Errorf("NATS admits = %v (LastError %v), want %v", natsAdmits, after, tc.want)
			}
		})
	}
}

func natsConfList(entries []string) string {
	if len(entries) == 0 {
		return "[]"
	}
	out := "["
	for i, e := range entries {
		if i > 0 {
			out += ", "
		}
		out += fmt.Sprintf("%q", e)
	}
	return out + "]"
}

// TestPublishPermissionAgreesWithNATS: the publication gate decides with allows, and must
// read an entry as NATS does: a token that only begins with "*" is literal, not a wildcard.
func TestPublishPermissionAgreesWithNATS(t *testing.T) {
	conf := "port: -1\nhost: \"127.0.0.1\"\nauthorization { users: [\n" +
		`  { user: pub, password: pw, permissions: { publish: { allow: ["foo.*abc", "foo.ok"] }, subscribe: { allow: ["_INBOX.>"] } } }` +
		"\n] }\n"
	srv, _ := identityNATS(t, conf)
	snap, err := mqttCompilePermissions(&server.SubjectPermission{Allow: []string{"foo.*abc", "foo.ok"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		subject string
		want    bool
	}{{"foo.xyz", false}, {"foo.qabc", false}, {"foo.ok", true}} {
		t.Run(tc.subject, func(t *testing.T) {
			if got := snap.allows(tc.subject); got != tc.want {
				t.Errorf("allows = %v, want %v", got, tc.want)
			}
			nc := identityConn(t, srv, "pub", "pw")
			before := nc.LastError()
			if err := nc.Publish(tc.subject, []byte("x")); err != nil {
				t.Fatal(err)
			}
			if err := nc.FlushTimeout(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			after := nc.LastError()
			if natsAdmits := !(after != before && errors.Is(after, nats.ErrPermissionViolation)); natsAdmits != tc.want {
				t.Errorf("NATS admits = %v (LastError %v), want %v", natsAdmits, after, tc.want)
			}
		})
	}
}
