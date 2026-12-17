package mqtt

import "testing"

// In MQTT only '+' and '#' are wildcards, and only as a whole level; a '*' or '>' inside a
// level is an ordinary character ([MQTT-4.7.1]). The conversion passes such a level through
// to a NATS token unchanged, so the broker's matchers, which use the server's own subject
// matching, must read a token that merely contains '*' or '>' literally. nats-server
// v2.15.2 matched a token that begins with '*' ("*temp") as if it were a whole '*'; from
// v2.15.3 it does not, and this pins the pinned server's reading.
func TestALevelContainingAWildcardCharacterMatchesOnlyItself(t *testing.T) {
	natsFilter := func(filter string) string {
		t.Helper()
		s, err := mqttFilterToNATSSubject([]byte(filter))
		if err != nil {
			t.Fatalf("filter %q: %v", filter, err)
		}
		return string(s)
	}
	natsSubject := func(topic string) string {
		t.Helper()
		s, err := mqttTopicToNATSPubSubject([]byte(topic))
		if err != nil {
			t.Fatalf("topic %q: %v", topic, err)
		}
		return string(s)
	}

	cases := []struct {
		filter, topic string
		want          bool
	}{
		{"sensors/temp*", "sensors/temp*", true},
		{"sensors/temp*", "sensors/humidity", false},
		{"sensors/temp*", "sensors/temperature", false},
		{"sensors/*temp", "sensors/xtemp", false},
		{"sensors/a>b", "sensors/axyzb", false},
		{"sensors/a>b", "sensors/a>b", true},
		{"+/temp*", "kitchen/temp*", true},
		{"+/temp*", "kitchen/tempx", false},
		{"sensors/temp*/#", "sensors/temp*/a/b", true},
		{"sensors/temp*/#", "sensors/tempx/a/b", false},
	}
	for _, c := range cases {
		f, s := natsFilter(c.filter), natsSubject(c.topic)
		if got := mqttSubjectMatchesFilter(s, f); got != c.want {
			t.Errorf("mqttSubjectMatchesFilter(%q, %q) = %v, want %v (filter %q, topic %q)", s, f, got, c.want, c.filter, c.topic)
		}
		if got := mqttNoLocalFilterReaches(s, f); got != c.want {
			t.Errorf("mqttNoLocalFilterReaches(%q, %q) = %v, want %v (filter %q, topic %q)", s, f, got, c.want, c.filter, c.topic)
		}
	}
}
