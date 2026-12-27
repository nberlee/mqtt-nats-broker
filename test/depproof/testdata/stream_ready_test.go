package server

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// depproofWaitStreamReady returns once the server nc is connected to routes every subject of
// the stream just created. A create response travels on the system account's route and the
// stream's interest on another, so the response can arrive first, and a request sent at once
// is answered "no responders": the setup of an upstream test then fails before the test
// has published anything.
//
// The probe names a wrong expected stream. The stream leader refuses that before it stores,
// proposes, deduplicates or skips a sequence, so no message, count or batch state changes.
// Only "no responders" is waited out; any other answer is a failure of the setup.
func depproofWaitStreamReady(t testing.TB, nc *nats.Conn, cfg *StreamConfig) {
	t.Helper()
	if cfg.Mirror != nil {
		return
	}
	want := NewJSStreamNotMatchError()
	deadline := time.Now().Add(3 * time.Second)
	for _, subject := range cfg.Subjects {
		tokens := strings.Split(subject, ".")
		for i, token := range tokens {
			if token == "*" || token == ">" {
				tokens[i] = "_depproof"
			}
		}
		for {
			m := nats.NewMsg(strings.Join(tokens, "."))
			m.Header.Set(JSExpectedStream, cfg.Name+"-depproof-wrong")
			rmsg, err := nc.RequestMsg(m, min(time.Second, max(time.Until(deadline), time.Millisecond)))
			if errors.Is(err, nats.ErrNoResponders) && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if err != nil {
				t.Fatalf("DEPPROOF-SETUP: stream %q is not reachable on %q: %v", cfg.Name, m.Subject, err)
			}
			var ack JSPubAckResponse
			if err := json.Unmarshal(rmsg.Data, &ack); err != nil {
				t.Fatalf("DEPPROOF-SETUP: stream %q answered %q: %v", cfg.Name, rmsg.Data, err)
			}
			if ack.PubAck == nil || ack.Stream != cfg.Name || ack.Error == nil ||
				ack.Error.Code != want.Code || ack.Error.ErrCode != want.ErrCode {
				t.Fatalf("DEPPROOF-SETUP: stream %q did not refuse the probe: %q", cfg.Name, rmsg.Data)
			}
			break
		}
	}
}
