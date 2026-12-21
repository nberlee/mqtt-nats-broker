package mqtt

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// TestPublishingLimitFromConnection pins how a connection's reported max_payload becomes the
// identity's publishing limit: zero is a limit (nats.go then refuses every non-empty send),
// only NATS's negative "no limit" is unlimited, and a value past int32 is clamped.
func TestPublishingLimitFromConnection(t *testing.T) {
	for _, tc := range []struct {
		reported int64
		want     int32
	}{
		{-1, jwt.NoLimit},
		{0, 0},
		{512, 512},
		{1 << 20, 1 << 20},
		{math.MaxInt32 + 1, math.MaxInt32},
	} {
		if got := mqttPublishingLimit(tc.reported); got != tc.want {
			t.Errorf("mqttPublishingLimit(%d) = %d, want %d", tc.reported, got, tc.want)
		}
	}
}

// TestFanOutFormSizeIsTheSentMessage holds mqttFanOutFormSize to what nats.go measures for the
// message mqttFanOut actually sends, built here exactly as mqttFanOut builds it. The oracle is
// nats.go's own header encoding ("Key: value"), not the broker's framing ("Key:value"), so a
// size that ignored the difference would fail here rather than let a boundary publication
// pass admission and fail its live send.
func TestFanOutFormSizeIsTheSentMessage(t *testing.T) {
	expiry := []byte{mqttPropMessageExpiry, 0, 0, 0x0e, 0x10} // 3600 s
	userProp := []byte{mqttPropUserProperty, 0, 1, 'k', 0, 1, 'v'}
	stamp := strings.Repeat("A", 22) + "," + strings.Repeat("B", 22)
	for _, qos := range []byte{0, 1, 2} {
		for _, retained := range []bool{false, true} {
			for _, props := range [][]byte{nil, userProp, append(append([]byte{}, expiry...), userProp...)} {
				for _, noLocal := range []string{_EMPTY_, stamp} {
					name := fmt.Sprintf("qos%d/retained=%v/props=%d/stamp=%v", qos, retained, len(props), noLocal != _EMPTY_)
					t.Run(name, func(t *testing.T) {
						pp := &mqttPublish{topic: []byte("a/b"), subject: []byte("a.b"), msg: []byte("payload"), sz: 7, props: props, flags: qos << 1}
						if retained {
							pp.flags |= mqttPubFlagRetain
						}
						ttl := mqttMessageExpiryTTL(props)
						msgId := _EMPTY_
						if qos == 2 {
							// The release form, with a generation of the length every release carries.
							msgId = mqttQoS2ReleaseMsgId(nuid.Next())
						}
						framed, hdr := mqttNewDeliverableMessage(pp, false, ttl, noLocal, retained, msgId, _EMPTY_)
						m := nats.NewMsg(string(pp.subject))
						m.Header = parseFramedHeader(framed[:hdr])
						m.Header.Del(ClientInfoHdr)
						m.Data = framed[hdr:]
						want := m.Size() - len(m.Subject) - len(m.Reply)
						if got := mqttFanOutFormSize(pp, ttl, noLocal, retained, qos == 2); got != want {
							t.Fatalf("mqttFanOutFormSize = %d, nats.go measures %d", got, want)
						}
					})
				}
			}
		}
	}
}
