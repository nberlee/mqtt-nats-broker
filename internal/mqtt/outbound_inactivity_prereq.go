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
	"fmt"
	"time"
)

// The inactivity prerequisite for issue #107 source consumers (cutover, consult 4, §5.1).
//
// issue #107's invariant is that a source ($MQTT_msgs) consumer a live
// obligation depends on is deleted by NOBODY — JetStream's autonomous inactivity timer
// included. Deleting such a consumer drops its interest-retained records, and those records ARE
// the obligation's completion evidence; a timer that reaps it is the original issue #107 defect
// reached without any broker acting.
//
// The pinned server SUBSTITUTES a stream-level ConsumerLimits.InactiveThreshold for a consumer
// that requests zero, so "the consumer asked for no threshold" does NOT establish that it has
// none: the EFFECTIVE threshold is the consumer's own where it set one, and the stream's limit
// where it did not. Safe therefore means BOTH are zero.
//
// This is the same disqualification drainingVerdictOf already applies to drains — but the
// response differs, and the difference is the point. drainingVerdictOf FALLS BACK to an immediate
// teardown when a limit is present; issue #107 has NO fallback. A source dependency that
// cannot establish preservation is REFUSED. "Cannot verify" is treated as unsafe on the same
// ground drainingVerdictOf treats it so: an unread limit is not a proven-absent one, and admitting
// a dependency against an unknown limit would rest preservation on an absence.
//
// The decision is a PURE core (mqttEffectiveInactivitySafe), so the rule is tested without an
// embedded JetStream; the reads around it are the lookup drainingVerdictOf already models.

// mqttInactivityUnsafe explains why preservation of a depended-on consumer cannot be
// established, so the issue #107 admission path may name the reason it refuses.
type mqttInactivityUnsafe struct{ Why string }

func (u mqttInactivityUnsafe) Error() string { return u.Why }

// mqttEffectiveInactivitySafe is the pure rule: preservation is established only when the stream
// limit is verified present-and-zero AND the consumer requests no threshold of its own.
//
//   - streamVerified is false when the stream's limit could not be read; unsafe, because an
//     unread limit is not a proven-absent one.
//   - streamLimit is the stream's ConsumerLimits.InactiveThreshold; a nonzero one is substituted
//     for a zero-requesting consumer, so it is disqualifying.
//   - consumerReq is the consumer's own requested InactiveThreshold; a nonzero one is reapable
//     whatever the stream says.
func mqttEffectiveInactivitySafe(streamLimit, consumerReq time.Duration, streamVerified bool) error {
	if !streamVerified {
		return mqttInactivityUnsafe{Why: "the stream's consumer inactivity limit could not be verified; " +
			"an unread limit is not a proven-absent one, so a depended-on consumer's survival is not established"}
	}
	if consumerReq != 0 {
		return mqttInactivityUnsafe{Why: fmt.Sprintf("the consumer requests an inactivity threshold of %s, "+
			"so it is autonomously reapable and may not carry an issue #107 dependency", consumerReq)}
	}
	if streamLimit != 0 {
		return mqttInactivityUnsafe{Why: fmt.Sprintf("the stream imposes a consumer inactivity limit of %s, "+
			"which the server substitutes for a consumer that requests none, so a depended-on consumer could be "+
			"autonomously reaped with its completion evidence", streamLimit)}
	}
	return nil
}

// mqttJudgeConsumerInactivity is the judgment over one stream read, however it was issued.
func mqttJudgeConsumerInactivity(streamName string, si *StreamInfo, err error, cfg *ConsumerConfig) error {
	if err != nil || si == nil {
		// Mirror drainingVerdictOf's unverifiable case, but refuse rather than fall back.
		if uerr := mqttEffectiveInactivitySafe(0, 0, false); uerr != nil {
			return mqttInactivityUnsafe{Why: fmt.Sprintf("stream %q: %v (%v)", streamName, uerr, err)}
		}
	}
	var consumerReq time.Duration
	if cfg != nil {
		consumerReq = cfg.InactiveThreshold
	}
	if serr := mqttEffectiveInactivitySafe(si.Config.ConsumerLimits.InactiveThreshold, consumerReq, true); serr != nil {
		return mqttInactivityUnsafe{Why: fmt.Sprintf("stream %q: %v", streamName, serr)}
	}
	return nil
}

// mqttClearConsumerInactivity zeroes a source consumer config's requested inactivity
// threshold, so the consumer opts out of any per-consumer timer. It is the safe-config half of
// the prerequisite; the stream half (no ConsumerLimits.InactiveThreshold) is a stream
// prerequisite, checked before a delivery depends on the consumer.
//
// Every source create (processJSConsumer, the resume repair) calls it: an enrolled consumer's
// lifetime is its resource's, not a timer's, so the broker requests an inactivity threshold for
// none of them. The source verdict verifies the stream limit and the consumer's effective
// threshold (fastSourceVerdictLocked, mqttSharedReadinessReads); the supported-configuration
// boundary (docs/CONFORMANCE.md) states an administrator must not impose one on a depended-on
// consumer throughout its lifetime.
func mqttClearConsumerInactivity(cfg *ConsumerConfig) {
	if cfg != nil {
		cfg.InactiveThreshold = 0
	}
}
