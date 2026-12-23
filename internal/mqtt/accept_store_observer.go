// The accepted-CONNECT store observation seam.
//
// An acceptance commits its session record, its authority and its other members in ONE
// JetStream atomic batch on $MQTT_sess. The suppression evidence for a delayed Will is
// part of that batch: the authority carries the client's Will anchors, and the
// acceptance dates every standing one (will_anchor.go, issue #133).

package mqtt

import "crypto/sha256"

// mqttAcceptStorePhase names the moment at which the accepted-CONNECT store
// observation seam fires.
//
// There are two, and the distinction is not decoration: only the second one has an
// acknowledgement, so only it can name the sequence the session is about to adopt,
// and only the first one precedes the write it describes. A single-moment seam could
// express neither half of "these exact bodies went out, and this exact sequence came
// back naming the record among them".
//
// The type is open on purpose. A test may declare a further phase and fire it from a
// deliberately broken store path, which is how the counterfactual this seam exists to
// exclude — an independently acknowledged write followed by a suppressed record
// write — is reachable at all. Production fires only the two below.
type mqttAcceptStorePhase uint8

const (
	// mqttAcceptStoreIssuing: the batch is composed and nothing has been sent.
	mqttAcceptStoreIssuing mqttAcceptStorePhase = iota
	// mqttAcceptStoreAcked: the commit's acknowledgement has been validated as this
	// batch's, so Seq names the SESSION RECORD.
	mqttAcceptStoreAcked
)

// mqttAcceptStoreObs is what the seam carries. Digests rather than bodies, because
// what an observer has to settle is identity — that the thing on the subject is what
// THIS attempt wrote — and a body would invite comparing something else.
type mqttAcceptStoreObs struct {
	Phase     mqttAcceptStorePhase
	RecSubj   string
	RecDigest [sha256.Size]byte
	// RecptSubj and RecptDigest name the COMMITTED authority, the member before the record:
	// an accepted CONNECT commits its acceptance and its record as ONE atomic batch.
	RecptSubj   string
	RecptDigest [sha256.Size]byte
	BatchID     string
	// Seq is the acknowledged SESSION RECORD sequence, and is zero before the ack.
	Seq uint64
}

// mqttSessSubject returns the per-client session-record subject.
func mqttSessSubject(domainTk, cidHash string) string {
	return mqttSessStreamSubjectPrefix + domainTk + cidHash
}

// mqttStopSignalled reports whether any of the stop signals has fired.
func mqttStopSignalled(stop []<-chan struct{}) bool {
	for _, ch := range stop {
		select {
		case <-ch:
			return true
		default:
		}
	}
	return false
}
