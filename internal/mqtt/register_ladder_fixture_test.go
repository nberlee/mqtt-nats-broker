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
	"encoding/json"
	"fmt"
)

// The admission ladder (runInflightAdmission) driven with a writer of the test's own.
//
// Production hands the ladder one writer, the authority-carrying admission. A test of the LADDER
// itself, of what it does with an occupied subject, a lost response or a cancelled allocation, needs
// an occupant and a write outcome that admission would not produce, so it drives the same ladder over
// a bare register-and-marker pair. No exchange stands beside such a register: a test of
// acknowledgement or recovery admits through trackAdmitted instead.

// testPairWriter is the create or pair-replacement write of one ladder attempt.
type testPairWriter func(subject string, regExpect, markerExpect uint64, r *mqttInflightRecord) (uint64, error)

// testStoreRegister runs the ladder for one allocation, honouring the testInflightStore seam.
func (sess *mqttSession) testStoreRegister(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string) bool {
	return sess.testStoreRegisterWith(c, pi, qos, jsDur, sseq, nonce, sess.asm.testStorePair)
}

// testStoreRegisterWith is testStoreRegister with the pair write replaced outright.
func (sess *mqttSession) testStoreRegisterWith(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string,
	pair testPairWriter) bool {
	return sess.runInflightAdmission(c, pi, qos, jsDur, sseq, nonce, mqttInflightStoreAttempts,
		func(regExpect, markerExpect uint64, registerOnly bool, _, rec *mqttInflightRecord, subject string) (uint64, bool, error) {
			if registerOnly {
				seq, err := sess.asm.storeInflightCAS(subject, regExpect, rec)
				return seq, false, err
			}
			seq, err := pair(subject, regExpect, markerExpect, rec)
			return seq, false, err
		}, nil, nil)
}

// testStorePair writes the pair. A testInflightStore hook stands for the register's write: it decides
// the pair's outcome, and the marker shares the register's fate as in an atomic batch, so it is
// written exactly when the hook reported success or its register landed behind a lost response.
func (as *mqttAccountSessionManager) testStorePair(subject string, regExpect, markerExpect uint64, r *mqttInflightRecord) (uint64, error) {
	if err := mqttRefuseGenericFenceWrite(subject, r); err != nil {
		return 0, err
	}
	as.mu.RLock()
	hook := as.testInflightStore
	as.mu.RUnlock()
	if hook == nil {
		return as.jsa.testStoreInflightPair(subject, regExpect, markerExpect, r)
	}
	seq, err := hook(subject, regExpect, r)
	landed := err == nil
	if !landed {
		cur, _, lerr := as.loadInflightRecord(subject)
		landed = lerr == nil && cur != nil && cur.Nonce == r.Nonce
	}
	if landed {
		body, merr := mqttBuildInflightMarker(r.Nonce)
		if merr != nil {
			return 0, merr
		}
		if _, merr := as.jsa.storeMsg(subject+"."+mqttInflightMarkerSuffix, -1, body); merr != nil {
			return 0, merr
		}
	}
	return seq, err
}

// testStoreInflightPair writes a register and its unsent marker as one atomic batch, each under its
// own expected sequence, and returns the register's sequence.
func (jsa *mqttJSA) testStoreInflightPair(subject string, regExpect, markerExpect uint64, r *mqttInflightRecord) (uint64, error) {
	if verr := mqttValidateInflightShape(r); verr != nil {
		return 0, fmt.Errorf("refusing to store an unsupported in-flight shape on %q: %w", subject, verr)
	}
	markerBody, err := mqttBuildInflightMarker(r.Nonce)
	if err != nil {
		return 0, err
	}
	regBody, _ := json.Marshal(r)
	batchID := mqttNewInflightNonce()
	mmsg, mhdr := mqttFrameBatchWrite(markerExpect, markerBody, batchID, 1, false)
	rmsg, rhdr := mqttFrameBatchWrite(regExpect, regBody, batchID, 2, true)
	bi, err := jsa.newAtomicBatchRequest(mqttJSAMsgStore, []mqttBatchMsg{
		{subj: subject + "." + mqttInflightMarkerSuffix, hdr: mhdr, msg: mmsg},
		{subj: subject, hdr: rhdr, msg: rmsg},
	})
	if err != nil {
		return 0, err
	}
	resp := bi.(*JSPubAckResponse)
	if aerr := resp.ToError(); aerr != nil {
		return 0, aerr
	}
	if resp.PubAck == nil || resp.BatchId != batchID || resp.BatchSize != 2 {
		return 0, fmt.Errorf("the pair on %q was acknowledged as another write: %+v", subject, resp.PubAck)
	}
	return resp.Sequence, nil
}
