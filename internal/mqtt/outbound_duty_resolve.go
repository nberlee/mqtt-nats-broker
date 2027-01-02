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
)

// mqttDutyResolveAttempts bounds opResolveExchangeDuties' recompositions on a stale expectation.
const mqttDutyResolveAttempts = 8

// opResolveExchangeDuties writes terminal, in ONE authority-free batch, each given delivery duty whose
// exchange owes no further delivery. A duty it cannot earn (its exchange unended or unreadable, the
// entry already terminal or naming another exchange) is left out for a later pass rather than failing
// the rest; when none is left the call is an error, since the caller counted on progress. The write
// boundary judges every member again (checkDutyEndingIsEarned). known supplies exchanges the caller
// already read: an ending is absorbing, so a read that showed one still shows it.
//
// The exchanges are read once and the entries per attempt: a pass that lost an entry to another
// resolver recomposes from a fresh read, under a fresh transition id (a refused attempt wrote nothing).
func (jsa *mqttJSA) opResolveExchangeDuties(id, epoch, gen string, duties []mqttSweptDuty,
	txn string, known map[string]*mqttOutboundExchange) error {

	auth, _, err := jsa.requireAuthority(id, epoch)
	if err != nil {
		return err
	}
	if auth == nil {
		// AN ABSENT AUTHORITY WITHHOLDS, and is never read as permission.
		return fmt.Errorf("client %q has no outbound authority, so no duty of its may be resolved", id)
	}
	exchanges := make(map[string]*mqttOutboundExchange, len(duties))
	for _, d := range duties {
		if d.Entry == nil || d.Entry.Kind != mqttDutyExchange || exchanges[d.Entry.Ref] != nil {
			continue
		}
		x := known[d.Entry.Ref]
		if x == nil || x.Nonce != d.Entry.Ref {
			var xerr error
			if x, _, xerr = jsa.loadOutboundExchange(id, epoch, gen, d.Entry.Ref); xerr != nil || x == nil {
				continue
			}
		}
		exchanges[x.Nonce] = x
	}
	for attempt := 0; attempt < mqttDutyResolveAttempts; attempt++ {
		if attempt > 0 {
			txn = mqttNewInflightNonce()
		}
		if err = jsa.resolveExchangeDutiesOnce(id, epoch, gen, auth, exchanges, duties, txn); err == nil ||
			!mqttIsStaleExpectation(err) {
			break
		}
	}
	return err
}

// resolveExchangeDutiesOnce is one composition and commit of opResolveExchangeDuties.
func (jsa *mqttJSA) resolveExchangeDutiesOnce(id, epoch, gen string, auth *mqttOutboundAuthority,
	exchanges map[string]*mqttOutboundExchange, duties []mqttSweptDuty, txn string) error {

	idHash := getHash(id)
	var members []mqttTransitionMember
	for _, d := range duties {
		if d.Entry == nil || d.Entry.Kind != mqttDutyExchange {
			continue
		}
		x := exchanges[d.Entry.Ref]
		if x == nil || !mqttExchangeDeliveryDutyEnded(x.Phase) {
			continue
		}
		cur, curSeq, lerr := jsa.loadDutyEntryAt(id, epoch, gen, d.Ord)
		if lerr != nil || cur == nil || mqttDutyResolved(cur.State) || cur.Ref != x.Nonce {
			continue
		}
		body, berr := mqttResolvedDutyBody(cur, mqttDutyOutcomeResolved)
		if berr != nil {
			return berr
		}
		members = append(members, mqttTransitionMember{
			subj: mqttDutySubject(idHash, gen, d.Ord), expect: curSeq, body: body})
	}
	if len(members) == 0 {
		return fmt.Errorf("none of the %d duties of %q/%q given is resolvable now", len(duties), id, gen)
	}
	_, err := jsa.commitOp(&mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{
			ID: id, Epoch: epoch, Txn: txn, Scope: gen, Op: "op-" + txn, Kind: mqttTransitionResolveDuties,
			Gen: auth.Gen, Tenure: auth.Tenure, OwnerTxn: auth.OwnerTxn,
		},
		Extra: members,
	})
	return err
}
