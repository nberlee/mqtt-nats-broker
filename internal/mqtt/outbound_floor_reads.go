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

// THE FLOOR READS A RUN OF POSITIONS IN THREE PIPELINED REQUESTS: the duties, the exchanges those
// name, and the registers and resources those name. One position is decided from about five
// records, and a batch composed from single reads stood open for as long as they took: under
// continuous deliveries an admission moved the ledger inside that window nearly every time.
//
// THE REQUESTS ARE MADE IN THE ORDER THE SINGLE READS WERE, which is what the verdicts rest on: a
// register or a resource is read after the exchange that names it, and an exchange after its duty.
// A resource is answered from ONE read however many positions name it. That read is after every
// duty of the run, and a hold edge is written only by the batch that admits its exchange, so an
// edge it does not list never appears for any of them.
//
// THE RESPONSES DECIDE NOTHING HERE. They name what the next request asks for, and are handed to
// the ordinary loaders, which decode and refuse as they always do. A record without a response is
// read singly by its loader, so a lost reply is never an absence.

// withFloorPrefetch returns a view of jsa that answers the first read of every record deciding
// positions [from, to) of generation gen, and every read of the resources they name. A request
// that failed ends the prefetch: what it did not answer is read singly.
func (jsa *mqttJSA) withFloorPrefetch(id, epoch, gen string, from, to uint64) *mqttJSA {
	if to <= from+1 {
		return jsa
	}
	idHash := getHash(id)
	p := &mqttPrefetchedReads{resp: map[string]*JSApiMsgGetResponse{}, repeat: map[string]struct{}{}}
	// request asks for one stage and hands every message it was answered with to each.
	request := func(set []string, each func(i int, m *StoredMsg)) bool {
		if len(set) == 0 {
			return true
		}
		resps, err := jsa.loadLastMsgForMulti(mqttSessStreamName, set)
		for i, r := range resps {
			if i >= len(set) || r == nil {
				continue
			}
			p.resp[mqttPrefetchKey(mqttSessStreamName, set[i])] = r
			if each != nil && r.Error == nil && r.Message != nil {
				each(i, r.Message)
			}
		}
		return err == nil
	}
	view := func() *mqttJSA {
		if len(p.resp) == 0 {
			return jsa
		}
		v := *jsa
		v.prefetched = p
		return &v
	}

	duties := make([]string, 0, to-from)
	for ord := from; ord < to; ord++ {
		duties = append(duties, mqttDutySubject(idHash, gen, ord))
	}
	var exchanges, nonces, rest []string
	named := map[string]struct{}{}
	name := func(set *[]string, subj string) bool {
		if _, dup := named[subj]; dup {
			return false
		}
		named[subj] = struct{}{}
		*set = append(*set, subj)
		return true
	}
	resource := func(inc string) {
		subj := mqttResourceSubject(idHash, gen, inc)
		p.repeat[mqttPrefetchKey(mqttSessStreamName, subj)] = struct{}{}
		name(&rest, subj)
	}
	if !request(duties, func(i int, m *StoredMsg) {
		d, err := mqttDecodeDutyEntry(m.Data, id, epoch, gen, from+uint64(i))
		if err != nil {
			return
		}
		switch d.Kind {
		case mqttDutyExchange:
			if name(&exchanges, mqttExchangeSubject(idHash, gen, d.Ref)) {
				nonces = append(nonces, d.Ref)
			}
		case mqttDutyProvision, mqttDutyCleanup:
			if d.State == mqttDutyTerminal {
				resource(d.Ref)
			}
		}
	}) {
		return view()
	}
	if !request(exchanges, func(i int, m *StoredMsg) {
		x, err := mqttDecodeOutboundExchange(m.Data, id, epoch, gen, nonces[i])
		if err != nil || !mqttExchangePhaseEnded(x.Phase) {
			return
		}
		name(&rest, mqttInflightSubject(idHash, gen, x.PI))
		for _, h := range x.Holds {
			resource(h.Inc)
		}
		if x.RetainedOwner != _EMPTY_ {
			resource(x.RetainedOwner)
		}
	}) {
		return view()
	}
	request(rest, nil)
	return view()
}
