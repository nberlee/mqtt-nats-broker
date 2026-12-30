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
	"errors"
	"fmt"
	"sync"
)

// A READ ROUND REQUESTS WHAT ONE STEP READS TOGETHER, and answers the step's ordinary loaders from
// the replies through a view of the assistant.
//
// THE KEY IS THE REQUEST. A loader is answered only when it asks for exactly what the round asked
// for, so a read whose subject turns out different (an inherited lineage, a cursor another walk
// moved) reaches the store without anyone comparing anything.
//
// ONE ANSWER PER READ. The next read of the same thing goes to the store, which is what a retry and
// every re-read that looks for progress need. A read marked repeat is the exception, for a record
// two readers of one step must judge alike.
//
// A VIEW LIVES FOR ONE STEP: one attempt, or one stage of a cleanup. It is passed down, never
// stored, and a commit drops it (commitAuthorityTransition), so no comparison of the write boundary
// is answered by what the transition was composed from.

// mqttReadKey names one read: the last message of a subject, a message by sequence (seq alone), the
// first message of a filter from a sequence, or one consumer's state.
type mqttReadKey struct {
	stream   string
	lastFor  string
	nextFor  string
	seq      uint64
	consumer string
}

func mqttReadLast(stream, subject string) mqttReadKey {
	return mqttReadKey{stream: stream, lastFor: subject}
}

func mqttReadSeq(stream string, seq uint64) mqttReadKey {
	return mqttReadKey{stream: stream, seq: seq}
}

func mqttReadNext(stream, filter string, from uint64) mqttReadKey {
	return mqttReadKey{stream: stream, nextFor: filter, seq: from}
}

func mqttReadConsumer(stream, durable string) mqttReadKey {
	return mqttReadKey{stream: stream, consumer: durable}
}

// mqttReadAnswer is a read's reply, or the error of a read that got none.
type mqttReadAnswer struct {
	msg  *JSApiMsgGetResponse
	cons *JSApiConsumerInfoResponse
	err  error
}

// mqttPrefetchedReads holds one view's answers, each given out once unless its key is in repeat.
type mqttPrefetchedReads struct {
	mu      sync.Mutex
	answers map[mqttReadKey]mqttReadAnswer
	repeat  map[mqttReadKey]struct{}
}

func newMQTTPrefetchedReads(n int) *mqttPrefetchedReads {
	return &mqttPrefetchedReads{answers: make(map[mqttReadKey]mqttReadAnswer, n), repeat: map[mqttReadKey]struct{}{}}
}

// take returns the answer to key and forgets it, so the same read's next call reaches the store; a
// repeat key's answer is kept.
func (p *mqttPrefetchedReads) take(key mqttReadKey) (mqttReadAnswer, bool) {
	if p == nil {
		return mqttReadAnswer{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	a, ok := p.answers[key]
	if _, kept := p.repeat[key]; ok && !kept {
		delete(p.answers, key)
	}
	return a, ok
}

// errMQTTUnansweredRead is a round's read that got no reply although the round reported no failure.
var errMQTTUnansweredRead = errors.New("the read got no reply")

// withReads requests every key together and returns a view answering each from its reply. A read
// without a reply is answered with the round's error: indeterminate, never an absence, and not sent
// again by the round, so an outage costs a step one request timeout. Keys in repeat, a subset of
// keys, answer every read of theirs.
func (jsa *mqttJSA) withReads(keys []mqttReadKey, repeat ...mqttReadKey) *mqttJSA {
	if jsa == nil {
		return nil // a fixture session whose record reads are all seamed
	}
	p := newMQTTPrefetchedReads(len(keys))
	reqs := make([]mqttJSARequest, len(keys))
	for i, k := range keys {
		if k.consumer != _EMPTY_ {
			reqs[i] = mqttNewJSARequest(mqttJSAConsumerLookup, fmt.Sprintf(JSApiConsumerInfoT, k.stream, k.consumer), nil)
			continue
		}
		body, err := json.Marshal(&JSApiMsgGetRequest{Seq: k.seq, LastFor: k.lastFor, NextFor: k.nextFor})
		if err != nil {
			return jsa.withoutPrefetch()
		}
		reqs[i] = mqttNewJSARequest(mqttJSAMsgLoad, fmt.Sprintf(JSApiMsgGetT, k.stream), body)
	}
	replies, err := jsa.requestAll(reqs)
	if err == nil {
		err = errMQTTUnansweredRead
	}
	for i, k := range keys {
		a := mqttReadAnswer{err: err}
		if i < len(replies) && replies[i] != nil {
			switch v := replies[i].value.(type) {
			case *JSApiMsgGetResponse:
				a = mqttReadAnswer{msg: v}
			case *JSApiConsumerInfoResponse:
				a = mqttReadAnswer{cons: v}
			}
		}
		p.answers[k] = a
	}
	for _, k := range repeat {
		p.repeat[k] = struct{}{}
	}
	v := *jsa
	v.prefetched = p
	return &v
}

// withoutPrefetch returns jsa without any view's answers: every read reaches the store.
func (jsa *mqttJSA) withoutPrefetch() *mqttJSA {
	if jsa.prefetched == nil {
		return jsa
	}
	v := *jsa
	v.prefetched = nil
	return &v
}
