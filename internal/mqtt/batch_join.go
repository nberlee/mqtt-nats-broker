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

import "sync"

// mqttBatchJoin lets shutdown stop the JetStream request path only after every atomic batch
// request it admitted has finished.
//
// A batch is several messages and a COMMIT the stream processes after it took them, and the
// requester's wait is what joins that work: the COMMIT's reply is sent once the stream has
// processed the batch. Stopping the request path under a requester still waiting abandons a
// batch the server holds, and a server that shuts down afterwards can still write the batch's
// staging store (an upstream shutdown race; the owner's report). So shutdown closes admission
// and waits for the admitted requests before it closes quitCh.
//
// FINISHED IS NOT ANSWERED. A request that timed out has stopped waiting without cancelling
// what it queued, so its batch can still be processed after the request path stops; the wait
// ends because every request keeps its own timeout, not because every batch was answered.
type mqttBatchJoin struct {
	mu       sync.Mutex
	idle     *sync.Cond
	inflight int
	closed   bool
}

// admit counts one atomic batch request in, before anything of it is queued. False once
// shutdown closed admission: the caller sends nothing.
func (b *mqttBatchJoin) admit() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	b.inflight++
	return true
}

// retire counts a finished request out: its reply arrived, it timed out, or startup was
// abandoned.
func (b *mqttBatchJoin) retire() {
	b.mu.Lock()
	b.inflight--
	if b.inflight == 0 && b.idle != nil {
		b.idle.Broadcast()
	}
	b.mu.Unlock()
}

// closeAndJoin refuses every later atomic batch request and waits until none admitted is
// still running. It is unbounded on purpose, like the other lifecycle joins: each request is
// bounded by its own timeout. observe, when set, sees the count right after admission closed.
func (b *mqttBatchJoin) closeAndJoin(observe func(inflight int)) {
	b.mu.Lock()
	b.closed = true
	if observe != nil {
		observe(b.inflight)
	}
	if b.idle == nil {
		b.idle = sync.NewCond(&b.mu)
	}
	for b.inflight > 0 {
		b.idle.Wait()
	}
	b.mu.Unlock()
}
