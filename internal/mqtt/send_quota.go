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

// THE SEND QUOTA of a connection (Spec5 [4.9]): the QoS 1 and 2 PUBLISHes it was sent and has not answered. A
// connection whose resume restored exchanges of the QoS 2 window has one, from before its first PUBLISH to its
// end, because what it is owed again can be more than its Receive Maximum allows at a time.
//
// It counts packets, not the session's records of them. Those differ for each kind of delivery, outlive the
// connection, and can hold a unit that no packet will ever free: a resend that waited for that one would wait
// for good. So a resend needs a place here and nothing else, while a new delivery is admitted only when all
// the units of the session fit (capacityAvailableLocked), and then every resend fits beside it too.
//
// A PLACE IS TAKEN WHERE THE PUBLISH IS LICENSED, in the critical section that checks there is one: by
// beginSendLocked for a tracked delivery of any kind, by sendWindowPublish for one of the window. It is given
// back by the client's last answer, or by the section that took it when that wrote nothing, in the critical
// section that lets the next one of its identifier open.

package mqtt

// mqttSendQuota is guarded by the session lock. A nil one is that of a connection without a quota.
type mqttSendQuota struct {
	held map[uint16]*mqttSendPlace
}

// mqttSendPlace is the place of one PUBLISH.
type mqttSendPlace struct {
	quota *mqttSendQuota
	pi    uint16
	qos   byte
	// src is the source of a tracked delivery: until its section ends, no later one of the window goes out.
	// Zero for the window's own, whose order the window knows.
	src mqttDeferredKey
	// fast is the allocation of a QoS 1 delivery of the fast path, which says whether its frame went out.
	fast *mqttFastAlloc
	// open: the section that took the place has not ended. answered: the client's last answer came meanwhile.
	open, answered bool
	// released: the client's PUBREC came, so a PUBCOMP can be its last answer.
	released bool
}

func mqttNewSendQuota() *mqttSendQuota {
	return &mqttSendQuota{held: map[uint16]*mqttSendPlace{}}
}

// holds reports whether pi has a place, so that sending its PUBLISH once more (MQTT 3.1.1) takes none.
func (q *mqttSendQuota) holds(pi uint16) bool { return q != nil && q.held[pi] != nil }

func (q *mqttSendQuota) used() int {
	if q == nil {
		return 0
	}
	return len(q.held)
}

// take gives the PUBLISH at pi its place and returns it for the section to close; nil when it takes none.
func (q *mqttSendQuota) take(pi uint16, qos byte, src mqttDeferredKey, fast *mqttFastAlloc) *mqttSendPlace {
	if q == nil || q.held[pi] != nil {
		return nil
	}
	p := &mqttSendPlace{quota: q, pi: pi, qos: qos, src: src, fast: fast, open: true}
	q.held[pi] = p
	return p
}

// answer takes one answer of the client at pi. The last one of its exchange gives the place back, once the
// section is over: until then the PUBLISH can still be on its way out. A PUBACK that arrives before the frame
// of a fast delivery went out answers nothing (processFastAckLocked), and neither does one of the wrong kind. It
// reports whether a place became free.
func (q *mqttSendQuota) answer(packet byte, pi uint16, failed bool) bool {
	if !q.holds(pi) {
		return false
	}
	p := q.held[pi]
	switch packet {
	case mqttPacketPubAck:
		if p.qos != 1 || p.fast != nil && !p.fast.consumedHere() {
			return false
		}
	case mqttPacketPubRec:
		if p.qos != 2 {
			return false
		}
		if !failed {
			p.released = true
			return false
		}
	default:
		if !p.released {
			return false
		}
	}
	if p.answered = true; p.open {
		return false
	}
	delete(q.held, pi)
	return true
}

// writing is the source of every tracked delivery whose section is open.
func (q *mqttSendQuota) writing() (srcs []mqttDeferredKey) {
	if q == nil {
		return nil
	}
	for _, p := range q.held {
		if p.open && p.src.jsDur != _EMPTY_ {
			srcs = append(srcs, p.src)
		}
	}
	return srcs
}

// close ends the section that took p, if it took one, and reports whether the place became free. Only the first
// close counts: after it the place is the client's to give back, and its identifier can have a new one.
func (p *mqttSendPlace) close(wrote bool) bool {
	if p == nil || !p.open {
		return false
	}
	p.open = false
	if wrote && !p.answered {
		return false
	}
	delete(p.quota.held, p.pi)
	return true
}

// sendQuotaLocked is the quota of c, which the window that its resume restored carries.
//
// Session lock held on entry.
func (sess *mqttSession) sendQuotaLocked(c *client) *mqttSendQuota {
	if sess.win == nil || sess.win.cc != c {
		return nil
	}
	return sess.win.quota
}

// afterSendPlace lets go what waited: for a place, when one became free, or for a delivery before it to be out.
//
// Session lock NOT held on entry.
func (sess *mqttSession) afterSendPlace(freed bool) {
	sess.mu.Lock()
	var naks []string
	if sess.c != nil && (freed || sess.resendsTogetherLocked()) {
		naks = sess.deferredNaksLocked()
	}
	sess.mu.Unlock()
	sess.publishLateNAKs(naks...)
}

// sendMayOpenLocked decides, as far as the quota goes, whether the PUBLISH of ack, tracked at pi, may be licensed
// on c now: a restored QoS 1 delivery in its turn while the walk decides (resend_order.go), any other one while
// the client's Receive Maximum allows one more. Refused, its hint is armed with the reply of this offer, and a
// later pass asks for it again. One that has its place already is an MQTT 3.1.1 repeat. A STORED ONE IS NEVER
// REFUSED: it has no offer that could bring it back, and the resume sends it before the connection's answers
// are read (replayRecoveredRetained).
//
// Session lock held on entry.
func (sess *mqttSession) sendMayOpenLocked(c *client, pi uint16, ack *mqttPending) bool {
	q := sess.sendQuotaLocked(c)
	if q == nil || q.holds(pi) || ack.jsDur == _EMPTY_ {
		return true
	}
	may := sess.rmax == 0 || q.used() < int(sess.rmax)
	if ack.kind == mqttPendingFast && sess.resendsTogetherLocked() && sess.owesTrackedResendLocked(ack) {
		may = sess.resendTurnsLocked().asks(pi)
	}
	delete(sess.win.asked, mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq}) // its offer came: a next turn is a new one
	switch {
	case may:
	case ack.kind == mqttPendingFast:
		sess.armOfferedHintLocked(pi, ack, ack.jsAckSubject)
	default:
		sess.armCutReplayHintLocked(pi)
	}
	return may
}
