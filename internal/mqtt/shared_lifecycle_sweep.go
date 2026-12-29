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
	"sort"
	"strings"
	"time"
)

// The shared-group lifecycle's SWEEP arms (issue #107, the shared-group lifecycle transfer): what
// the periodic per-account maintenance does for group durables now that no walk of the
// session records decides their fate.
//
//   - sweepSharedConsumers classifies each `$MQTT_SHARED_` consumer the orphaned-consumer sweep
//     found against its GROUP RECORD — a record that exists — and deletes it only under that
//     record's authority: the incarnation is retiring (finish the retirement), or it is
//     DERIVED retired (a delayed create that landed after retirement). Everything else is
//     retained: the live incarnation, an ordinal the record never issued, a group record
//     this broker cannot read or that is absent, and the pre-transfer name shape, which
//     carries no incarnation and is an unsupported persisted shape.
//   - sweepSharedGroupRetirements walks the group records and finishes every retiring entry
//     whose leaver crashed inside L2: the consumer's deletion classified (a consumer already
//     gone is `gone`) and the entry removed. It also removes the ownerships that a writer paused
//     across a retirement stored after its purge, and, of each LIVE incarnation, the ownerships whose
//     sources the group has settled (sweepSettledOwnerships).
//   - sweepAcqReleaseVerdicts is a pass OF ITS OWN over the session records that EXECUTES
//     committed release verdicts, connected or not — the verdict is the release authority,
//     and a hard crash leaves DisconnectedAt at zero on a record nothing else revisits when its
//     session never expires — once the same verdicts have been observed on two consecutive
//     passes, WHATEVER the record's sequence did meanwhile (issue #107 7e): a connected session's
//     unrelated saves move the sequence on every pass, and keying on it left a verdict whose
//     owner's run failed with no executor at all. It never writes the record: the owner clears
//     a verdict on its next save, and the release CAS makes this executor converge with a live
//     owner.
//
// Every arm acts only on records it READ. Exhaustion of any walk authorizes nothing, and
// none deletes a group record or a ledger. Ownership records are deleted of retired incarnations, and of
// a live one under its floors only.

// mqttSharedConsumerDisposition is what the consumer sweep decided about one shared consumer.
type mqttSharedConsumerDisposition uint8

const (
	// mqttSharedConsumerRetain: the live incarnation, or a reading that licenses nothing.
	mqttSharedConsumerRetain mqttSharedConsumerDisposition = iota + 1
	// mqttSharedConsumerRefusedShape: the pre-transfer name, retained and reported once per pass.
	mqttSharedConsumerRefusedShape
	// mqttSharedConsumerRetiring: its deletion is owed; the sweep finishes L2.
	mqttSharedConsumerRetiring
	// mqttSharedConsumerRetired: derived retired; deleted under the group record's authority.
	mqttSharedConsumerRetired
)

// classifySharedConsumer reads the consumer's group record and applies the derived-retirement
// rule. A group record that is absent attributes nothing: a consumer is created only after its
// join landed, so absence licenses nothing and the consumer is retained with a warning.
func (as *mqttAccountSessionManager) classifySharedConsumer(name string) (mqttSharedConsumerDisposition, string, uint64) {
	tail, ok := strings.CutPrefix(name, mqttSharedConsumerDurablePrefix)
	if !ok {
		return mqttSharedConsumerRetain, _EMPTY_, 0
	}
	qkey, inc, ok := mqttParseSharedIncName(tail)
	if !ok {
		return mqttSharedConsumerRefusedShape, _EMPTY_, 0
	}
	g := as.jsa.loadSharedGroup(as.sessStreamEpoch, qkey)
	if g.status != mqttOutboundValid {
		return mqttSharedConsumerRetain, qkey, inc
	}
	switch g.rec.classifyInc(inc) {
	case mqttSharedIncRetiring:
		return mqttSharedConsumerRetiring, qkey, inc
	case mqttSharedIncRetired:
		return mqttSharedConsumerRetired, qkey, inc
	}
	return mqttSharedConsumerRetain, qkey, inc
}

// sweepSharedConsumers disposes of the shared consumers the orphaned-consumer sweep collected.
func (as *mqttAccountSessionManager) sweepSharedConsumers(s *Server, names []string) {
	refused := 0
	for _, name := range names {
		disp, qkey, inc := as.classifySharedConsumer(name)
		switch disp {
		case mqttSharedConsumerRefusedShape:
			refused++
		case mqttSharedConsumerRetiring:
			if err := as.jsa.retireSharedIncarnation(as.sessStreamEpoch, qkey, inc); err != nil {
				s.Debugf("MQTT orphaned consumer sweep: finishing the retirement of %q: %v", name, err)
			}
		case mqttSharedConsumerRetired:
			// DERIVED from the group record: allocated, not live, not retiring, so it passed
			// through live -> retiring -> deleted and this consumer is a delayed create that
			// landed afterwards. Deleted under that record's authority, never on its absence.
			// PACED (issue #212): a refused delete is skipped; the next sweep derives it again.
			if _, err := as.jsa.deleteConsumer(mqttStreamName, name, false, mqttDeletePaced); isDeletePaced(err) {
				s.Debugf("MQTT orphaned consumer sweep left retired shared consumer %q for a later sweep: "+
					"background consumer deletes are paced", name)
				continue
			} else if isErrorOtherThan(err, JSConsumerNotFoundErr) {
				s.Warnf("MQTT orphaned consumer sweep: unable to delete retired shared consumer %q: %v", name, err)
				continue
			}
			s.Debugf("MQTT orphaned consumer sweep deleted retired shared consumer %q (incarnation %d of %q)", name, inc, qkey)
		default:
			if qkey == _EMPTY_ {
				continue
			}
			s.Debugf("MQTT orphaned consumer sweep retains shared consumer %q: its group record licenses no deletion", name)
		}
	}
	if refused > 0 {
		s.Warnf("MQTT orphaned consumer sweep: %d shared consumer(s) carry a name with no incarnation, a "+
			"format this broker no longer writes; they are retained, not deleted. Stop this account's "+
			"brokers and recreate the broker-owned JetStream state (the $MQTT_* streams); this is not a "+
			"rolling upgrade", refused)
	}
}

// sweepSharedGroupRetirements finishes every retiring entry on every group record: a leaver
// that crashed inside L2 left the entry as the durable marker of its unfinished reclamation.
//
// The group records are LISTED by subject and loaded one by one, never walked by sequence:
// they share $MQTT_sess with the session records and every in-flight record, so a sequence
// walk from 1 would read every block of that stream on every pass, the cold-block cost
// walkSessionRecords stopped paying (issue #179). A listing that is not complete defers the
// whole pass, acting on nothing it did return: the next pass sees the rest, and a retiring
// entry is a durable marker that waits. Group records are never deleted, so a complete listing
// misses none that existed when it began; one created concurrently waits for a later pass.
func (as *mqttAccountSessionManager) sweepSharedGroupRetirements(s *Server) {
	filter := mqttSharedGroupWalkFilter()
	subjects, complete, err := as.jsa.streamSubjectsComplete(mqttSessStreamName, filter)
	if err != nil {
		s.Debugf("MQTT shared group sweep deferred: listing the group records: %v", err)
		return
	}
	if !complete {
		s.Debugf("MQTT shared group sweep deferred: the group-record listing is incomplete")
		return
	}
	names := make([]string, 0, len(subjects))
	for subj := range subjects {
		names = append(names, subj)
	}
	sort.Strings(names)
	prefix := mqttSharedLifecycleStreamSubjectPrefix + mqttSharedGroupClassTk + "."
	for _, subj := range names {
		smsg, err := as.jsa.loadLastMsgFor(mqttSessStreamName, subj)
		if err != nil {
			if isErrorOtherThan(err, JSNoMessageFoundErr) {
				s.Debugf("MQTT shared group sweep: loading %q: %v", subj, err)
			}
			continue
		}
		rest := strings.TrimPrefix(smsg.Subject, prefix)
		g, derr := mqttDecodeSharedGroup(smsg.Data, as.sessStreamEpoch, rest)
		if derr != nil {
			// A record this broker cannot interpret is retained whole; nothing on it is acted
			// on, and it is reported so an operator can act.
			s.Warnf("MQTT shared group sweep: the group record at sequence %d cannot be interpreted and is left alone: %v",
				smsg.Sequence, derr)
			continue
		}
		for _, inc := range g.Retiring {
			if err := as.jsa.retireSharedIncarnation(as.sessStreamEpoch, g.Group, inc); err != nil {
				s.Debugf("MQTT shared group sweep: finishing the retirement of incarnation %d of %q: %v", inc, g.Group, err)
			}
		}
		for _, inc := range as.lateOwnershipProbes(g) {
			if err := as.jsa.removeLateOwnerships(g.Group, inc); err != nil {
				s.Debugf("MQTT shared group sweep: removing late ownerships of incarnation %d of %q: %v", inc, g.Group, err)
			}
		}
		if g.Live != nil {
			as.sweepSettledOwnerships(s, g.Group, g.Live.Inc)
		}
	}
}

// mqttSharedAckFloorRead is one reading of how far a live incarnation's sources are settled.
type mqttSharedAckFloorRead struct {
	inc      uint64
	ackFloor uint64
	at       time.Time
}

// sweepSettledOwnerships removes the ownerships of a live incarnation whose sources are settled: those at
// or below the ack floor of the group's consumer.
//
// THE ACK FLOOR IS ACTED ON ONLY ONCE IT IS OLD, nearly one sweep interval by this broker's own
// monotonic clock. After a power loss a consumer or the message stream can come back behind what was
// acknowledged, and a floor raised over a message that is offered again withholds it. A reading too young
// to act on is kept, so passes that follow each other quickly do not restart its age.
func (as *mqttAccountSessionManager) sweepSettledOwnerships(s *Server, qkey string, inc uint64) {
	ci, err := as.jsa.lookupConsumer(mqttStreamName, mqttSharedConsumerDurablePrefix+qkey+"_"+mqttSharedIncToken(inc))
	if err != nil || ci == nil {
		s.Debugf("MQTT shared group sweep: the ack floor of incarnation %d of %q could not be read: %v", inc, qkey, err)
		return
	}
	ackFloor, ok := as.agedAckFloor(qkey, mqttSharedAckFloorRead{inc: inc, ackFloor: ci.AckFloor.Stream, at: time.Now()})
	if !ok {
		return
	}
	through := mqttSharedSettledThrough(ackFloor)
	if through == 0 {
		return
	}
	n, err := as.jsa.removeSettledOwnerships(as.sessStreamEpoch, qkey, inc, through)
	if err != nil {
		s.Debugf("MQTT shared group sweep: removing the settled ownerships of incarnation %d of %q: %v", inc, qkey, err)
	}
	if n > 0 {
		s.Debugf("MQTT shared group sweep: removed the ownerships of %d windows of incarnation %d of %q, settled up to %d",
			n, inc, qkey, through)
	}
}

// agedAckFloor returns the ack floor a pass may act on: the lower of cur and the reading kept from an
// earlier pass, once that one is old enough. The kept reading is then replaced by cur.
func (as *mqttAccountSessionManager) agedAckFloor(qkey string, cur mqttSharedAckFloorRead) (uint64, bool) {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.sharedAckFloorRead == nil {
		as.sharedAckFloorRead = make(map[string]mqttSharedAckFloorRead)
	}
	prev, ok := as.sharedAckFloorRead[qkey]
	if ok && prev.inc == cur.inc && cur.at.Sub(prev.at) < mqttSessionExpirySweepInterval()/10*9 {
		return 0, false
	}
	as.sharedAckFloorRead[qkey] = cur
	if !ok || prev.inc != cur.inc {
		return 0, false
	}
	return min(prev.ackFloor, cur.ackFloor), true
}

// lateOwnershipProbes is what this pass probes of a group (retiredToProbe), and moves its cursor. Group
// records are never deleted, so neither is a cursor.
func (as *mqttAccountSessionManager) lateOwnershipProbes(g *mqttSharedGroupRecord) []uint64 {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.sharedProbeAt == nil {
		as.sharedProbeAt = make(map[string]uint64)
	}
	incs, next := g.retiredToProbe(as.sharedProbeAt[g.Group])
	as.sharedProbeAt[g.Group] = next
	return incs
}

// removeLateOwnerships removes the ownerships and floors stored under a retired incarnation after its
// purge. An election at QoS 0 carries no authority the retirement moved, so a first one paused across the
// purge can still land, and so can a hand-over checked before the purge was applied and a floor.
// Neither elects or withholds anybody, because the incarnation's consumer is gone; they only take up space.
//
// NO MARK SAYS THAT AN INCARNATION IS CLEAN: a writer can be paused for longer than any mark waits. The
// listing comes first because an empty purge is still a write on every replica.
func (jsa *mqttJSA) removeLateOwnerships(qkey string, inc uint64) error {
	for _, filter := range mqttSharedIncElectionFilters(qkey, inc) {
		subs, _, err := jsa.streamSubjects(mqttSessStreamName, filter)
		if err != nil {
			return err
		}
		if len(subs) > 0 {
			return jsa.purgeSharedOwnerships(qkey, inc)
		}
	}
	return nil
}

// mqttSharedVerdictObservation is one pass's reading of a record's verdicts, keyed by the
// record's subject: the verdicts it carried. NOT the sequence it stood at: a verdict is durable
// authority in every record that carries it, so its stability is the verdicts' own.
type mqttSharedVerdictObservation struct {
	verdicts string
}

// sweepAcqReleaseVerdicts executes committed release verdicts from every session record,
// after the same verdicts were observed on two consecutive passes. Executing concurrently with a
// live owner is safe — L1's CAS on the exact entry converges — and a live owner that keeps
// saving its record for other reasons is no evidence that it executes its verdicts.
func (as *mqttAccountSessionManager) sweepAcqReleaseVerdicts(s *Server) {
	seen := make(map[string]mqttSharedVerdictObservation)
	if err := as.walkSessionRecords(func(smsg *StoredMsg) error {
		ps := &mqttPersistedSession{}
		if uerr := json.Unmarshal(smsg.Data, ps); uerr != nil {
			// Unreadable, or a shape the decode refuses: nothing here is acted on. A verdict
			// is authority only in a record this broker can interpret.
			return nil
		}
		if len(ps.AcqReleases) == 0 {
			return nil
		}
		rendered, _ := json.Marshal(ps.AcqReleases)
		obs := mqttSharedVerdictObservation{verdicts: string(rendered)}
		seen[smsg.Subject] = obs
		as.mu.Lock()
		prev, had := as.sharedVerdictSeen[smsg.Subject]
		as.mu.Unlock()
		if !had || prev != obs {
			return nil
		}
		// STABLY OBSERVED: the same verdicts on two consecutive passes.
		// Execute them. The record is never written here; its owner clears a verdict on its
		// own next save, and the release CAS converges with it.
		if !mqttValidSessGen(ps.Gen) {
			return nil
		}
		// A REGISTERED ACTOR for this client, every ledger write and fence admitted per attempt:
		// each one rewrites the client's authority.
		clientID := ps.ID
		deregister := as.registerForegroundActor(clientID)
		defer deregister()
		admit := func() bool {
			_, _, idle := as.admitForegroundOrIdle(clientID)
			return idle == nil
		}
		cw := mqttSharedAdmissionOnly(admit)
		for _, r := range ps.AcqReleases {
			if _, rerr := as.jsa.executeSharedRelease(as.sessStreamEpoch, ps.ID, ps.Gen, r, cw); rerr != nil {
				s.Debugf("MQTT shared verdict sweep: executing the release of %q for %q: %v", r.Acq, ps.ID, rerr)
			}
		}
		return nil
	}); err != nil {
		// Releases already executed stay executed. This pass's observation is not published:
		// the next pass compares against the last pass that reached the end.
		s.Debugf("MQTT shared verdict sweep ended: %v", err)
		return
	}
	as.mu.Lock()
	as.sharedVerdictSeen = seen
	as.mu.Unlock()
}
