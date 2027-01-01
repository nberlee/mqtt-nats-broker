//go:build mqtt_fulltests

package mqtt

import "fmt"

// testReadyForUse is the durable and configuration half of readiness for use, judged from the
// records: the source consumer's resource stands LIVE and undisposed, the consumer's name is owned
// LIVE by exactly that incarnation, and the stream imposes no inactivity limit that could reap it.
func testReadyForUse(jsa *mqttJSA, id, epoch, gen, inc string) error {
	r, _, rerr := jsa.loadOutboundResource(id, epoch, gen, inc)
	switch {
	case rerr != nil:
		return fmt.Errorf("resource %q/%q: %w", gen, inc, rerr)
	case r == nil:
		return fmt.Errorf("resource %q/%q does not stand", gen, inc)
	case r.Kind != mqttResourceSourceConsumer:
		return fmt.Errorf("resource %q/%q is of kind %q, not a source consumer", gen, inc, r.Kind)
	case r.State != mqttResourceLive:
		return fmt.Errorf("resource %q/%q is in state %d, not LIVE", gen, inc, r.State)
	case r.Disposal != nil:
		return fmt.Errorf("resource %q/%q was disposed (%s)", gen, inc, r.Disposal.Reason)
	}
	// A name is claimed before its consumer is created, so an absent record is no claim.
	o, _, oerr := jsa.loadNameOwnership(id, epoch, mqttOwnedStreamMsgs, r.Name)
	switch {
	case oerr != nil:
		return fmt.Errorf("the ownership of %q: %w", r.Name, oerr)
	case o == nil:
		return fmt.Errorf("no ownership record stands for %q", r.Name)
	case o.State != mqttNameOwnLive:
		return fmt.Errorf("the ownership of %q is in state %d, not LIVE", r.Name, o.State)
	case o.OwnerGen != gen || o.OwnerInc != inc:
		return fmt.Errorf("%q is owned by %q/%q, not %q/%q", r.Name, o.OwnerGen, o.OwnerInc, gen, inc)
	}
	// The stream is read fresh: a limit imposed after the consumer was created shows only there.
	si, lerr := jsa.lookupStream(mqttStreamName)
	return mqttJudgeConsumerInactivity(mqttStreamName, si, lerr, nil)
}
