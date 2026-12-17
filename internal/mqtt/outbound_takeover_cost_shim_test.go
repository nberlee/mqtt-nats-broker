//go:build mqtt_fulltests

package mqtt

import (
	"sync/atomic"
	"time"
)

// The tree-specific half of the takeover cost measurement (outbound_takeover_cost_test.go): on a
// tree with the pipelined fast-path confirmation, a barrier that holds one session's source
// confirmations after their enqueue, and a probe of the server's confirmation window. A tree
// without them carries the same names reporting "not applicable".

// takeoverConfirmBarrierApplicable reports whether this tree has fast-path confirmations to hold.
func takeoverConfirmBarrierApplicable() bool { return true }

// takeoverConfirmBarrier holds every confirmed source acknowledgement of one session in its wait,
// after the acknowledgement was enqueued: each held confirmation keeps its slot of the server's
// confirmation window (confirmFastSettlementOffTheReadLoop releases the slot only when the
// confirmation returns), and its settlement stays outstanding.
type takeoverConfirmBarrier struct {
	gate     chan struct{}
	released atomic.Bool
	held     atomic.Int64
	restore  func()
}

func takeoverInstallConfirmBarrier(sess *mqttSession) *takeoverConfirmBarrier {
	b := &takeoverConfirmBarrier{gate: make(chan struct{})}
	prev := mqttTestSourceAckWaitHook.Get()
	mqttTestSourceAckWaitHook.Set(func(s *mqttSession) {
		if prev != nil {
			prev(s)
		}
		if s != sess {
			return
		}
		b.held.Add(1)
		defer b.held.Add(-1)
		select {
		case <-b.gate:
		case <-time.After(5 * time.Minute):
		}
	})
	b.restore = func() { mqttTestSourceAckWaitHook.Set(prev) }
	return b
}

// heldNow is the number of confirmations waiting at the barrier.
func (b *takeoverConfirmBarrier) heldNow() int { return int(b.held.Load()) }

// release lets every held confirmation complete; idempotent.
func (b *takeoverConfirmBarrier) release() {
	if b.released.CompareAndSwap(false, true) {
		close(b.gate)
	}
}

// remove releases and uninstalls the barrier.
func (b *takeoverConfirmBarrier) remove() {
	b.release()
	b.restore()
}

// takeoverConfirmSlotsOccupied is the number of occupied slots in s's fast-path confirmation window.
func takeoverConfirmSlotsOccupied(s *Server) int {
	return len(s.mqtt.fastConfirms.slots)
}
