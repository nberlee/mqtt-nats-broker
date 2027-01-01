package mqtt

import (
	"testing"
)

// TestConsumerChargeAccounting is test 10: tmaxack must reflect what this process
// actually charged, so a resume-then-teardown cycle cannot drive it negative.
//
// Regression: deleteConsumer subtracted the config's MaxAckPending
// unconditionally, but a consumer RESTORED from the session record is never
// charged (only the create path charges). Tearing one down therefore refunded a
// charge that was never made, inflating the account's remaining budget.
func TestConsumerChargeAccounting(t *testing.T) {
	t.Parallel()
	sess := &mqttSession{id: "charge"}

	// A consumer this process created.
	sess.mu.Lock()
	sess.chargeConsumerLocked("created", 100)
	sess.mu.Unlock()
	if sess.tmaxack != 100 {
		t.Fatalf("tmaxack = %v, want 100 after a create", sess.tmaxack)
	}

	// A consumer restored from the record: no charge, so no refund either.
	sess.mu.Lock()
	sess.refundConsumerChargeLocked("restored")
	sess.mu.Unlock()
	if sess.tmaxack != 100 {
		t.Errorf("tmaxack = %v, want 100: a restored consumer was refunded a charge it never made", sess.tmaxack)
	}

	// The created one refunds exactly once.
	sess.mu.Lock()
	sess.refundConsumerChargeLocked("created")
	sess.refundConsumerChargeLocked("created")
	sess.mu.Unlock()
	if sess.tmaxack != 0 {
		t.Errorf("tmaxack = %v, want 0 after refunding the charge exactly once", sess.tmaxack)
	}
	if sess.tmaxack < 0 {
		t.Error("tmaxack went negative")
	}
}
