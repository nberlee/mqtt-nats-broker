//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"strings"
	"testing"
)

// testOpRefusalEnv is a world with a serving authority and two consumer resources an obligation may
// hold.
func testOpRefusalEnv(t *testing.T, name string) (*testOutboundEnv, *mqttOutboundAuthority, *testJSAObserver) {
	t.Helper()
	e, done := testNewEnv(t, name)
	t.Cleanup(done)
	auth, _ := e.bootstrap(t, "txn-boot")
	e.sharedSource(t, auth.Gen)
	return e, auth, testObserveJSA(t, &e.asm.jsa)
}

// testOpAdmitRequest asks for a shared QoS 1 admission at pi under generation gen, its source the one the
// serving generation holds.
func testOpAdmitRequest(t *testing.T, e *testOutboundEnv, auth *mqttOutboundAuthority, pi uint16, gen string) *mqttAdmitPublishRequest {
	t.Helper()
	src := e.sharedSource(t, auth.Gen)
	txn := mqttNewInflightNonce()
	return &mqttAdmitPublishRequest{
		ID: e.id, Epoch: e.epoch, Txn: txn, Op: "op-" + txn, Gen: gen, Tenure: auth.Tenure,
		Register: testSourceRegister(pi, mqttSharedDurableOf(src.Acq), 1), Shared: src,
	}
}

// An admission decided under a generation the authority no longer serves is refused as exactly
// that, before anything it read for that generation is judged.
func TestOpAdmitPublishRefusesMovedAuthority(t *testing.T) {
	e, auth, _ := testOpRefusalEnv(t, "op-refusal-moved")
	r := testOpAdmitRequest(t, e, auth, 7, mqttGenSessEpoch())
	_, err := e.asm.jsa.opAdmitPublish(r)
	if err == nil || !strings.Contains(err.Error(), "entitlement that has moved on") {
		t.Fatalf("an admission under a moved generation was not refused as one: %v", err)
	}
}

// A register on a source no shared group serves is refused as that before anything is read for its group:
// every read but the authority's goes unanswered here.
func TestOpAdmitPublishRefusesAnOrdinarySourceBeforeItsGroupIsRead(t *testing.T) {
	e, auth, _ := testOpRefusalEnv(t, "op-refusal-ordinary")
	r := testOpAdmitRequest(t, e, auth, 7, auth.Gen)
	r.Register.Dur = "$MQTT_src"
	authSubj := mqttOutboundAuthoritySubject(getHash(e.id))
	drop := func(subject string, body []byte) bool {
		var req JSApiMsgGetRequest
		return json.Unmarshal(body, &req) == nil && req.LastFor != _EMPTY_ && req.LastFor != authSubj
	}
	e.asm.jsa.testDropRequest.Store(&drop)
	t.Cleanup(func() { e.asm.jsa.testDropRequest.Store(nil) })
	_, err := e.asm.jsa.opAdmitPublish(r)
	if err == nil || !strings.Contains(err.Error(), "only a shared group's delivery is admitted here") {
		t.Fatalf("the ordinary source was not refused before its group's unanswered reads: %v", err)
	}
}

// What a refused operation reads: the reads are serial and stop at the refusal, so an admission
// under a moved generation has read only the authority.
func TestOpRefusalCosts(t *testing.T) {
	e, auth, o := testOpRefusalEnv(t, "op-refusal-costs")
	idHash := getHash(e.id)
	moved := mqttGenSessEpoch()
	r := testOpAdmitRequest(t, e, auth, 7, moved)
	recordPrefix := testSubjectHasPrefix(mqttOutboundRecordSubjectPrefix())
	m := o.mark()
	if _, err := e.asm.jsa.opAdmitPublish(r); err == nil {
		t.Fatal("an admission under a moved generation must be refused")
	}
	if n := o.sends(m, recordPrefix); n != 1 || o.sends(m, testSubjectIs(mqttOutboundAuthoritySubject(idHash))) != 1 {
		t.Fatalf("the refused admission made %d issue #107 reads, want only the authority: %v", n, o.sentSubjects(m, recordPrefix))
	}
}
