// Public entrypoint for the standalone MQTT broker: construct a Server bound to
// an external NATS connection and start/stop the MQTT listener.

package mqtt

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// ShutdownDrainTimeout bounds how long the convenience Shutdown() blocks waiting
// for the asynchronous shutdown lifecycle to complete. Timing out does not tear
// dependencies down under still-running cleanup; the lifecycle keeps running in
// the background and an orchestrator SIGKILL is the ultimate bound. It is also the
// deadline the lifecycle's client drain works to, which is why a deployment's
// termination grace budgets for it (docs/deploy/kubernetes).
const ShutdownDrainTimeout = 10 * time.Second

// NewServer builds an MQTT broker server bound to nc (the external NATS/JetStream
// service connection). opts carries the MQTT listener configuration; if nil,
// defaults are used. nodeName must be unique per instance (the origin its records
// carry); empty means one is generated.
func NewServer(nc *nats.Conn, opts *Options, nodeName string) *Server {
	if opts == nil {
		opts = &Options{}
	}
	if opts.MaxPayload <= 0 {
		opts.MaxPayload = 1024 * 1024 // 1MB default, as nats-server
	}
	// Whatever the broker accepts it has to store through nc, which refuses a message above the server's
	// limit. A PUBLISH acknowledged on a larger bound of its own could be offered for good and never stored.
	if nc != nil {
		if limit := nc.MaxPayload(); limit > 0 && limit < int64(opts.MaxPayload) {
			opts.MaxPayload = int32(limit)
		}
	}
	s := &Server{
		nrc:                nc,
		opts:               opts,
		nodeName:           nodeName,
		clients:            make(map[uint64]*client),
		quitCh:             make(chan struct{}),
		shutdownDone:       make(chan struct{}),
		willClaimStopCh:    make(chan struct{}),
		willTimers:         make(map[string]*time.Timer),
		bundleSettleBudget: mqttBundleSettleBudget,
		// Initialized here so globalAccount() never lazily writes s.gacc: the eager
		// account-manager init and the accept loop reach it concurrently.
		gacc: &Account{name: "$G"},
	}
	if opts.Logger != nil {
		s.log.Store(opts.Logger)
	}
	s.mqtt.sessmgr.sessions = make(map[string]*mqttAccountSessionManager)
	s.running.Store(true)
	return s
}

// Start begins listening for MQTT connections and initializes the account's session
// manager, retrying that initialization while JetStream is not answering yet (see
// init_retry.go) until it succeeds, fails with a refusal, or ctx ends. It returns any
// listener setup error (Fatalf in the shim only logs). A Start that returns nil has a
// running server, even if ctx ended in the same instant; a Start that returns an error has
// completed the server's shutdown lifecycle first.
func (s *Server) Start(ctx context.Context) error {
	// First, before the service identity, the listener and any goroutine: a refused
	// configuration leaves nothing to tear down. See ValidateOptions.
	if err := ValidateOptions(s.opts); err != nil {
		return err
	}
	// The startup window opens before the listener accepts anything: a CONNECT that
	// arrives before the eager initialization begins drives an attempt of its own, and
	// that attempt must observe the same cancellation. See init_retry.go.
	stopWatch := s.openStartupWindow(ctx)
	defer stopWatch()
	// Before the listener, never after it. Under auth passthrough every CONNECT is
	// judged against the account the broker's own streams ride, so a listener
	// opened first would accept connections the broker cannot yet judge -- a
	// window, not a theoretical one, since the identity request is a round trip.
	// See authz_identity.go.
	if s.dialClient != nil {
		if err := s.establishServiceIdentity(); err != nil {
			// The handlers were armed before the request; a failed Start leaves the
			// caller's connection as it was handed over.
			s.restoreServiceIdentityHandlers()
			s.closeStartupWindow()
			return fmt.Errorf("MQTT auth passthrough: %w", err)
		}
	}
	s.startMQTT()
	if s.mqtt.listenerErr != nil {
		s.restoreServiceIdentityHandlers()
		s.cancelStartup()
		return s.mqtt.listenerErr
	}
	if h := mqttTestStartupBeforeEagerHookV.Load(); h != nil {
		(*h)()
	}
	// Eagerly initialize the (single global) account session manager so every
	// replica runs the delayed-Will claim loop regardless of client traffic —
	// otherwise a surviving replica would not fire a handed-off Will until some
	// client happened to initialize the account. See will_outbox.go.
	if err := s.initializeWithRetries(ctx); err != nil {
		// Atomic startup contract: tear down the already-open listener and any
		// account-manager goroutines before returning, so a failed Start leaves
		// nothing running for direct callers (not just serveMQTT). The retry loop has
		// already cancelled startup, so a CONNECT that initializes in the meantime
		// abandons its attempt; then the WHOLE lifecycle, not the bounded Shutdown, because the caller tears
		// the NATS connection and an embedded server down next and nothing of this
		// server may still be running under them. Unbounded, like run's own shutdown
		// wait: the orchestrator's SIGKILL is the final bound.
		<-s.BeginShutdown()
		s.restoreServiceIdentityHandlers()
		return err
	}
	return nil
}

// Addr returns the bound MQTT listener address (useful when Port was 0/-1).
func (s *Server) Addr() net.Addr {
	if s.mqtt.listener == nil {
		return nil
	}
	return s.mqtt.listener.Addr()
}

// PlainAddr returns the bound plaintext MQTT listener address beside TLS, or nil when that
// listener is disabled.
func (s *Server) PlainAddr() net.Addr {
	if s.mqtt.plainListener == nil {
		return nil
	}
	return s.mqtt.plainListener.Addr()
}

// WSAddr returns the bound MQTT-over-WebSocket listener address, or nil when that listener
// is disabled.
func (s *Server) WSAddr() net.Addr {
	if s.mqtt.wsListener == nil {
		return nil
	}
	return s.mqtt.wsListener.Addr()
}

// Shutdown stops the broker and blocks up to ShutdownDrainTimeout for the
// asynchronous shutdown lifecycle to complete. It is the convenience form of
// BeginShutdown/Done: on timeout it returns while cleanup goroutines keep
// running in the background (an orchestrator SIGKILL is the ultimate bound) and
// deliberately does NOT tear dependencies down under them. Callers that require
// the strict session/Will persistence guarantee should wait on the channel
// returned by BeginShutdown (or use ShutdownContext) rather than this bounded
// form.
//
// A completed lifecycle establishes the happens-before the test harness relies
// on: everything the drained clients' readLoops and the background goroutines
// last touched (e.g. package-level tunables read once at goroutine start) is
// ordered before whatever runs after the lifecycle finishes.
func (s *Server) Shutdown() {
	done := s.BeginShutdown()
	select {
	case <-done:
	case <-time.After(ShutdownDrainTimeout):
	}
}

// BeginShutdown starts the shutdown lifecycle (idempotent) and returns a channel
// closed once every phase has completed. It marks the server not-running and
// closes the listener synchronously so the accept path refuses new CONNECTs
// immediately, then runs the phased drain in the background.
func (s *Server) BeginShutdown() <-chan struct{} {
	s.shutdownOnce.Do(func() {
		s.running.Store(false)
		// A startup still waiting for JetStream holds the manager lock the phased drain needs, and
		// quitCh closes only in the drain's last phase: end the wait here. Nothing after a finished
		// startup.
		s.cancelStartup()
		if s.mqtt.listener != nil {
			_ = s.mqtt.listener.Close()
		}
		if s.mqtt.wsListener != nil {
			_ = s.mqtt.wsListener.Close()
		}
		if s.mqtt.plainListener != nil {
			_ = s.mqtt.plainListener.Close()
		}
		go s.runShutdown()
	})
	return s.shutdownDone
}

// ShutdownContext begins shutdown and waits for full completion or ctx
// cancellation, returning ctx.Err() if the context is done first and nil on
// completion. Unlike Shutdown it lets the caller choose the bound.
func (s *Server) ShutdownContext(ctx context.Context) error {
	done := s.BeginShutdown()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runShutdown executes the phased shutdown lifecycle exactly once and closes
// shutdownDone when finished. The phase ordering is load-bearing:
//
//	Phase 1 disconnects clients and waits for their readLoop cleanup while quitCh
//	  is still open, so a draining client can persist its session (and, once
//	  Layer 2 lands, enqueue a delayed Will) through the still-live account
//	  managers.
//	Phase 2 closes the Will dispatch gate and drains both dispatch sources (fire
//	  timers and claim loops) so no publisher worker Add can race Phase 3's Wait.
//	Phase 3 waits for active publisher workers (willWorkerWG) to complete; each
//	  publish is bounded by the JSA request timeout, well under the claim lease.
//	Phase 3b closes the PUBLISH send barrier, makes the last attempts at owed work, and
//	  joins the closure-certificate writes, all while JetStream still answers.
//	Phase 4 finally stops the JSA/account infrastructure (quitCh) and the
//	  remaining background goroutines (grWG).
//	Phase 5 hands the caller's service connection back: the account managers'
//	  subscriptions on it are unsubscribed and the identity handlers restored.
//
// Phases 2 and 3 drive the Layer 2 delayed-Will outbox: both dispatch sources
// stop on the gate — the claim loops (willClaimWG) and the per-Will fire timers
// (willTimerWG, armed via scheduleWillTimer) — and publisher workers
// (willWorkerWG, admitted via admitWillWorker) drain before quitCh closes.
func (s *Server) runShutdown() {
	defer close(s.shutdownDone)
	if h := mqttTestShutdownEntryV.Load(); h != nil {
		(*h)(s)
	}

	deadline := time.Now().Add(ShutdownDrainTimeout)

	// Phase waits are UNBOUNDED so shutdownDone closes only on true completion:
	// the caller (main) tears down the backend when it closes, so a premature
	// close would reintroduce the dependency-teardown race. Only the convenience
	// Shutdown() bounds its own return; a genuinely wedged goroutine is bounded by
	// the orchestrator's process deadline (k8s SIGKILL). To keep a graceful drain
	// from actually depending on SIGKILL, the publish path honors willClaimStopCh
	// (closed in Phase 2) so a worker blocked in the subscribe barrier unblocks
	// before Phase 3 waits on it — see mqttSubsBarrier.wait.

	// Phase 1: disconnect clients and wait for readLoop cleanup while quitCh is open.
	//
	// Ordering note: the connection-setup gate is closed first, but its Wait comes
	// LAST. A setup token spans the whole of createMQTTClient, including the TLS
	// handshake, so waiting on it before draining would deadlock the drain against
	// the very socket it needs to close: a client parked in its handshake is
	// already registered (registration precedes the handshake), and closing its
	// socket is what makes the handshake return. Draining first therefore unblocks
	// setup rather than waiting on it.
	//
	// Nothing can register behind the drain snapshot: registration happens under
	// s.mu behind an isShuttingDown check, and running was set false before this
	// lifecycle started, so a setup goroutine reaching that section after the
	// snapshot closes its connection instead of registering. The final wait is
	// therefore only about not leaving setup goroutines running past shutdown.
	s.closeConnSetupGate()
	s.drainClients(deadline)
	s.clientWG.Wait()
	if h := mqttTestShutdownClientsJoinedV.Load(); h != nil {
		(*h)()
	}
	s.connSetupWG.Wait()

	// Phase 2: stop Will dispatch (claim loops + timers) and unblock the subscribe
	// barrier so in-flight publishers can finish.
	s.closeWillDispatch()
	s.willTimerWG.Wait()
	s.willClaimWG.Wait()

	// Phase 3: wait for publisher workers (and tracked control ops) to complete.
	s.willWorkerWG.Wait()
	s.dischargeParkedWillsAtShutdown()

	// Phase 3b: close the PUBLISH send barrier and join every admitted section, then make
	// one last attempt at any drain that never resolved. Both run while the JSA request
	// path still works, which is the point: a PUBLISH section's durable action is ended by
	// a JetStream write, and a section still open when quitCh closes leaves a live token
	// on the record that the next start cannot tell from a peer's. Each HOLDER performs
	// its own drain — nothing here clears a token it does not hold (issue #100).
	s.closePublishSendBarrier()
	s.finishOwedAcquireSettles()
	s.finishOwedDrains()
	// The PUBREL side of the same obligation: an action whose drain could not resolve after
	// admission closed has no timer left, and recovery cannot steal its token (round 5,
	// finding 3).
	s.finishOwedActions()
	// A final PUBREC advance may create durable materialization work. Settle it while
	// JetStream still answers, before terminal cleanup and account teardown.
	s.finishOwedIntents()
	s.finishOwedDisposals()
	// Terminal cleanups AFTER the drains: a live token blocks a terminal delete, and the
	// drains are what clear them.
	s.finishOwedTerminals()
	s.finishOwedRetainedCleanups()
	// Every closure certificate claimed so far is written before Phase 4 stops the request
	// path under it; otherwise the tokens of a connection Phase 1 closed stand for the next
	// start's resume exactly as after a crash. Last in 3b, so nothing above launches behind it.
	s.joinCloseCertWrites()
	// Every receipt batch this run wrote is settled and purged while the store still answers
	// (receipt_drive.go): last in 3b, after every holder above has decided what it could, and before
	// Phase 4 stops the request path. What it cannot settle stays until the generation's purge.
	s.settleReceiptsAtShutdown()

	// Anything still held for a service account that never came back. Reported
	// rather than published: the destination is still unestablished, and the whole
	// point of the fence is not to publish into an account nobody has identified.
	s.discardOwedImmediateWills()
	s.discardOwedDelayedWills()

	// Every atomic batch request already admitted finishes while the request path still
	// answers, and no new one starts: a requester abandoned here leaves the server holding a
	// batch it may still process after its own shutdown (batch_join.go). The background
	// writers still run, so the join comes before quitCh, not after grWG.
	s.joinAtomicBatches()

	// Phase 4: stop JSA/account infrastructure and remaining background goroutines.
	if h := mqttTestShutdownBeforeQuitV.Load(); h != nil {
		(*h)(s)
	}
	s.mu.Lock()
	quitCh := s.quitCh
	s.mu.Unlock()
	if quitCh != nil {
		select {
		case <-quitCh:
		default:
			close(quitCh)
		}
	}
	s.grWG.Wait()

	// Phase 5: hand the service connection back as it was handed over. It is the caller's
	// and may outlive this server; the account managers' subscriptions on it and the
	// identity handlers armed on it would otherwise keep the stopped server reachable and
	// keep interest alive on the per-run ephemeral consumers. After grWG.Wait no account
	// goroutine uses them.
	s.releaseServiceSubscriptions()
	s.restoreServiceIdentityHandlers()
}

// joinAtomicBatches closes atomic batch admission on every account manager's request path and
// waits for the batch requests each has admitted (batch_join.go).
func (s *Server) joinAtomicBatches() {
	s.mqtt.sessmgr.mu.RLock()
	managers := make([]*mqttAccountSessionManager, 0, len(s.mqtt.sessmgr.sessions))
	for _, as := range s.mqtt.sessmgr.sessions {
		managers = append(managers, as)
	}
	s.mqtt.sessmgr.mu.RUnlock()
	hook := mqttTestShutdownBatchJoinV.Load()
	for _, as := range managers {
		if as.jsa.mqttJSACore == nil {
			continue
		}
		b := &as.jsa.batches
		var observe func(int)
		if hook != nil {
			observe = func(n int) { (*hook)(b, n) }
		}
		b.closeAndJoin(observe)
	}
}

// releaseServiceSubscriptions unsubscribes every subscription the account managers' internal
// clients hold on the service connection (JSA replies, the retained observer, the session-record
// watch). Only those clients' own entries: anything else the caller has on the connection is
// left alone.
func (s *Server) releaseServiceSubscriptions() {
	s.mqtt.sessmgr.mu.RLock()
	managers := make([]*mqttAccountSessionManager, 0, len(s.mqtt.sessmgr.sessions))
	for _, as := range s.mqtt.sessmgr.sessions {
		managers = append(managers, as)
	}
	s.mqtt.sessmgr.mu.RUnlock()
	for _, as := range managers {
		if as.jsa.c == nil {
			continue
		}
		c := as.jsa.c
		c.mu.Lock()
		subs := c.subs
		c.subs = nil
		c.mu.Unlock()
		for _, sub := range subs {
			if ns, ok := sub.nsub.(*nats.Subscription); ok && ns != nil {
				_ = ns.Unsubscribe()
			}
		}
	}
}

// admitWillWorker reserves a publisher-worker token under the dispatch gate.
// Returns false if the gate is already closed (shutdown Phase 2 has begun), in
// which case the caller must not dispatch. On true the caller owns one
// willWorkerWG token and must call s.willWorkerWG.Done() when the worker exits.
// mqttOwedDrain is one unresolved PUBLISH-action drain, with everything needed to
// re-attempt it: the session that holds the action and the exact token identity it was
// acquired under. Nothing is re-derived at attempt time — a re-derivation would aim at
// whatever the slot says later, which is the staleness C-I refuses.
type mqttOwedDrain struct {
	sess *mqttSession
	tok  mqttSendToken
}

// admitPublishSend registers a PUBLISH send section with the shutdown barrier. It returns
// false once the barrier has closed, in which case the caller must NOT open the section:
// the message stays with JetStream and the next start re-offers it, which costs a
// redelivery where proceeding would cost an identifier.
func (s *Server) admitPublishSend() bool {
	if s == nil {
		return true // no server to coordinate with (unit fixtures)
	}
	s.publishSendMu.Lock()
	defer s.publishSendMu.Unlock()
	if s.publishSendClosed {
		return false
	}
	s.publishSendWG.Add(1)
	return true
}

// publishSendDone releases a section admitted by admitPublishSend. It must run AFTER the
// section's own end — the deferred endPublishSend — or the barrier would return while a
// drain is still in flight, which is the whole thing it exists to prevent.
func (s *Server) publishSendDone() {
	if s != nil {
		s.publishSendWG.Done()
	}
}

// closePublishSendBarrier stops new sections and returns once every admitted one has
// ended. Called while JetStream requests still work.
func (s *Server) closePublishSendBarrier() {
	s.publishSendMu.Lock()
	s.publishSendClosed = true
	s.publishSendMu.Unlock()
	s.publishSendWG.Wait()
}

// admitCloseCertWrite takes the shutdown join's token for one closure-certificate write. It
// returns false once joinCloseCertWrites has closed the gate; that write then runs unjoined,
// which is the one-attempt residual docs/CONFORMANCE.md states, narrowed to a certificate
// first claimed after Phase 3b. A nil server (unit fixtures) has nothing to join.
func (s *Server) admitCloseCertWrite() bool {
	if s == nil {
		return false
	}
	s.closeCertMu.Lock()
	defer s.closeCertMu.Unlock()
	if s.closeCertClosed {
		return false
	}
	s.closeCertWG.Add(1)
	s.closeCertInFlight++
	return true
}

// closeCertWriteDone releases a token admitCloseCertWrite returned.
func (s *Server) closeCertWriteDone() {
	s.closeCertMu.Lock()
	s.closeCertInFlight--
	s.closeCertMu.Unlock()
	s.closeCertWG.Done()
}

// joinCloseCertWrites closes the gate and returns once every admitted certificate write has
// ended. Called in Phase 3b, while JetStream requests still work, so the certificates of the
// connections Phase 1 closed are written rather than failing under Phase 4. Each write is one
// store and at most one read-back, each bounded by the request timeout.
func (s *Server) joinCloseCertWrites() {
	s.closeCertMu.Lock()
	s.closeCertClosed = true
	s.closeCertMu.Unlock()
	if h := mqttTestShutdownCertJoinV.Load(); h != nil {
		(*h)(s)
	}
	s.closeCertWG.Wait()
}

// noteOwedDrain records a drain that did not resolve, so shutdown can make one last
// attempt while JetStream is alive.
func (s *Server) noteOwedDrain(sess *mqttSession, tok mqttSendToken) {
	if s == nil || sess == nil || tok.token == _EMPTY_ || tok.slot.name.subject == _EMPTY_ {
		return
	}
	s.owedDrainsMu.Lock()
	if s.owedDrains == nil {
		s.owedDrains = make(map[string]mqttOwedDrain, 1)
	}
	s.owedDrains[tok.slot.name.subject+"|"+tok.token] = mqttOwedDrain{sess: sess, tok: tok}
	s.owedDrainsMu.Unlock()
}

// clearOwedDrain removes an obligation a later attempt discharged.
func (s *Server) clearOwedDrain(tok mqttSendToken) {
	if s == nil || tok.token == _EMPTY_ || tok.slot.name.subject == _EMPTY_ {
		return
	}
	s.owedDrainsMu.Lock()
	delete(s.owedDrains, tok.slot.name.subject+"|"+tok.token)
	s.owedDrainsMu.Unlock()
}

// finishOwedDrains makes ONE final attempt at every unresolved drain, while JetStream is
// still available. Each attempt re-reads and re-proves its own exact token, so this
// clears nothing it does not hold and nothing a peer owns.
func (s *Server) finishOwedDrains() {
	s.owedDrainsMu.Lock()
	owed := make([]mqttOwedDrain, 0, len(s.owedDrains))
	for _, o := range s.owedDrains {
		owed = append(owed, o)
	}
	s.owedDrains = nil
	s.owedDrainsMu.Unlock()
	for _, o := range owed {
		if o.sess == nil {
			continue
		}
		o.sess.drainPublishAction(nil, o.tok)
	}
}

// mqttOwedAction is one unresolved PUBREL action drain, held with the session that owns it.
// The action carries its own exact token, and the final pass drains through that holder —
// nothing here clears a token it does not hold.
type mqttOwedAction struct {
	sess *mqttSession
	act  *mqttSendAction
}

// noteOwedAction records a PUBREL action drain for the shutdown's final pass.
func (s *Server) noteOwedAction(sess *mqttSession, act *mqttSendAction) {
	if s == nil || sess == nil || act == nil || act.token == _EMPTY_ ||
		act.slot.name.subject == _EMPTY_ {
		return
	}
	s.owedActionsMu.Lock()
	if s.owedActions == nil {
		s.owedActions = make(map[string]mqttOwedAction, 1)
	}
	s.owedActions[act.slot.name.subject+"|"+act.token] = mqttOwedAction{sess: sess, act: act}
	s.owedActionsMu.Unlock()
}

// clearOwedAction removes an obligation a later attempt discharged.
func (s *Server) clearOwedAction(act *mqttSendAction) {
	if s == nil || act == nil || act.token == _EMPTY_ || act.slot.name.subject == _EMPTY_ {
		return
	}
	s.owedActionsMu.Lock()
	delete(s.owedActions, act.slot.name.subject+"|"+act.token)
	s.owedActionsMu.Unlock()
}

// finishOwedActions makes ONE final attempt at every unresolved PUBREL action drain, while
// JetStream still answers. Each attempt re-reads and re-proves its own exact token.
func (s *Server) finishOwedActions() {
	s.owedActionsMu.Lock()
	owed := make([]mqttOwedAction, 0, len(s.owedActions))
	for _, o := range s.owedActions {
		owed = append(owed, o)
	}
	s.owedActions = nil
	s.owedActionsMu.Unlock()
	for _, o := range owed {
		if o.sess == nil || o.act == nil {
			continue
		}
		o.sess.startActionDrain(nil, o.act)
	}
}

// mqttOwedTerminal is one terminal cleanup a shutdown refused to admit as a worker, with the
// identity and evidence it is bound to.
type mqttOwedTerminal struct {
	sess         *mqttSession
	pi           uint16
	ref          mqttInflightSlotRef
	acknowledged bool
}

// recordOwedTerminal records a terminal cleanup for the shutdown's final pass.
//
// Enrollment preserves an already sufficient exact instance. In particular,
// installing/adopting S during a final attempt must not replace the very T that
// attempt will compare-delete. Only an ACK upgrade creates a replacement instance.
func (s *Server) recordOwedTerminal(sess *mqttSession, pi uint16, ref mqttInflightSlotRef,
	acknowledged bool) {
	if s == nil || sess == nil || ref.name.subject == _EMPTY_ {
		return
	}
	s.owedTerminalsMu.Lock()
	if s.owedTerminals == nil {
		s.owedTerminals = make(map[string]*mqttOwedTerminal, 1)
	}
	key := fmt.Sprintf("%p|%s|%s|%d|%s|%d|%s", sess, ref.name.subject, ref.nonce, ref.acq, ref.dur, ref.sseq, ref.terminalEpoch)
	if old := s.owedTerminals[key]; old != nil {
		if !acknowledged || old.acknowledged {
			s.owedTerminalsMu.Unlock()
			return
		}
		acknowledged = acknowledged || old.acknowledged
	}
	s.owedTerminals[key] = &mqttOwedTerminal{sess: sess, pi: pi, ref: ref, acknowledged: acknowledged}
	s.owedTerminalsMu.Unlock()
}

// finishOwedTerminals makes ONE final attempt at every recorded terminal cleanup while
// JetStream still answers. Each attempt is bound to its own identity and never re-aims.
func (s *Server) finishOwedTerminals() {
	s.owedTerminalsMu.Lock()
	owed := make(map[string]*mqttOwedTerminal, len(s.owedTerminals))
	for key, o := range s.owedTerminals {
		owed[key] = o
	}
	s.owedTerminalsMu.Unlock()
	for key, o := range owed {
		if o.sess == nil || !o.sess.attemptTerminalRegisterRelease(nil, o.pi, o.ref, o.acknowledged) {
			continue
		}
		s.owedTerminalsMu.Lock()
		if s.owedTerminals[key] == o {
			delete(s.owedTerminals, key)
		}
		s.owedTerminalsMu.Unlock()
	}
}

// willDispatchOpen reports whether the shutdown gate still admits optional work, WITHOUT
// taking a worker token.
//
// It exists for work that is long-running and discardable: a worker that holds its token
// across many backend round trips keeps runShutdown waiting on willWorkerWG for as long as
// those trips take, and an unresponsive backend turns that into minutes. An obligation must
// not abandon itself that way, but availability work may — and should, because the delay it
// causes is charged to terminal drain work that cannot be abandoned.
func (s *Server) willDispatchOpen() bool {
	s.willDispatchMu.Lock()
	defer s.willDispatchMu.Unlock()
	return !s.willDispatchClosed
}

func (s *Server) admitWillWorker() bool {
	s.willDispatchMu.Lock()
	defer s.willDispatchMu.Unlock()
	if s.willDispatchClosed {
		return false
	}
	s.willWorkerWG.Add(1)
	return true
}

// scheduleWillTimer arms a delayed-Will fire timer, keyed by the Will's outbox
// subject, that shutdown can stop and drain before it waits on publisher
// workers. Returns false if the dispatch gate is already closed (shutdown Phase
// 2 has begun), in which case nothing is armed and the caller must leave the
// durable record for the claim loop or a peer.
//
// Creation, registration and the willTimerWG Add all happen under
// willDispatchMu, giving this and closeWillDispatch a single linearization
// point: shutdown either closes the gate before the timer exists, or finds it in
// willTimers. Taking an already-created *time.Timer instead would be unsound —
// time.AfterFunc arms immediately, so a zero (or already-elapsed) delay could
// fire before registration and escape the drain entirely.
//
// The callback cannot run its body until registration completes: it first blocks
// on the registered channel, which is closed only after the map insert and the
// Add. That is what makes a zero-duration timer safe without depending on
// scheduler timing. The callback then releases its own token exactly once.
//
// Returns false if a timer is already armed for the key, leaving the existing
// one in place. Outbox subjects embed a fresh WillID per Will event, so one key
// is armed at most once; rejecting rather than replacing keeps the token
// accounting trivially correct (a displaced timer has no unambiguous owner for
// its release once its map entry is gone).
//
// The custody dispatcher's tick (issue #99 WP4, outbound_custody_dispatcher.go) is
// the other user, under its own key namespace
// ("$MQTT_custody_tick.<client>.<gen>.<arm>"): the same shutdown drain covers it.
// Every arm is a fresh key, because a key stays registered until its callback
// returns and a run the tick started may need to re-arm before then; a superseded
// arm is cancelled through cancelWillTimer by its stored key, so each key is still
// armed at most once.
func (s *Server) scheduleWillTimer(key string, delay time.Duration, fire func()) bool {
	if delay < 0 {
		delay = 0
	}
	registered := make(chan struct{})

	s.willDispatchMu.Lock()
	defer s.willDispatchMu.Unlock()
	if s.willDispatchClosed {
		return false
	}
	if _, exists := s.willTimers[key]; exists {
		return false
	}
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		<-registered
		defer s.untrackWillTimer(key, t)
		fire()
	})
	s.willTimers[key] = t
	s.willTimerWG.Add(1)
	close(registered)
	return true
}

// untrackWillTimer removes a fire timer from the tracked set and releases its
// willTimerWG token exactly once. Safe to call whether the timer fired or was
// stopped by closeWillDispatch. The identity check means a callback for a
// displaced timer cannot remove the entry that replaced it.
func (s *Server) untrackWillTimer(key string, t *time.Timer) {
	s.willDispatchMu.Lock()
	cur, ok := s.willTimers[key]
	ok = ok && cur == t
	if ok {
		delete(s.willTimers, key)
	}
	s.willDispatchMu.Unlock()
	if ok {
		s.willTimerWG.Done()
	}
}

// cancelWillTimer stops and releases the fire timer for an outbox subject whose
// record is no longer pending (cancelled by a reconnect or takeover, or already
// claimed). Without this a cancelled Will's timer would survive until its
// original FireAt, which MQTT allows to be ~136 years out — reconnect churn
// would then retain timers and their captured account-manager references for the
// lifetime of the process, even though the durable records are reaped in seconds.
//
// A no-op when no timer is armed for the subject, which is the normal case on a
// peer broker: only the enqueueing broker holds the local timer.
func (s *Server) cancelWillTimer(key string) {
	s.willDispatchMu.Lock()
	t, ok := s.willTimers[key]
	s.willDispatchMu.Unlock()
	if !ok {
		return
	}
	// Same ownership rule as closeWillDispatch: only a Stop() that actually
	// prevented the callback makes us the releaser. The entry must stay in the map
	// until that is known — deleting first would strand the token when the
	// callback had already won, because its untrackWillTimer would find nothing.
	if t.Stop() {
		s.untrackWillTimer(key, t)
	}
}

// willTimerRef identifies one armed fire timer: its outbox subject and the exact
// timer object, so a later release can verify identity rather than just the key.
type willTimerRef struct {
	key string
	t   *time.Timer
}

// snapshotWillTimersWithPrefix captures the fire timers whose outbox subject
// starts with prefix — every armed Will for one client — WITHOUT stopping them.
//
// Pairs with stopWillTimers around a cancellation scan. The capture must happen
// BEFORE the scan: a successful scan only proves no record was pending while it
// ran, and that proof is already stale by the time it returns. A delayed-Will
// enqueue blocked behind the scan can land immediately after, arm its timer, and
// still hold a genuinely pending record — sweeping "everything matching the
// prefix" after the scan would stop that new timer and drop the Will back to the
// 5s scan latency this whole change exists to remove. Capturing first excludes
// anything armed during or after the scan.
func (s *Server) snapshotWillTimersWithPrefix(prefix string) []willTimerRef {
	s.willDispatchMu.Lock()
	defer s.willDispatchMu.Unlock()
	var matched []willTimerRef
	for key, t := range s.willTimers {
		if strings.HasPrefix(key, prefix) {
			matched = append(matched, willTimerRef{key, t})
		}
	}
	return matched
}

// stopWillTimers releases a previously captured set of fire timers.
//
// This is the backstop for a record the cancellation scan never returned: one
// cancelled by a peer and then reaped by a claim loop is already gone when this
// broker scans, so the scan completes having never seen the subject. Timers are
// keyed by exact subject, so without this the origin broker could not name its
// own timer and it would stay armed until FireAt — up to ~136 years out. Records
// the scan did see are already handled per-record; this is idempotent over them.
//
// Only call after a scan that conclusively completed: a transient failure may
// have left records pending, and their timers must survive.
func (s *Server) stopWillTimers(refs []willTimerRef) {
	for _, ref := range refs {
		// Same ownership rule as everywhere else: only a Stop() that actually
		// prevented the callback makes us the releaser.
		if ref.t.Stop() {
			s.untrackWillTimer(ref.key, ref.t)
		}
	}
}

// closeWillDispatch shuts the delayed-Will dispatch gate: after it returns no
// fire-timer or claim-loop dispatch can admit a new publisher worker, the claim
// loops are signaled to stop (willClaimStopCh), and every tracked fire timer is
// stopped and its token released. Called in shutdown Phase 2 before waiting on
// willTimerWG/willClaimWG.
func (s *Server) closeWillDispatch() {
	s.willDispatchMu.Lock()
	if s.willDispatchClosed {
		s.willDispatchMu.Unlock()
		return
	}
	s.willDispatchClosed = true
	close(s.willClaimStopCh)
	timers := make([]willTimerRef, 0, len(s.willTimers))
	for key, t := range s.willTimers {
		timers = append(timers, willTimerRef{key, t})
	}
	s.willDispatchMu.Unlock()

	// Stop each tracked timer. A timer we successfully Stop() will not fire, so
	// its callback will not run untrackWillTimer; release its token here. A timer
	// that already fired (Stop returns false) releases its own token from the
	// callback, so skip it. Nothing can arm behind this: the gate is closed above,
	// so scheduleWillTimer refuses.
	s.stopWillTimers(timers)
}
