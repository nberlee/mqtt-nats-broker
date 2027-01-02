// A step that overwrites or removes a register acts on the record it READ, by its subject, its exact
// sequence and the identity in its body (issue #38): a record of another identifier, another
// exchange or a later write is refused and stands. The reaping of a retired incarnation's registers
// is the destructive pass these fixtures pin.

package mqtt

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// testInflightOccupant is one planted register, as the seam returns it.
type testInflightOccupant struct {
	rec *mqttInflightRecord
	seq uint64
}

// testPlantInflight installs a deterministic load seam over a subject -> occupant map,
// and records every delete the code under test issues. Nothing here talks to JetStream:
// the contract's six outcomes are decided entirely by what a load returns, so they are
// exactly testable at this level, and a fixture that spun up a cluster would prove less
// while hiding the discrimination behind timing.
func testPlantInflight(t *testing.T, as *mqttAccountSessionManager,
	occupants map[string]testInflightOccupant, loadErr map[string]error) *[]uint64 {

	t.Helper()
	deleted := &[]uint64{}
	as.mu.Lock()
	// THE MARKER SEAM MODELS THE STORE TOO, and it has to: C-IV's evidence loader probes
	// the marker before granting any release authority, and an UNRESOLVED marker withholds
	// (arm 1) — so a harness with no marker backend would make every release Undecided,
	// which is a fixture artefact rather than a property of the code.
	//
	// ABSENT is this harness's truthful model: it plants a register and never writes a
	// marker, so there is none. A test that wants a marker present or unreadable overrides
	// this seam, exactly as it overrides the load seam above.
	if as.testInflightMarkerLoad == nil {
		as.testInflightMarkerLoad = func(string) (*StoredMsg, error) { return nil, nil }
	}
	as.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		if err := loadErr[subject]; err != nil {
			return nil, nil, err
		}
		occ, ok := occupants[subject]
		if !ok {
			return nil, nil, nil // empty subject
		}
		// The seam MODELS THE STORE: once this occupant's sequence has been deleted the
		// subject reads as empty. Without that the release's re-read loop would see the
		// same record forever — which is a fixture artefact, not a property of the code,
		// and one that hid behind a static map until the loop was added.
		for _, d := range *deleted {
			if d == occ.seq {
				return nil, nil, nil
			}
		}
		smsg := &StoredMsg{Sequence: occ.seq, Subject: subject}
		if occ.rec == nil {
			return nil, smsg, nil // present but unreadable
		}
		return occ.rec, smsg, nil
	}
	as.testInflightDelete = func(seq uint64) error {
		*deleted = append(*deleted, seq)
		return nil
	}
	as.mu.Unlock()
	return deleted
}

// testPlantUnsentMarkers models the MARKER half of the store for a planted fixture:
// `unsent` maps a register subject to the nonce its still-present unsent marker names,
// and every other subject reads ABSENT — which is what a store holds once a PUBLISH has
// left, and is deliberately NOT a proof of anything.
//
// A present marker naming the record's OWN nonce is the only proof of non-transmission a
// fixture may supply for an exchange that never transmitted (C-IV arm 4, issue #100). It is
// declared per subject AND per nonce rather than as a blanket "grant authority" switch,
// because that is the shape of the real evidence: a predecessor's marker on the same
// subject names a different exchange and licenses nothing, and a fixture whose exchange
// actually TRANSMITS has no marker to declare. Handing one to such a fixture would be
// fabricating the proof rather than supplying it.
func testPlantUnsentMarkers(as *mqttAccountSessionManager, unsent map[string]string) {
	as.mu.Lock()
	defer as.mu.Unlock()
	as.testInflightMarkerLoad = func(markerSubject string) (*StoredMsg, error) {
		reg := strings.TrimSuffix(markerSubject, "."+mqttInflightMarkerSuffix)
		nonce, ok := unsent[reg]
		if !ok {
			return nil, nil // no marker beside this register: possibly-attempted
		}
		body, err := mqttBuildInflightMarker(nonce)
		if err != nil {
			return nil, err
		}
		return &StoredMsg{Subject: markerSubject, Sequence: 1, Data: body}, nil
	}
}

// testReapEnv drives reapIncarnationRegisters deterministically: a subject enumeration
// with a watermark, a batched load, and a record of every delete issued.
//
// The enumeration and the load are separate seams ON PURPOSE. The window this pass has to
// get right is the one BETWEEN them — a register written after the enumeration took its
// watermark — and a fixture that produced both from one snapshot could not stage it.
type testReapEnv struct {
	subjects  map[string]uint64 // what the enumeration returns
	watermark uint64
	loaded    map[string]testInflightOccupant // what the batched load returns
	// mu guards deleted: the reap issues its confirmed deletes CONCURRENTLY under
	// mqttInflightReapConcurrency, so a seam that records them is called from many
	// goroutines. An unguarded append here stayed quiet under -race only because no
	// fixture had enough sequences to run two at once.
	mu      sync.Mutex
	deleted []uint64
	enumErr error
	loadErr error
}

func (e *testReapEnv) record(seq uint64) {
	e.mu.Lock()
	e.deleted = append(e.deleted, seq)
	e.mu.Unlock()
}

func (e *testReapEnv) deletions() []uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]uint64, len(e.deleted))
	copy(out, e.deleted)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (e *testReapEnv) install(t *testing.T, as *mqttAccountSessionManager) {
	t.Helper()
	as.mu.Lock()
	as.testInflightEnumerateBounded = func(string) (map[string]uint64, uint64, error) {
		if e.enumErr != nil {
			return nil, 0, e.enumErr
		}
		return e.subjects, e.watermark, nil
	}
	as.testInflightDelete = func(seq uint64) error {
		e.record(seq)
		return nil
	}
	as.mu.Unlock()
}

// TestReapIncarnationRegistersRespectsItsWatermark is the fixture M8 and M8b mutate, and
// like M7/M7b they target DIFFERENT invariants:
//
//	M8  restores blind, unbounded deletion  -> a register on a non-enumerated subject dies
//	M8b drops the watermark check           -> a register written AFTER the enumeration
//	                                           dies, which M8 cannot show because that
//	                                           register IS enumerated
//
// The second case is the one identity checking provably cannot see: the pass learns both
// the nonce and the sequence from the same load, so it holds no prior identity with which
// to call the newcomer a mismatch. Only the watermark separates them.
func TestReapIncarnationRegistersRespectsItsWatermark(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
	)
	ourSubject := mqttInflightSubject(idHash, gen, 7)
	lateSubject := mqttInflightSubject(idHash, gen, 8)

	t.Run("a register at or below the watermark is reaped", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects:  map[string]uint64{ourSubject: 1},
			watermark: 100,
			loaded: map[string]testInflightOccupant{ourSubject: {
				rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1, Nonce: mqttNewInflightNonce()}),
				seq: 90,
			}},
		}
		env.install(t, as)
		testPlantInflightLoadMulti(t, as, env)
		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err != nil {
			t.Fatalf("reap: %v", err)
		}
		if got := env.deletions(); len(got) != 1 || got[0] != 90 {
			t.Fatalf("deleted %v, want [90]", env.deletions())
		}
	})

	t.Run("a register ABOVE the watermark is spared", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects:  map[string]uint64{ourSubject: 1, lateSubject: 1},
			watermark: 100,
			loaded: map[string]testInflightOccupant{
				ourSubject: {rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41,
					QoS: 1, Nonce: mqttNewInflightNonce()}), seq: 90},
				// Written after the enumeration took its watermark: enumerated, but not
				// this pass's to destroy.
				lateSubject: {rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 8, Dur: testSharedSrcDur, Seq: 42,
					QoS: 1, Nonce: mqttNewInflightNonce()}), seq: 900},
			},
		}
		env.install(t, as)
		testPlantInflightLoadMulti(t, as, env)
		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err != nil {
			t.Fatalf("reap: %v", err)
		}
		if got := env.deletions(); len(got) != 1 || got[0] != 90 {
			t.Fatalf("deleted %v, want [90] — the register above the watermark must survive", env.deletions())
		}
	})

	t.Run("a zero watermark is not a licence to delete anything", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects:  map[string]uint64{ourSubject: 1},
			watermark: 0,
			loaded: map[string]testInflightOccupant{ourSubject: {
				rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1, Nonce: mqttNewInflightNonce()}),
				seq: 90,
			}},
		}
		env.install(t, as)
		testPlantInflightLoadMulti(t, as, env)
		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err == nil {
			t.Fatal("a zero watermark must refuse the pass, not license an unbounded one")
		}
		if got := env.deletions(); len(got) != 0 {
			t.Fatalf("deleted %v with no proven bound", env.deletions())
		}
	})

	t.Run("an unreadable occupant aborts the teardown", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects:  map[string]uint64{ourSubject: 1},
			watermark: 100,
			loaded:    map[string]testInflightOccupant{ourSubject: {rec: nil, seq: 90}},
		}
		env.install(t, as)
		testPlantInflightLoadMulti(t, as, env)
		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err == nil {
			t.Fatal("an unreadable register must abort the teardown rather than be purged blind")
		}
		if got := env.deletions(); len(got) != 0 {
			t.Fatalf("deleted %v despite an unreadable occupant", env.deletions())
		}
	})
}

// testPlantInflightLoadMulti serves the reap's batched load from the env's `loaded` map,
// which is deliberately separate from the enumeration's `subjects`: the two are different
// observations, and the window the reap must get right lies between them.
func testPlantInflightLoadMulti(t *testing.T, as *mqttAccountSessionManager, e *testReapEnv) {
	t.Helper()
	as.mu.Lock()
	as.testInflightLoadMulti = func(subjects []string) ([]*JSApiMsgGetResponse, error) {
		if e.loadErr != nil {
			return nil, e.loadErr
		}
		out := make([]*JSApiMsgGetResponse, 0, len(subjects))
		for _, subject := range subjects {
			occ, ok := e.loaded[subject]
			if !ok {
				out = append(out, &JSApiMsgGetResponse{ApiResponse: ApiResponse{
					Error: &ApiError{ErrCode: uint16(JSNoMessageFoundErr), Code: 404},
				}})
				continue
			}
			data := []byte("not json")
			if occ.rec != nil {
				b, err := json.Marshal(occ.rec)
				if err != nil {
					t.Fatalf("marshalling a planted register: %v", err)
				}
				data = b
			}
			out = append(out, &JSApiMsgGetResponse{Message: &StoredMsg{
				Subject: subject, Sequence: occ.seq, Data: data,
			}})
		}
		return out, nil
	}
	as.mu.Unlock()
}

// TestReapIncarnationRegistersResamplesAZeroWatermark covers the rule holistic review
// round 2 required: a zero watermark is RESAMPLED, not refused on the first sample.
//
// STREAM.INFO builds State before it fills State.Subjects from a separate store read, so a
// walk that started against an empty stream can legitimately be handed a non-empty subject
// map with a zero last sequence. The inbound hold walk already applies this rule; an
// earlier revision of the reap refused immediately, which turned an ordinary sampling
// artefact into a wedged teardown.
//
// Nothing is written between samples, which is what makes retrying safe, and the watermark
// never rewinds, so a later sample resolves it.
func TestReapIncarnationRegistersResamplesAZeroWatermark(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
	)
	subject := mqttInflightSubject(idHash, gen, 7)

	t.Run("a zero first sample is retried and then succeeds", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects: map[string]uint64{subject: 1},
			loaded: map[string]testInflightOccupant{subject: {
				rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1,
					Nonce: mqttNewInflightNonce()}), seq: 90,
			}},
		}
		var samples int
		as.mu.Lock()
		as.testInflightEnumerateBounded = func(string) (map[string]uint64, uint64, error) {
			samples++
			if samples == 1 {
				return env.subjects, 0, nil // the sampling artefact
			}
			return env.subjects, 100, nil
		}
		as.testInflightDelete = func(seq uint64) error {
			env.record(seq)
			return nil
		}
		as.mu.Unlock()
		testPlantInflightLoadMulti(t, as, env)

		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err != nil {
			t.Fatalf("a zero FIRST sample must be resampled, not refused: %v", err)
		}
		if samples < 2 {
			t.Errorf("took %d samples, want at least 2 — the zero was not resampled", samples)
		}
		if got := env.deletions(); len(got) != 1 || got[0] != 90 {
			t.Errorf("deleted %v, want [90]", env.deletions())
		}
	})

	t.Run("a persistently zero watermark exhausts and refuses", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{subjects: map[string]uint64{subject: 1}}
		as.mu.Lock()
		as.testInflightEnumerateBounded = func(string) (map[string]uint64, uint64, error) {
			return env.subjects, 0, nil
		}
		as.testInflightDelete = func(seq uint64) error {
			env.record(seq)
			return nil
		}
		as.mu.Unlock()
		testPlantInflightLoadMulti(t, as, env)

		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err == nil {
			t.Fatal("an unusable watermark must refuse the pass rather than license an unbounded one")
		}
		if got := env.deletions(); len(got) != 0 {
			t.Fatalf("deleted %v with no proven bound", env.deletions())
		}
	})
}

// TestReapIncarnationRegistersPipelinesUnderItsCap exercises the CONCURRENT half of the
// reap, which no other fixture reaches: with one or two sequences the delete pipeline runs
// a single goroutine, so the -race detector never sees it and the concurrency cap is
// untested.
//
// It asserts three things a serial implementation would also satisfy but a broken pipeline
// would not: every doomed sequence is deleted exactly once, in-flight deletes never exceed
// mqttInflightReapConcurrency, and the pass still reports success. Run under -race, the
// unguarded-seam bug this file previously had would surface here.
func TestReapIncarnationRegistersPipelinesUnderItsCap(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
		count  = 300 // comfortably above the cap, and above one load batch would be 1024
	)

	as := &mqttAccountSessionManager{}
	env := &testReapEnv{
		subjects:  make(map[string]uint64, count),
		watermark: 1_000_000,
		loaded:    make(map[string]testInflightOccupant, count),
	}
	for i := 1; i <= count; i++ {
		subject := mqttInflightSubject(idHash, gen, uint16(i))
		env.subjects[subject] = 1
		env.loaded[subject] = testInflightOccupant{
			rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: uint16(i), Dur: testSharedSrcDur, Seq: uint64(i), QoS: 1,
				Nonce: mqttNewInflightNonce()}),
			seq: uint64(1000 + i),
		}
	}

	var (
		mu       sync.Mutex
		inFlight int
		peak     int
	)
	as.mu.Lock()
	as.testInflightEnumerateBounded = func(string) (map[string]uint64, uint64, error) {
		return env.subjects, env.watermark, nil
	}
	as.testInflightDelete = func(seq uint64) error {
		mu.Lock()
		inFlight++
		if inFlight > peak {
			peak = inFlight
		}
		mu.Unlock()
		// Long enough that concurrent callers genuinely overlap, short enough not to
		// slow the suite.
		time.Sleep(time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		env.record(seq)
		return nil
	}
	as.mu.Unlock()
	testPlantInflightLoadMulti(t, as, env)

	if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err != nil {
		t.Fatalf("reap: %v", err)
	}
	got := env.deletions()
	if len(got) != count {
		t.Fatalf("deleted %d sequences, want %d", len(got), count)
	}
	seen := map[uint64]bool{}
	for _, seq := range got {
		if seen[seq] {
			t.Fatalf("sequence %d was deleted twice", seq)
		}
		seen[seq] = true
	}
	if peak > mqttInflightReapConcurrency {
		t.Errorf("peak concurrent deletes = %d, which exceeds the cap of %d",
			peak, mqttInflightReapConcurrency)
	}
	if peak < 2 {
		// Otherwise this fixture proves nothing about the pipeline: a serial
		// implementation would pass every assertion above.
		t.Errorf("peak concurrent deletes = %d, so the pipeline never actually ran "+
			"concurrently and this fixture does not discriminate", peak)
	}
}

// TestReapIncarnationRegistersAggregatesFailures pins the failure-aggregation half: a
// partial pass must REPORT that it was partial, because the teardown must not release the
// record while any register of unknown status remains.
func TestReapIncarnationRegistersAggregatesFailures(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
		count  = 40
	)
	as := &mqttAccountSessionManager{}
	env := &testReapEnv{
		subjects:  make(map[string]uint64, count),
		watermark: 1_000_000,
		loaded:    make(map[string]testInflightOccupant, count),
	}
	for i := 1; i <= count; i++ {
		subject := mqttInflightSubject(idHash, gen, uint16(i))
		env.subjects[subject] = 1
		env.loaded[subject] = testInflightOccupant{
			rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: uint16(i), Dur: testSharedSrcDur, Seq: uint64(i), QoS: 1,
				Nonce: mqttNewInflightNonce()}),
			seq: uint64(1000 + i),
		}
	}
	as.mu.Lock()
	as.testInflightEnumerateBounded = func(string) (map[string]uint64, uint64, error) {
		return env.subjects, env.watermark, nil
	}
	as.testInflightDelete = func(seq uint64) error {
		if seq%7 == 0 {
			return fmt.Errorf("test: delete unavailable")
		}
		env.record(seq)
		return nil
	}
	as.mu.Unlock()
	testPlantInflightLoadMulti(t, as, env)

	err := as.reapIncarnationRegisters(nil, idHash, gen, false)
	if err == nil {
		t.Fatal("a pass with failed deletions must report failure, or the teardown would " +
			"release the record while registers of unknown status remain")
	}
	// Progress is still real: the deletions that landed stay landed. Whether anything
	// re-enumerates the remainder is the CALLER's property and is NOT what this fixture
	// shows — it drives reapIncarnationRegisters directly. A record-backed teardown keeps
	// its marked record and re-drives; clear()'s no-record branch has neither record nor
	// marker, so there the survivors are the orphan sweep's alone.
	if len(env.deletions()) == 0 {
		t.Error("no deletion landed at all, so the aggregation is hiding total failure")
	}
}

// TestReapIncarnationRegistersTargetsTheLoadedSequence pins the EXACT-TARGET invariant of
// row 8i, which plan revision 6 assigned to M9 and which an earlier revision of these tests
// silently dropped — the identifier M9 was reused for the concurrency cap instead. Review
// caught the substitution.
//
// The window: a register is enumerated, loaded at S, and REPLACED at S2 before the delete
// is issued. Deleting the exact loaded sequence removes nothing (S is vacated), so the
// replacement survives for the next pass. An implementation that instead deleted a
// "current" target — re-reading the subject, or purging it — would destroy the replacement,
// which belongs to whoever wrote it.
//
// The fixture stages that by making the delete seam observe the sequence it is handed while
// the load has already reported S.
func TestReapIncarnationRegistersTargetsTheLoadedSequence(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
	)
	subject := mqttInflightSubject(idHash, gen, 7)

	as := &mqttAccountSessionManager{}
	env := &testReapEnv{
		subjects:  map[string]uint64{subject: 1},
		watermark: 1_000_000,
		loaded: map[string]testInflightOccupant{subject: {
			rec: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1,
				Nonce: mqttNewInflightNonce()}),
			seq: 100, // S, what the load reports
		}},
	}
	env.install(t, as)
	testPlantInflightLoadMulti(t, as, env)
	// A single-record re-read of the same subject reports the REPLACEMENT at S2. Only an
	// implementation that addresses a moving target consults it, which is what makes this
	// fixture discriminate rather than merely pass.
	as.mu.Lock()
	as.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
		return freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: testSharedSrcDur, Seq: 41, QoS: 1,
			Nonce: mqttNewInflightNonce()}), &StoredMsg{Sequence: 200, Subject: subject}, nil
	}
	as.mu.Unlock()

	if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err != nil {
		t.Fatalf("reap: %v", err)
	}
	got := env.deletions()
	if len(got) != 1 {
		t.Fatalf("issued %d deletes, want exactly 1: %v", len(got), got)
	}
	// The ONLY acceptable target is the sequence the load returned. A "current target"
	// implementation would have re-read and deleted 200 instead, destroying a replacement
	// it never proved anything about.
	if got[0] != 100 {
		t.Errorf("deleted sequence %d, want the LOADED sequence 100 — a destructive pass may "+
			"only target what it read and classified, never a moving target", got[0])
	}
}

// TestInflightDestructivePathsBindPIToSubject pins the rule holistic review round 4 found
// missing from BOTH destructive paths: a record whose body names a different packet
// identifier than the subject it was addressed by is UNREADABLE, not deletable.
//
// Recovery already refuses such a record. A destructive path may not be more permissive
// than the reader — being so is how it removes evidence for an identifier the client is
// still holding, on a record the rest of the tree declines to interpret.
func TestInflightDestructivePathsBindPIToSubject(t *testing.T) {
	t.Parallel()
	const (
		idHash = "abcdefgh"
		gen    = "gggggggggggggggggggggg"
		ourSeq = uint64(41)
	)
	ourDur := testSharedSrcDur
	subject := mqttInflightSubject(idHash, gen, 7)
	// Body says PI 9; the subject says 7. (Dur, Seq) match, so a check on those alone
	// would delete it.
	inconsistent := freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 9, Dur: ourDur, Seq: ourSeq, QoS: 1,
		Nonce: mqttNewInflightNonce()})

	t.Run("the teardown reap refuses it and aborts", func(t *testing.T) {
		t.Parallel()
		as := &mqttAccountSessionManager{}
		env := &testReapEnv{
			subjects:  map[string]uint64{subject: 1},
			watermark: 1_000_000,
			loaded:    map[string]testInflightOccupant{subject: {rec: inconsistent, seq: 100}},
		}
		env.install(t, as)
		testPlantInflightLoadMulti(t, as, env)
		if err := as.reapIncarnationRegisters(nil, idHash, gen, false); err == nil {
			t.Fatal("the reap must abort on a body/subject mismatch rather than delete it")
		}
		if got := env.deletions(); len(got) != 0 {
			t.Fatalf("deleted %v: an inconsistent record must not be destroyed", got)
		}
	})
}

// TestStoreInflightRegisterRefusesAMismatchedOccupant reaches the THIRD destructive path —
// the store's ambiguous-resolution switch — which holistic review round 5 found lacked the
// PI-to-subject binding that rounds 4 required of the other two.
//
// Every branch of that switch either replaces or deletes on the strength of the body it has
// just read: it reaps a `Cancelled` record, reaps one whose named source is provably
// complete, or takes the slot over from a same-source writer. Recovery classifies a record
// whose body PI disagrees with its subject as UNREADABLE and reserves the identifier; this
// path could erase it and then transmit under that identifier, which is how a corrupted
// record becomes an identifier reused while the client may still hold it.
//
// Staged with the real environment rather than seams, because the point is that the
// PRODUCTION path refuses: a mismatched occupant is planted on the subject the allocation
// will address, and the store must refuse the identifier and leave the record alone.
func TestStoreInflightRegisterRefusesAMismatchedOccupant(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-pi-mismatch")
	dur := e.sharedDur(t)

	// Occupy identifier 42's subject with a record whose BODY names 43. It is otherwise
	// perfectly valid — and `Cancelled`, so without the binding the switch would happily
	// reap it as "never transmitted" and hand out 42.
	e.sess.mu.Lock()
	e.sess.last_pi = 41
	e.sess.mu.Unlock()
	mismatched := freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 43, Dur: dur, Seq: 999, QoS: 1,
		// issue #90: a cancellation carries its written provenance; this one is an occupant CAS.
		Nonce: mqttNewInflightNonce(), Cancelled: true, CancelOrigin: mqttCancelOriginOccupant})
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, 42)
	if _, err := e.asm.jsa.storeInflightCAS(subject, 0, mismatched); err != nil {
		t.Fatalf("seed a mismatched register: %v", err)
	}

	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(dur, testInflightAckSubject(dur, 500, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi != 42 || !isNew {
		t.Fatalf("expected the allocation to land on 42, got pi=%d isNew=%v", pi, isNew)
	}

	if e.sess.testStoreRegister(e.c, pi, 1, dur, 500, e.nonceOf(pi)) {
		t.Fatal("an identifier occupied by a record whose body names a DIFFERENT identifier " +
			"must be refused: the record is unreadable by recovery's own rule, and reaping it " +
			"here would free this identifier on evidence about another one")
	}
	// And the record must survive: it could be a live delivery's identity under the
	// identifier its body actually names.
	rec, _ := e.loadRegister(t, 42)
	if rec == nil || rec.Nonce != mismatched.Nonce {
		t.Fatalf("the mismatched register was destroyed (%+v)", rec)
	}
}

// ---------------------------------------------------------------------------
// The issue #40 necessity result, as a shippable reproducer
// ---------------------------------------------------------------------------

// TestInflightLiveOwnerContentionNeedsAnOwnershipPredicate is the artifact plan stopping
// rule 5 requires before issue #38 may route its residual contention to issue #40: a **passing**
// reproducer that positively asserts the open precondition, rather than a failing test that
// cannot ship.
//
// # Why the first version of this test did not count
//
// It labelled a synthetic record as a live peer's and asserted that issue #38's guards accepted
// it. Review rejected that, correctly: it built no peer, no ownership transition and no
// active exchange, so every assertion passed for an ordinary uncontended record too. It
// proved that matching fields satisfy the guards, which is not the precondition — and it
// completed in 0.00s, which was the tell.
//
// # What this builds instead
//
// TWO REAL BROKERS over one JetStream, and a genuine ownership move:
//
//	A provisions a session, starts a delivery, and persists its in-flight register.
//	B claims the teardown of that generation, so DURABLE OWNERSHIP HAS MOVED to B.
//	A is never told, and stays resident on that generation with the register live.
//
// Then it asserts, positively, that **both actors present identical naming evidence over the
// same register**: A's own authority matches it, and B — now the durable owner — enumerates
// it with an entitlement watermark that covers it. Neither side is distinguishable from a
// legitimate operation by anything issue #38 added, because the two actors do not disagree about
// identity. They disagree about who owns the session, and no amount of naming answers that.
//
// That is the necessity result: what is needed is an ownership predicate, which is issue #40's —
// a resident session object can run register recovery against a generation whose durable
// ownership has moved, because a resident object never reads the retirement watermark that
// the record-restoring CONNECT path does (createOrRestoreSessionWithin, sess_manager.go).
func TestInflightLiveOwnerContentionNeedsAnOwnershipPredicate(t *testing.T) {
	a, b := testNewTeardownEnv(t)
	const cid = "f036-contention"

	// ---- Actor A: a live session with a real started delivery -------------------
	sessA := testProvisionSession(t, a, cid)
	dur := testSharedSrcDur

	sessA.mu.Lock()
	sessA.last_pi = 6
	pi, isNew := sessA.trackPublish(dur, testInflightAckSubject(dur, 500, 1), mqttOfferOrigin{})
	var nonce string
	if ack := sessA.pendingPublish[pi]; ack != nil {
		nonce = ack.regNonce
	}
	sessA.mu.Unlock()
	if !isNew || pi == 0 || nonce == _EMPTY_ {
		t.Fatalf("the allocation must be new and carry a nonce: pi=%d isNew=%v nonce=%q", pi, isNew, nonce)
	}
	testOpenStoreCustody(t, sessA, pi)
	if !sessA.testStoreRegister(a.asm.jsa.c, pi, 1, dur, 500, nonce) {
		t.Fatal("A's register must persist: without it there is no contended object")
	}
	subject := mqttInflightSubject(sessA.idHash, sessA.gen, pi)
	gen, idHash := sessA.gen, sessA.idHash

	rec, smsg, err := a.asm.loadInflightRecord(subject)
	if err != nil || rec == nil || smsg == nil {
		t.Fatalf("A's register must be readable: rec=%v smsg=%v err=%v", rec, smsg, err)
	}
	if rec.Nonce != nonce {
		t.Fatalf("the register on %q is not A's: nonce %q want %q", subject, rec.Nonce, nonce)
	}

	// ---- The ownership move: B claims the teardown of A's generation ------------
	sessB, _, err := b.asm.createOrRestoreSession(cid, b.s.getOpts())
	if err != nil {
		t.Fatalf("B restoring the session: %v", err)
	}
	cur, curSeq := testLoadSessRecord(t, b, idHash)
	if cur == nil {
		t.Fatal("the session record must exist for B to claim its teardown")
	}
	tok, ok := sessB.tryBeginRecordTx()
	if !ok {
		t.Fatal("B must be able to open a record transaction")
	}
	_, _, outcome, cerr := testClaimTeardown(t, sessB, tok, cur, curSeq, cur.WID)
	if terr := sessB.endRecordTx(tok); terr != nil {
		t.Fatalf("B releasing its record transaction: %v", terr)
	}
	if outcome != mqttTeardownClaimWon {
		t.Fatalf("B must win the teardown claim to move ownership: outcome=%v err=%v", outcome, cerr)
	}

	// A IS NEVER TOLD. Still resident on that generation, register still live.
	if sessA.gen != gen {
		t.Fatalf("A's generation changed to %q: the contended state requires it to keep %q", sessA.gen, gen)
	}
	rec2, smsg2, err := a.asm.loadInflightRecord(subject)
	if err != nil || rec2 == nil || rec2.Nonce != nonce {
		t.Fatalf("A's register did not survive the ownership move, so nothing is contended: "+
			"rec=%v err=%v", rec2, err)
	}

	// ---- The precondition, asserted positively ----------------------------------
	//
	// 1. A's own authority still matches the register exactly, so every check issue #38 added
	//    passes on A's side: nothing stops A from continuing to use it.
	if !mqttInflightRecordMatchesSubject(rec2, subject) {
		t.Error("the PI-to-subject binding rejects A's own register: not the contended shape")
	}
	if !mqttInflightRecordIdentityOK(rec2) {
		t.Error("A's own register is unreadable: not the contended shape")
	}
	if rec2.Dur != dur || rec2.Seq != 500 {
		t.Errorf("A's authority (%s/%d) does not match its register (%s/%d)",
			dur, 500, rec2.Dur, rec2.Seq)
	}

	// 2. And B, now the durable owner, enumerates that same register with an entitlement
	//    watermark that COVERS it — so B's cleanup would match it by identical evidence.
	subjects, watermark, werr := b.asm.enumerateInflightSubjectsBounded(mqttInflightWalkFilter(idHash, gen))
	if werr != nil {
		t.Fatalf("B enumerating A's registers: %v", werr)
	}
	if _, seen := subjects[subject]; !seen {
		t.Fatalf("B's enumeration did not reach %q, so B is not a competitor for it", subject)
	}
	if watermark < smsg2.Sequence {
		t.Fatalf("B's watermark %d does not cover A's register at %d, so B is not entitled and "+
			"this is not the contended shape", watermark, smsg2.Sequence)
	}

	// 3. THE RESULT: two reachable actors, identical naming evidence over one register, one
	//    still live, and nothing in identity or entitlement separating them. Every guard
	//    issue #38 added is satisfied on BOTH sides, which is why naming cannot resolve this and
	//    an ownership predicate — issue #40's — is what is required.
	//
	//    If a future change makes any assertion above fail, this residual has been closed by
	//    something other than issue #40 and the routing must be re-derived.
	t.Logf("contended: register %q at sequence %d is durably owned by B and still live on A "+
		"(generation %q); B's entitlement watermark is %d", subject, smsg2.Sequence, gen, watermark)
}

// ---------------------------------------------------------------------------
// The read-after-CAS reconciliation family
// ---------------------------------------------------------------------------

// Holistic review round 6 found the PI-to-subject binding missing from a fourth shape, and
// the invariant I had written down was wrong rather than merely under-applied. Rounds 4 and
// 5 audited DELETE sites: "no other delete site reads a body it classifies." The
// reconciliation paths delete nothing — they CAS-REPLACE, at the sequence they just read —
// and a replace is destructive by the same route. It turns a record recovery calls
// unreadable, whose identifier is therefore RESERVED, into a valid tombstone for the
// subject's own identifier, which a later resume reads as freeable.
//
// So the invariant is: every destructive path — delete OR overwrite — that reads a body
// binds it to its subject. These four fixtures are the family, one per site.
//
// Each has to make the FIRST CAS fail, because the reconciliation read only happens after a
// rejection. Two of them do it with a stale expected sequence and one with a create-only
// expectation against an occupied subject, which is the shape each caller really uses.

// testPlantMismatchedRegister occupies pi's subject with a record that is valid in every
// respect EXCEPT that its body names a different identifier, and returns the sequence it
// landed on. cancelled is what selects between a reconciliation arm that overwrites and one that
// reads it as already resolved.
func testPlantMismatchedRegister(t *testing.T, e *testInflightEnv, pi uint16, dur string,
	sseq uint64, nonce string, cancelled bool) (string, uint64) {

	t.Helper()
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	plant := freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish,
		PI: pi + 1, Dur: dur, Seq: sseq, QoS: 1, Nonce: nonce,
		Claim: e.sess.regClaim, Cancelled: cancelled,
	})
	if cancelled {
		plant.CancelOrigin = mqttCancelOriginOccupant // issue #90: a cancellation carries its provenance
	}
	seq, err := e.asm.jsa.storeInflightCAS(subject, 0, plant)
	if err != nil {
		t.Fatalf("plant a mismatched register on %q: %v", subject, err)
	}
	return subject, seq
}

// testRequireUntouchedPlant asserts the planted record is still exactly what was planted:
// same nonce, and still naming the identifier the subject does NOT. Both halves matter — a
// bare nonce check would pass against a tombstone rewritten in place, which is precisely the
// overwrite these tests forbid.
func testRequireUntouchedPlant(t *testing.T, e *testInflightEnv, subject, nonce string, wantPI uint16) {
	t.Helper()
	rec, smsg, err := e.asm.jsa.loadInflightRecord(subject)
	if err != nil {
		t.Fatalf("re-read %q: %v", subject, err)
	}
	if smsg == nil || rec == nil {
		t.Fatalf("the mismatched record on %q was destroyed", subject)
	}
	if rec.Nonce != nonce || rec.PI != wantPI {
		t.Fatalf("the record on %q was rewritten to %+v: recovery reserves this identifier and "+
			"keeps the record, so a reconciliation may refuse but never replace", subject, rec)
	}
}

// TestMarkInflightRegisterCancelledRefusesAMismatchedOccupant covers site 2.
//
// A cancellation tombstone is one of two facts that let a resume FREE an identifier rather
// than reserve it — the other is an unsent marker over a non-reofferable source (issue #104),
// which this test does not exercise. What it pins is the tombstone route, and that
// hold it, so writing one over a mismatched body is the most direct form of this defect:
// it frees this subject's identifier on evidence about another one. An error rather than the
// site's own "our register is gone" nil, because both callers answer an error by recording
// the nonce verdict on the session record — the same fact, on a rung this write cannot
// corrupt.
func TestMarkInflightRegisterCancelledRefusesAMismatchedOccupant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		cancelled bool
	}{
		{"the arm that would OVERWRITE it", false},
		{"the arm that would read it as ALREADY cancelled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "client-cancel-"+strconv.FormatBool(tc.cancelled))
			dur := e.sharedDur(t)
			nonce := mqttNewInflightNonce()
			subject, seq := testPlantMismatchedRegister(t, e, 42, dur, 500, nonce, tc.cancelled)

			if _, err := e.sess.markInflightRegisterCancelled(e.c, 42, dur, 500, seq+7, nonce, mqttTestLicence(e.sess, nil)); err == nil {
				t.Error("the cancellation was reported durable against a record naming a different " +
					"identifier: a later resume will read this identifier as never transmitted " +
					"and hand it to a new delivery")
			}
			testRequireUntouchedPlant(t, e, subject, nonce, 43)
		})
	}
}

// TestMarkInflightRegisterCancelledPendingRefusesAMismatchedOccupant covers site 3, the one
// round 6 named.
//
// This is the same tombstone for an allocation whose own store is still in flight, so it has
// no sequence to expect and writes CREATE-ONLY — which is why any occupant at all fails the
// first CAS and every call reaches the reconciliation read. It also has the sharpest
// consequence: tombstoneCancellationsOnStream answers success by FORGETTING the in-memory
// nonce verdict, so a mismatched body read as resolution discards the last remaining record
// that this delivery was never transmitted.
func TestMarkInflightRegisterCancelledPendingRefusesAMismatchedOccupant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		cancelled bool
	}{
		{"the arm that would OVERWRITE it", false},
		{"the arm that would read it as ALREADY cancelled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "client-pending-"+strconv.FormatBool(tc.cancelled))
			dur := e.sharedDur(t)
			nonce := mqttNewInflightNonce()
			subject, _ := testPlantMismatchedRegister(t, e, 42, dur, 500, nonce, tc.cancelled)

			rc := mqttRegCancellation{pi: 42, nonce: nonce, durable: dur, sseq: 500, reply: testInflightAckSubject(dur, 500, 1)}
			if err := e.sess.markInflightRegisterCancelledPending(e.c, rc, mqttTestLicence(e.sess, nil)); err == nil {
				t.Error("the pending cancellation was reported marked against a record naming a " +
					"different identifier, so its caller will forget the nonce verdict and no " +
					"durable evidence of 'never transmitted' will remain anywhere")
			}
			testRequireUntouchedPlant(t, e, subject, nonce, 43)
		})
	}
}

// TestMarkInflightRegisterCancelledRefusesAnUnreadableOccupant is holistic round 7's
// finding, and it is the OTHER half of the same omission the mismatch guard closed.
//
// `loadInflightRecord` has four outcomes and the second is `(nil, smsg, nil)`: a record is
// PRESENT but unreadable — malformed JSON, or readable JSON failing
// `mqttInflightRecordIdentityOK`. That is a definite fact about the record, not an
// indeterminate read, and it is not an absence.
//
// The site's `default` arm concluded "our register is gone" and returned success for it.
// For a FOREIGN readable record that conclusion is sound: something else demonstrably
// occupies the subject. For an unreadable one it is a positive claim drawn from a read that
// failed — and reporting success makes `voidRegistersOnStream` forget the nonce verdict and
// go on to destroy the consumer, so nothing anywhere records that this delivery was never
// transmitted while the record still occupies the identifier.
//
// The release and the store already fail closed on exactly this outcome, which is what
// makes the omission a gap in a rule rather than a design choice: I split the MISMATCHED
// record off into its own arm at round 6 and left the unreadable one behind.
func TestMarkInflightRegisterCancelledRefusesAnUnreadableOccupant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		body func() ([]byte, int)
	}{
		{
			// Valid JSON, no usable identity: PI 0 fails mqttInflightRecordIdentityOK.
			// The same shape TestMQTTInflightRecoveryReservesUnreadableRegister plants.
			name: "valid JSON with no usable identity",
			body: func() ([]byte, int) { return buildInflightRecord(0, &mqttInflightRecord{State: mqttInflightPublish}) },
		},
		{
			// Not JSON at all, so the unmarshal itself fails. Built by hand rather than
			// through buildInflightRecord, which can only emit a well-formed record.
			name: "a body that is not JSON",
			body: func() ([]byte, int) {
				hdr := hdrLine + JSExpectedLastSubjSeq + ":0" + CR_LF + CR_LF
				return []byte(hdr + "not a register at all"), len(hdr)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "client-unreadable-cancel")
			dur := e.sharedDur(t)
			nonce := mqttNewInflightNonce()
			subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, 42)

			msg, hdrLen := tc.body()
			resp, err := e.asm.jsa.storeMsg(subject, hdrLen, msg)
			if err != nil {
				t.Fatalf("seed an unreadable register: %v", err)
			}

			// A stale expected sequence, so the first CAS is rejected and the
			// reconciliation read runs and finds the unreadable occupant.
			if _, merr := e.sess.markInflightRegisterCancelled(e.c, 42, dur, 500, resp.Sequence+7, nonce, mqttTestLicence(e.sess, nil)); merr == nil {
				t.Error("the cancellation was reported durable against an UNREADABLE record: its " +
					"caller will now forget the nonce verdict and destroy the consumer, leaving " +
					"nothing anywhere that says this delivery was never transmitted")
			}
			// And the record must survive: an unreadable record still reserves its
			// identifier, and overwriting it would free that identifier.
			cur, smsg, lerr := e.asm.jsa.loadInflightRecord(subject)
			if lerr != nil {
				t.Fatalf("re-read %q: %v", subject, lerr)
			}
			if smsg == nil {
				t.Fatal("the unreadable record was destroyed")
			}
			if cur != nil {
				t.Fatalf("the unreadable record was REWRITTEN into a readable one (%+v)", cur)
			}
		})
	}

	// The caller-level half, because the cost of the defect is the caller's: an error must
	// leave the nonce verdict standing, which is the rung that survives when neither
	// register-stream rung can be proven.
	//
	// Staging note, and it is the point of this subtest rather than a detail. The FIRST
	// version planted the unreadable record at the very sequence the caller expects, and
	// nothing was refused: the CAS at that exact sequence SUCCEEDS, rewriting the record in
	// place with a truthful tombstone for the identifier the caller already knows is its
	// own. That is not the defect and it is arguably the better outcome. The refusal is
	// reached only when the register has MOVED — a peer rewrote it — and what now occupies
	// the subject cannot be read. So the plant is at a later sequence than the caller's,
	// and the fixture asserting a refusal is what tells the two situations apart.
	t.Run("its caller keeps the nonce verdict", func(t *testing.T) {
		e := testNewInflightEnv(t, "client-unreadable-void")
		dur := e.sharedDur(t)
		nonce := mqttNewInflightNonce()
		subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, 42)

		// The register as this caller knows it: its own confirmed store, at ownSeq.
		ownSeq, err := e.asm.jsa.storeInflightCAS(subject, 0, freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish,
			PI: 42, Dur: dur, Seq: 500, QoS: 1, Nonce: nonce,
		}))
		if err != nil {
			t.Fatalf("seed this caller's own register: %v", err)
		}
		// And what actually occupies the subject now: a MOVED record that cannot be read.
		msg, hdrLen := buildInflightRecord(ownSeq, &mqttInflightRecord{State: mqttInflightPublish})
		if _, err := e.asm.jsa.storeMsg(subject, hdrLen, msg); err != nil {
			t.Fatalf("seed an unreadable register over it: %v", err)
		}

		// The confirmed delete must FAIL, or voidRegistersOnStream never reaches the
		// tombstone rung at all. A refused delete is the real shape: one storage domain,
		// so the delete and the tombstone usually fail together.
		e.asm.mu.Lock()
		e.asm.testInflightDelete = func(uint64) error { return fmt.Errorf("delete refused") }
		e.asm.mu.Unlock()

		voided := []mqttVoidedReg{{seq: ownSeq, nonce: nonce, pi: 42, dur: dur, sseq: 500}}
		if !e.sess.voidRegistersOnStream(e.c, voided, mqttTestLicence(e.sess, nil)) {
			t.Error("voidRegistersOnStream reported every register proven, though neither its " +
				"delete nor its tombstone could land")
		}
		e.sess.mu.Lock()
		_, kept := e.sess.voidedRegNonces[nonce]
		e.sess.mu.Unlock()
		if !kept {
			t.Fatal("the nonce verdict was not recorded: with the delete refused and the tombstone " +
				"refused, this is the only remaining rung that can tell a later resume the " +
				"delivery was never transmitted")
		}
	})
}
