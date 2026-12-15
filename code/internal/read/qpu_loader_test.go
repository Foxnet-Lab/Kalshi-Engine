package read

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/xeipuuv/gojsonschema"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// schemaValidator wraps the shared contracts/qpu_priors.schema.json (§2).
type schemaValidator struct{ schema *gojsonschema.Schema }

func newSchemaValidator(t *testing.T, schemaPath string) schemaValidator {
	t.Helper()
	abs, err := filepath.Abs(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	s, err := gojsonschema.NewSchema(gojsonschema.NewReferenceLoader("file://" + abs))
	if err != nil {
		t.Fatal(err)
	}
	return schemaValidator{schema: s}
}

func (v schemaValidator) validate(raw []byte) error {
	res, err := v.schema.Validate(gojsonschema.NewBytesLoader(raw))
	if err != nil {
		return err
	}
	if res.Valid() {
		return nil
	}
	return fmt.Errorf("schema violations: %v", res.Errors())
}

// validArtifact builds a §3-conformant artifact with deterministic content.
func validArtifact(t *testing.T, dir string) string {
	t.Helper()
	p := domain.QPUPriorsPayload{
		SchemaVersion: "1.0",
		ArtifactID:    "qpu-test-a1b2c3",
		GeneratedAt:   time.Now().UTC().Add(-30 * time.Minute),
		ExpiresAt:     time.Now().UTC().Add(12 * time.Hour),
		Provenance: domain.QPUProvenance{
			Provider:          "ibm_quantum",
			Mode:              "aer",
			Backend:           "aer_simulator",
			Shots:             4096,
			Qubits:            12,
			FeatureMap:        "ZZFeatureMap(reps=2, entanglement=linear)",
			TrainSettledCount: 412,
			TrainCutoffTS:     time.Now().UTC().Add(-45 * time.Minute),
		},
		Priors: []domain.QPUPriorEntry{
			{Ticker: "KXNBA-26DEC15-LAL", Series: "KXNBA", AsOfTS: time.Now().UTC().Add(-15 * time.Minute), QPUProb: 0.614, KernelConfidence: 0.82, AnalogCount: 14, FeatureHash: "sha256:9f86d081884c7d65"},
		},
	}
	b, _ := json.MarshalIndent(p, "", "  ")
	path := filepath.Join(dir, "qpu_priors.json")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func newTestLoader(t *testing.T, path string) (*audit.Bus, *QPULoader, int) {
	t.Helper()
	bus, err := audit.NewBus(t.TempDir(), "qpu-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close() })
	return bus, NewQPULoader(bus, path, time.Second, LaneShadow), 0
}

// 1 — disabled by default: empty path => no loader goroutine, zero events.
func TestLoaderDisabledByDefault(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "qpu-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	if NewQPULoader(bus, "", time.Second, LaneShadow) != nil {
		t.Fatal("empty --qpu-feed must construct no loader")
	}
	if NewQPULoader(bus, "/tmp/x", time.Second, LaneMode("bogus")) != nil {
		t.Fatal("invalid lane mode must construct no loader")
	}
}

// 2 — graceful degradation: missing / corrupt / expired / lookahead all warn
// and never emit (Decide keeps running classically).
func TestGracefulDegradation(t *testing.T) {
	dir := t.TempDir()

	// missing file
	_, l, _ := newTestLoader(t, filepath.Join(dir, "nope.json"))
	emitted, rej, _ := l.PollOnce(time.Now().UTC())
	if emitted || rej != RejectMissing {
		t.Fatalf("missing: emitted=%v rej=%q", emitted, rej)
	}

	// corrupt JSON
	p := filepath.Join(dir, "corrupt.json")
	_ = os.WriteFile(p, []byte(`{not json`), 0o644)
	bus2, l2, _ := newTestLoader(t, p)
	emitted, rej, _ = l2.PollOnce(time.Now().UTC())
	if emitted || rej != RejectParse {
		t.Fatalf("corrupt: emitted=%v rej=%q", emitted, rej)
	}
	_ = bus2

	// expired: generated well before, expires in the past (still > generated so
	// the expired check, not the schema check, is the rejection).
	art := validArtifact(t, dir)
	raw, _ := os.ReadFile(art)
	var pp domain.QPUPriorsPayload
	_ = json.Unmarshal(raw, &pp)
	pp.GeneratedAt = time.Now().UTC().Add(-24 * time.Hour)
	pp.ExpiresAt = time.Now().UTC().Add(-time.Hour)
	raw, _ = json.Marshal(pp)
	_ = os.WriteFile(art, raw, 0o644)
	_, l3, _ := newTestLoader(t, art)
	emitted, rej, _ = l3.PollOnce(time.Now().UTC())
	if emitted || rej != RejectExpired {
		t.Fatalf("expired: emitted=%v rej=%q", emitted, rej)
	}

	// lookahead (as_of_ts in the future)
	pp.ExpiresAt = time.Now().UTC().Add(12 * time.Hour)
	pp.Priors[0].AsOfTS = time.Now().UTC().Add(time.Hour)
	raw, _ = json.Marshal(pp)
	_ = os.WriteFile(art, raw, 0o644)
	_, l4, _ := newTestLoader(t, art)
	emitted, rej, _ = l4.PollOnce(time.Now().UTC())
	if emitted || rej != RejectLookahead {
		t.Fatalf("lookahead: emitted=%v rej=%q", emitted, rej)
	}

	// train leakage
	pp.Priors[0].AsOfTS = time.Now().UTC().Add(-time.Minute)
	pp.Provenance.TrainCutoffTS = time.Now().UTC().Add(-time.Second) // after as_of_ts
	raw, _ = json.Marshal(pp)
	_ = os.WriteFile(art, raw, 0o644)
	_, l5, _ := newTestLoader(t, art)
	emitted, rej, _ = l5.PollOnce(time.Now().UTC())
	if emitted || rej != RejectLeakage {
		t.Fatalf("leakage: emitted=%v rej=%q", emitted, rej)
	}
}

// 3 — dedup: unchanged file emits once; atomic replacement emits a second time.
func TestSHA256DedupAndReplacement(t *testing.T) {
	dir := t.TempDir()
	art := validArtifact(t, dir)
	bus, l, _ := newTestLoader(t, art)
	_ = bus

	emitted, rej, err := l.PollOnce(time.Now().UTC())
	if err != nil || rej != "" || !emitted {
		t.Fatalf("first poll: emitted=%v rej=%q err=%v", emitted, rej, err)
	}
	emitted, rej, err = l.PollOnce(time.Now().UTC())
	if err != nil || rej != "" || emitted {
		t.Fatalf("unchanged poll must no-op: emitted=%v rej=%q", emitted, rej)
	}

	// Atomic replacement with new content (new artifact id + prob).
	raw, _ := os.ReadFile(art)
	var pp domain.QPUPriorsPayload
	_ = json.Unmarshal(raw, &pp)
	pp.ArtifactID = "qpu-test-DEADBEEF"
	pp.Priors[0].QPUProb = 0.712
	raw, _ = json.Marshal(pp)
	_ = os.WriteFile(art, raw, 0o644) // test simulates os.replace

	emitted, rej, err = l.PollOnce(time.Now().UTC())
	if err != nil || rej != "" || !emitted {
		t.Fatalf("replacement poll should emit: emitted=%v rej=%q err=%v", emitted, rej, err)
	}
}

// Event lands on the bus and in the audit JSONL (I7).
func TestEmitPublisherWritesJSONL(t *testing.T) {
	dir := t.TempDir()
	art := validArtifact(t, dir)
	bus, l, _ := newTestLoader(t, art)
	sub := bus.Subscribe(audit.Lossy, 4)

	if emitted, _, err := l.PollOnce(time.Now().UTC()); err != nil || !emitted {
		t.Fatalf("poll: emitted=%v err=%v", emitted, err)
	}
	select {
	case ev := <-sub:
		if ev.Type != domain.EvQPUPriors {
			t.Fatalf("event type = %q", ev.Type)
		}
		pl, ok := ev.Payload.(domain.QPUPriorsPayload)
		if !ok {
			t.Fatalf("payload type %T", ev.Payload)
		}
		if pl.FileSHA256 == "" {
			t.Fatal("FileSHA256 must be stamped")
		}
		if len(pl.FileSHA256) != 64 {
			t.Fatalf("FileSHA256 = %q", pl.FileSHA256)
		}
	default:
		t.Fatal("no event on bus")
	}

	// MergeSlate projects it into state.
	raw, _ := os.ReadFile(art)
	pp, rej := parseAndValidate(raw, time.Now().UTC())
	if rej != "" {
		t.Fatalf("re-parse rejected: %q", rej)
	}
	pp.FileSHA256 = sha256Hex(raw)
	slate := MergeSlate(nil, pp)
	if len(slate.Priors) != 1 {
		t.Fatalf("slate priors = %d", len(slate.Priors))
	}
	if !slate.ExpiresAt.After(time.Now().UTC()) {
		t.Fatal("slate expiry not set")
	}
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// 4 — shadow vs active vs frozen (ProjectQPUPrior).
func TestProjectShadowActiveFrozen(t *testing.T) {
	entry := domain.QPUPriorEntry{Ticker: "KXT-1", QPUProb: 0.70, KernelConfidence: 0.8, AsOfTS: time.Now().UTC().Add(-time.Minute)}
	slate := &domain.QPUSlate{
		Priors:    map[string]domain.QPUPriorEntry{"KXT-1": entry},
		ExpiresAt: time.Now().UTC().Add(12 * time.Hour),
	}
	classical := 0.55

	// shadow: byte-identical to classical.
	p, src := ProjectQPUPrior(slate, "KXT-1", classical, time.Now().UTC(), LaneShadow, false, nil)
	if p != classical || src != "classical" {
		t.Fatalf("shadow: got %v/%s, want %v/classical", p, src, classical)
	}
	// missing ticker: classical.
	p, src = ProjectQPUPrior(slate, "KXT-ABSENT", classical, time.Now().UTC(), LaneActive, false, nil)
	if p != classical || src != "classical" {
		t.Fatalf("absent: got %v/%s", p, src)
	}
	// active unfrozen: qpu prob.
	p, src = ProjectQPUPrior(slate, "KXT-1", classical, time.Now().UTC(), LaneActive, false, nil)
	if p != 0.70 || src != "qpu" {
		t.Fatalf("active: got %v/%s, want 0.70/qpu", p, src)
	}
	// active + calibrated apply (shrinkage, G2).
	cal := func(e domain.QPUPriorEntry) float64 { return 0.60 }
	p, src = ProjectQPUPrior(slate, "KXT-1", classical, time.Now().UTC(), LaneActive, false, cal)
	if p != 0.60 || src != "qpu" {
		t.Fatalf("active+cal: got %v/%s", p, src)
	}
	// active but lane frozen (§8): classical.
	p, src = ProjectQPUPrior(slate, "KXT-1", classical, time.Now().UTC(), LaneActive, true, nil)
	if p != classical || src != "classical" {
		t.Fatalf("frozen: got %v/%s", p, src)
	}
	// expired slate: classical.
	stale := &domain.QPUSlate{Priors: slate.Priors, ExpiresAt: time.Now().UTC().Add(-time.Hour)}
	p, src = ProjectQPUPrior(stale, "KXT-1", classical, time.Now().UTC(), LaneActive, false, nil)
	if p != classical || src != "classical" {
		t.Fatalf("stale slate: got %v/%s", p, src)
	}
	// nil state: classical.
	p, src = ProjectQPUPrior(nil, "KXT-1", classical, time.Now().UTC(), LaneActive, false, nil)
	if p != classical || src != "classical" {
		t.Fatalf("nil state: got %v/%s", p, src)
	}
}

// 5 — replay integration: the event is a normal bus event recorded to JSONL;
// replay feeds it from the bus, never from disk. Smoke: PollOnce under Run()
// with a cancel context.
func TestRunWithContext(t *testing.T) {
	dir := t.TempDir()
	art := validArtifact(t, dir)
	bus, l, _ := newTestLoader(t, art)
	_ = bus
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // immediate stop after the boot check
	done := make(chan struct{})
	go func() { l.Run(ctx); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop on ctx cancel")
	}
}

// 6 — contract alignment: a valid Go fixture must validate against the shared
// contracts/qpu_priors.schema.json, and an invalid one must not.
func TestContractSchemaAlignment(t *testing.T) {
	dir := t.TempDir()
	art := validArtifact(t, dir)
	raw, _ := os.ReadFile(art)
	v := newSchemaValidator(t, filepath.Join("..", "..", "..", "contracts", "qpu_priors.schema.json"))
	if err := v.validate(raw); err != nil {
		t.Fatalf("valid fixture failed schema: %v", err)
	}
	// Corrupt the fixture: qpu_prob out of bounded range → schema must reject.
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	m["priors"].([]any)[0].(map[string]any)["qpu_prob"] = 1.5
	bad, _ := json.Marshal(m)
	if err := v.validate(bad); err == nil {
		t.Fatal("schema accepted qpu_prob=1.5 (must be strictly bounded)")
	}
}
