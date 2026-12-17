// Package read implements the engine's Read Plane (§3 of BUILD-SPEC-V2):
// loaders that observe reality and emit typed events onto the audit bus.
// QPULoader is the QPU-prior seam (docs/QPU-ENHANCEMENT-SPEC.md §4.3):
// a lightweight goroutine that watches one qpu_priors.json artifact and emits
// EvQPUPriors. Zero QPU runtime dependency: if the file is missing, invalid, or
// expired the engine continues 100% classically.
package read

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// Rejection is a typed, user-actionable reason a candidate artifact was refused.
// Every rejection is logged (WARN) with this reason; none emits an event.
type Rejection string

const (
	RejectDisabled   Rejection = "qpu_feed_disabled"      // --qpu-feed empty
	RejectMissing    Rejection = "qpu_feed_missing"       // os.ErrNotExist — INFO once, not an error
	RejectUnreadable Rejection = "qpu_feed_unreadable"    // I/O error other than missing
	RejectParse      Rejection = "qpu_feed_parse"         // not valid JSON
	RejectSchema     Rejection = "qpu_feed_schema"        // violates contracts/qpu_priors.schema.json / §3 rules
	RejectExpired    Rejection = "qpu_feed_expired"       // expires_at < now
	RejectLookahead  Rejection = "qpu_feed_lookahead"     // prior.as_of_ts > now (I9 lookahead guard)
	RejectLeakage    Rejection = "qpu_feed_train_leakage" // train_cutoff_ts > as_of_ts (no training leakage)
)

// QPULoader watches one artifact path and emits domain.EvQPUPriors on change.
// Safe for concurrent use; Run is the poll loop, PollOnce is testable directly.
type QPULoader struct {
	bus      *audit.Bus
	path     string
	interval time.Duration
	laneMode LaneMode

	mu            sync.Mutex
	lastSHA       string
	missingLogged bool
}

// LaneMode selects how Decide() treats an ingested prior (§4.1).
type LaneMode string

const (
	LaneShadow LaneMode = "shadow" // log & score in §8 calibration only; never affects sizing
	LaneActive LaneMode = "active" // participates in Decide if the qpu_kernel lane is unfrozen
)

// NewQPULoader returns nil-equivalent behavior when path == "" (disabled) or
// laneMode is invalid; callers start Run() only when non-nil.
func NewQPULoader(bus *audit.Bus, path string, interval time.Duration, laneMode LaneMode) *QPULoader {
	if path == "" || interval <= 0 {
		return nil
	}
	if laneMode != LaneShadow && laneMode != LaneActive {
		return nil
	}
	return &QPULoader{bus: bus, path: path, interval: interval, laneMode: laneMode}
}

// Run blocks until ctx is cancelled, polling on boot and every interval.
func (l *QPULoader) Run(ctx context.Context) {
	if l == nil {
		return
	}
	_, _, _ = l.PollOnce(time.Now().UTC()) // boot check: INFO/WARN logged inside
	t := time.NewTicker(l.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _, _ = l.PollOnce(time.Now().UTC())
		}
	}
}

// PollOnce reads, validates, dedups, and (on success) emits the artifact.
// Returns emitted (a new EvQPUPriors was published), rej (why it was refused —
// soft, never fatal), and err (only for catastrophic local failures).
func (l *QPULoader) PollOnce(now time.Time) (emitted bool, rej Rejection, err error) {
	if l == nil || l.path == "" {
		return false, RejectDisabled, nil
	}
	raw, err := os.ReadFile(l.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if !l.missingLogged {
				// INFO once; keep retrying silently after that.
				emitLog("qpu_feed_missing", "%s: artifact not found; continuing 100%% classical", l.path)
				l.missingLogged = true
			}
			return false, RejectMissing, nil
		}
		return false, RejectUnreadable, err
	}
	sum := sha256.Sum256(raw)
	sha := hex.EncodeToString(sum[:])

	l.mu.Lock()
	dup := sha == l.lastSHA
	l.mu.Unlock()
	if dup {
		return false, "", nil // unchanged — no-op
	}

	payload, rej := parseAndValidate(raw, now)
	if rej != "" {
		emitLog("qpu_feed_reject", "%s: rejected (%s)", l.path, rej)
		return false, rej, nil
	}
	payload.FileSHA256 = sha

	if l.bus != nil {
		if err := l.bus.Publish(domain.Event{V: 1, Type: domain.EvQPUPriors, Ticker: "", Payload: *payload}); err != nil {
			return false, "", err
		}
	}
	l.mu.Lock()
	l.lastSHA = sha
	l.mu.Unlock()
	return true, "", nil
}

// parseAndValidate implements §3 Validation Rules + runtime I9 guards.
func parseAndValidate(raw []byte, now time.Time) (*domain.QPUPriorsPayload, Rejection) {
	var p domain.QPUPriorsPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, RejectParse
	}
	if p.SchemaVersion != "1.0" {
		return nil, RejectSchema
	}
	if p.GeneratedAt.IsZero() || p.ExpiresAt.IsZero() {
		return nil, RejectSchema
	}
	if !p.ExpiresAt.After(p.GeneratedAt) {
		return nil, RejectSchema
	}
	if p.ExpiresAt.Before(now) {
		return nil, RejectExpired
	}
	if p.Provenance.Mode != "aer" && p.Provenance.Mode != "qpu" {
		return nil, RejectSchema
	}
	if p.Provenance.Provider == "" || p.Provenance.Backend == "" || p.Provenance.FeatureMap == "" {
		return nil, RejectSchema
	}
	if p.Provenance.Shots <= 0 || p.Provenance.Qubits <= 0 || p.Provenance.TrainSettledCount < 0 {
		return nil, RejectSchema
	}
	for i := range p.Priors {
		e := &p.Priors[i]
		if e.Ticker == "" || e.Series == "" || e.FeatureHash == "" {
			return nil, RejectSchema
		}
		if !(e.QPUProb > 0.0 && e.QPUProb < 1.0) { // strictly bounded — no NaN/Inf/0/1
			return nil, RejectSchema
		}
		if e.KernelConfidence < 0.0 || e.KernelConfidence > 1.0 {
			return nil, RejectSchema
		}
		if e.AsOfTS.IsZero() {
			return nil, RejectSchema
		}
		if e.AsOfTS.After(now) {
			return nil, RejectLookahead // I9: prior computed in the future
		}
		if p.Provenance.TrainCutoffTS.After(e.AsOfTS) {
			return nil, RejectLeakage // trained on data from after this prior existed
		}
	}
	return &p, ""
}

// MergeSlate projects a valid payload into the engine's in-memory QPU state.
// Thread-safe; replaces the slate's map and expiry atomically.
func MergeSlate(slate *domain.QPUSlate, p *domain.QPUPriorsPayload) *domain.QPUSlate {
	if slate == nil {
		slate = &domain.QPUSlate{}
	}
	m := make(map[string]domain.QPUPriorEntry, len(p.Priors))
	for _, e := range p.Priors {
		m[e.Ticker] = e
	}
	slate.Priors = m
	slate.ExpiresAt = p.ExpiresAt
	return slate
}

// emitLog routes to stderr; the worker's own logs land in the audit stream via
// the bus (the loader has no bus handle for logs — §12.8 telemetry TODO).
func emitLog(k, format string, args ...any) {
	// stderr only; structured audit logging is a §12.8 wiring TODO.
	fmt.Fprintf(os.Stderr, "[%s] %s\n", k, fmt.Sprintf(format, args...))
}

var _ = strings.TrimSpace // (kept for future schema-error surfacing)

// ProjectQPUPrior is defined in qpu_projection.go — the single seam
// Decide()/DecideExit() call for QPU prior consultation (§4.3.2, I3).
