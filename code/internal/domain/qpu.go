// QPU enhancement types (§4 of docs/QPU-ENHANCEMENT-SPEC.md). The Go binary
// never imports quantum libraries or calls IBM APIs — all QPU data enters via
// the Event Bus as one typed event (Zero Runtime QPU Dependency, Seam mandate).
package domain

import "time"

// EvQPUPriors is emitted by the Read Plane loader (read/qpu_loader.go) after a
// valid, fresh, schema-conformant artifact is ingested. It is a normal bus
// event: persisted to Audit JSONL (I7), replayed by §19.1 from the bus, and
// never re-read from disk during replay (I3).
const EvQPUPriors EventType = "qpu.priors"

// QPUProvenance identifies how the artifact was produced (§3).
type QPUProvenance struct {
	Provider          string    `json:"provider"`         // "ibm_quantum"
	Mode              string    `json:"mode"`             // "aer" (local simulator) | "qpu" (real IBM hardware)
	Backend           string    `json:"backend"`          // e.g. "ibm_fez" / "aer_simulator"
	JobID             string    `json:"job_id,omitempty"` // IBM job id (empty for aer)
	Shots             int       `json:"shots"`
	Qubits            int       `json:"qubits"`
	FeatureMap        string    `json:"feature_map"` // e.g. "ZZFeatureMap(reps=2, entanglement=linear)"
	TrainSettledCount int       `json:"train_settled_count"`
	TrainCutoffTS     time.Time `json:"train_cutoff_ts"` // max settled-timestamp in the training set (I9)
}

// QPUPriorEntry is one per-ticker prior (§3).
type QPUPriorEntry struct {
	Ticker           string    `json:"ticker"`
	Series           string    `json:"series"`
	AsOfTS           time.Time `json:"as_of_ts"`          // when this prior was computed (point-in-time)
	QPUProb          float64   `json:"qpu_prob"`          // strictly 0 < p < 1
	KernelConfidence float64   `json:"kernel_confidence"` // 0..1
	AnalogCount      int       `json:"analog_count"`      // settled analogs above similarity threshold
	FeatureHash      string    `json:"feature_hash"`      // e.g. "sha256:9f86d081..."
}

// QPUPriorsPayload is the typed payload of EvQPUPriors (§4.2). FileSHA256 is
// stamped by the loader (dedup key + I7 provenance) and is NOT part of the
// on-disk artifact — hence omitempty: the struct represents both the artifact
// (field absent) and the emitted bus event (field set).
type QPUPriorsPayload struct {
	SchemaVersion string          `json:"schema_version"` // must equal "1.0"
	ArtifactID    string          `json:"artifact_id"`
	FileSHA256    string          `json:"file_sha256,omitempty"`
	GeneratedAt   time.Time       `json:"generated_at"`
	ExpiresAt     time.Time       `json:"expires_at"`
	Provenance    QPUProvenance   `json:"provenance"`
	Priors        []QPUPriorEntry `json:"priors"`
}

// QPUSlate is the engine's in-memory projection of ingested QPU priors
// (state.QPUPriors keyed by ticker + one expiry). Decide() consumes this from
// state — never the filesystem (I3). See read.ProjectQPUPrior.
type QPUSlate struct {
	Priors    map[string]QPUPriorEntry
	ExpiresAt time.Time
}
