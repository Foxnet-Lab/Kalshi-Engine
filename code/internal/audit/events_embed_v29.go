package audit

// v2.9 §14 embedding/research-queue event constants + typed payloads.
// This file is additive: existing audit files are untouched.

import (
	"time"

	"kalshi-v2/internal/domain"
)

const (
	// EvEmbedJob is durable: enqueue|supersede|done|failed.
	EvEmbedJob domain.EventType = "embed.job"
	// EvEmbedRequest is durable batch-send provenance. JSONL hygiene: job_ids +
	// text_hashes + token_count + model + vector_version — NEVER duplicated raw
	// prompt/text bytes.
	EvEmbedRequest domain.EventType = "embed.request"
	// EvEmbedHeartbeat is observability-only (lossy subscriber class).
	EvEmbedHeartbeat domain.EventType = "embed.heartbeat"
	// EvEmbedDegraded is emitted once per outage window when the circuit opens.
	EvEmbedDegraded domain.EventType = "embed.degraded"
)

// EmbedJobPayload is the durable §15.10 job lifecycle event.
type EmbedJobPayload struct {
	Phase         string `json:"phase,omitempty"` // enqueue|supersede|done|failed
	JobID         int64  `json:"job_id,omitempty"`
	Ticker        string `json:"ticker,omitempty"`
	Fingerprint   string `json:"fingerprint,omitempty"`
	TextHash      string `json:"text_hash,omitempty"`
	Model         string `json:"model,omitempty"`
	VectorVersion string `json:"vector_version,omitempty"`
	Status        string `json:"status,omitempty"`
	Attempts      int    `json:"attempts,omitempty"`
	LastError     string `json:"last_error,omitempty"`
}

// EmbedRequestPayload records one embedding batch request without the raw text.
type EmbedRequestPayload struct {
	JobIDs        []int64  `json:"job_ids"`
	TextHashes    []string `json:"text_hashes"`
	TokenCount    int      `json:"token_count"`
	Model         string   `json:"model"`
	VectorVersion string   `json:"vector_version"`
}

// EmbedHeartbeatPayload is the 15s observability heartbeat (§15.10.3).
type EmbedHeartbeatPayload struct {
	QueueDepth        int       `json:"queue_depth"`
	OldestPendingAgeS float64   `json:"oldest_pending_age_s"`
	Inflight          int       `json:"inflight"`
	RequestsPerMin    float64   `json:"requests_per_min"`
	TokensPerMin      float64   `json:"tokens_per_min"`
	P50MS             float64   `json:"p50_ms"`
	P95MS             float64   `json:"p95_ms"`
	LastSuccessTS     time.Time `json:"last_success_ts,omitempty"`
	ErrorCount24h     int       `json:"error_count_24h"`
	DroppedTotal      int64     `json:"dropped_total"`
	CircuitOpen       bool      `json:"circuit_open,omitempty"`
}

// EmbedDegradedPayload is the single-per-window circuit-open audit line.
type EmbedDegradedPayload struct {
	Reason            string    `json:"reason"`
	Since             time.Time `json:"since"`
	QueueDepth        int       `json:"queue_depth"`
	OldestPendingAgeS float64   `json:"oldest_pending_age_s"`
	DroppedTotal      int64     `json:"dropped_total"`
}
