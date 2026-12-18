package domain

// V2.9-A §14 (ADDENDUM-PROPOSAL-v2.9 §10.6.1): durable LLM transport-batching
// events. Declared with the rest of the §14 event table so the audit + research
// packages agree on the wire strings; both events are durable (Lossy-dropping
// a batch record would break I3/I7 replay of the exact LLM request).

const (
	// EvLLMBatch is emitted once per batched chat request: batch ids, the full
	// serialized batch prompt hash, the model, and the VERBATIM batch prompt
	// bytes (I7 replay can reproduce the exact request without re-deriving
	// grouping — §14/§10.6.1 determinism requirement).
	EvLLMBatch EventType = "llm.batch"

	// EvLLMBatchDegraded is emitted ONCE when a provider trips the batch-parse
	// circuit breaker (3 consecutive malformed/validation failures) — the
	// durable observability record; no per-failure spam (§10.6.1).
	EvLLMBatchDegraded EventType = "llm.batch.degraded"
)

// LLMBatchPayload is the human/JSONL record of one transport-batched request.
// Prompt holds the verbatim prompt bytes (I7 replay); it is the ONLY event
// that carries full prompt bytes (JSONL hygiene — §14).
type LLMBatchPayload struct {
	BatchID    string   `json:"batch_id"`
	IDs        []string `json:"ids"`
	PromptHash string   `json:"prompt_hash"` // full serialized batch prompt hash (§10.6.1/A3)
	Model      string   `json:"model"`
	Size       int      `json:"size"`
	Attempt    int      `json:"attempt,omitempty"` // 1 = first, >1 = post-degradation probe/retry
	Prompt     string   `json:"prompt"`            // verbatim batch prompt bytes (I7 replay)
}

// LLMBatchDegradedPayload is the single durable record when a provider cannot
// honor the batch contract (parse/id validation failures).
type LLMBatchDegradedPayload struct {
	Provider            string  `json:"provider"`
	ConsecutiveFailures int     `json:"consecutive_failures"`
	CooldownS           float64 `json:"cooldown_s"`
	BatchRequestSize    int     `json:"batch_request_size"` // effective size during the cooldown (1)
}
