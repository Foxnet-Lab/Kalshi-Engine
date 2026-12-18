package research

// WIRE-A §3: Underwriter LLM advisor (strictly I4-compliant).
//
// NewLLMAdvisor wraps a deterministic base Advisor with an LLM second opinion:
// it asks the model router for compact JSON
//
//	{"approved":bool,"veto":"none|illiquid|thin_edge|status_misread|calibration_reject",
//	 "max_contracts":number,"max_price":number,"reason":string}
//
// Strict fail-open + safety clamp:
//   - router == nil, Complete error/timeout, or malformed JSON → delegate to
//     the base advisor (its plan or defaults); the pipeline NEVER halts.
//   - The LLM may TIGHTEN or VETO but can NEVER exceed the deterministic base
//     caps (max_contracts / max_price are clamped to the base plan's values).

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
)

// llmAdvisorDefaultCap is the I4 static-cap default used when the base advisor
// is nil or yields a zero contract cap.
const llmAdvisorDefaultCap = 3.0

// NewLLMAdvisor builds an Advisor that composes an LLM advisory with the
// deterministic base advisor (nil base = zero default + conservative caps).
func NewLLMAdvisor(router *ModelRouter, base Advisor) Advisor {
	return func(ctx context.Context, m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload) (domain.UnderwritePlan, error) {
		var basePlan domain.UnderwritePlan
		var baseErr error
		if base != nil {
			basePlan, baseErr = base(ctx, m, b, est)
		}
		if router == nil {
			return basePlan, baseErr // no router -> pure deterministic base
		}
		out, _, err := router.Complete(ctx, llmUnderwriterPrompt(m, b, est, basePlan))
		if err != nil {
			return basePlan, baseErr // I4 fail-open: LLM down/timeout -> base
		}
		var raw struct {
			Approved     *bool   `json:"approved"`
			Veto         string  `json:"veto"`
			MaxContracts float64 `json:"max_contracts"`
			MaxPrice     float64 `json:"max_price"`
			Reason       string  `json:"reason"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &raw); err != nil || raw.Approved == nil {
			return basePlan, baseErr // malformed JSON -> strict fail-open to base
		}
		veto := normalizeLLMVeto(raw.Veto)
		if veto == "" {
			return basePlan, baseErr // invalid veto enum -> malformed -> base
		}
		// Safety clamp: the deterministic base caps are the ceiling.
		capContracts := basePlan.MaxContracts
		if capContracts <= 0 {
			capContracts = llmAdvisorDefaultCap
		}
		capPrice := basePlan.MaxPrice
		if capPrice <= 0 {
			if b.YesAsk > 0 {
				capPrice = b.YesAsk
			} else {
				capPrice = 1.0
			}
		}
		plan := domain.UnderwritePlan{
			Approved:     *raw.Approved,
			Veto:         veto,
			MaxContracts: clampToCap(raw.MaxContracts, capContracts),
			MaxPrice:     clampToCap(raw.MaxPrice, capPrice),
			MinEdge:      basePlan.MinEdge,
			Reason:       strings.TrimSpace(raw.Reason),
		}
		if veto != uwVetoNone {
			plan.Approved = false // a veto always vetoes, regardless of `approved`
		}
		if plan.Reason == "" {
			plan.Reason = "llm advisor"
		}
		return plan, nil
	}
}

// normalizeLLMVeto validates the veto enum; "" means malformed (caller fails
// open). An empty/"none" string normalizes to "none".
func normalizeLLMVeto(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "none":
		return uwVetoNone
	case "illiquid":
		return uwVetoIlliquid
	case "thin_edge":
		return uwVetoThinEdge
	case "status_misread":
		return uwVetoStatusMisread
	case "calibration_reject":
		return uwVetoCalibrationReject
	}
	return ""
}

// clampToCap clamps an LLM-supplied cap DOWN to the deterministic ceiling; a
// zero/negative/absent value falls back to the ceiling (the LLM can tighten or
// veto, never exceed).
func clampToCap(v, ceiling float64) float64 {
	if ceiling <= 0 {
		return 0
	}
	if v <= 0 || v > ceiling {
		return ceiling
	}
	return v
}

// llmUnderwriterPrompt renders the compact advisory prompt.
func llmUnderwriterPrompt(m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload, base domain.UnderwritePlan) string {
	var sb strings.Builder
	sb.WriteString("You are the risk underwriter advisor for a prediction-market trading engine (I4 advisory).\n")
	sb.WriteString("Decide whether to underwrite this market. You may TIGHTEN or VETO the deterministic plan; you can NEVER exceed its caps.\n\n")
	fmt.Fprintf(&sb, "Market: ticker=%s series=%s category=%s status=%s close_at=%s\n",
		m.Ticker, m.Series, m.Category, m.Status, m.CloseAt.UTC().Format(time.RFC3339))
	if r := strings.TrimSpace(m.Rules); r != "" {
		fmt.Fprintf(&sb, "Rules: %s\n", llmTrunc(r, 240))
	}
	bid := 0.0
	if b.YesBid != nil {
		bid = *b.YesBid
	}
	noBid := 0.0
	if b.NoBid != nil {
		noBid = *b.NoBid
	}
	fmt.Fprintf(&sb, "Book: yes_bid=%.4f yes_ask=%.4f no_bid=%.4f yes_size=%.0f no_size=%.0f\n",
		bid, b.YesAsk, noBid, b.YesSize, b.NoSize)
	fmt.Fprintf(&sb, "Communicator estimate: probability=%.4f confidence=%.4f note=%s\n",
		est.Probability, est.Confidence, llmTrunc(est.Note, 120))
	fmt.Fprintf(&sb, "Deterministic base plan: approved=%v veto=%s max_contracts=%.2f max_price=%.4f min_edge=%.4f reason=%s\n",
		base.Approved, llmOrDash(base.Veto), base.MaxContracts, base.MaxPrice, base.MinEdge, llmTrunc(base.Reason, 120))
	sb.WriteString(`Respond ONLY with compact JSON (no prose): {"approved":bool,"veto":"none|illiquid|thin_edge|status_misread|calibration_reject","max_contracts":number,"max_price":number,"reason":string}`)
	return sb.String()
}

// llmTrunc / llmOrDash are local formatting helpers (kept inside this file so
// the advisor has no cross-file coupling).
func llmTrunc(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func llmOrDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
