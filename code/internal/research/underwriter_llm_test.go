package research

// WIRE-A §4: Underwriter LLM advisor — approves within cap, tightens/vetoes,
// clamps attempts to exceed static caps, and fails open strictly (I4) on
// malformed JSON / timeout / provider error / nil router.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

type ctxMockLLM struct {
	name string
	f    func(ctx context.Context, prompt string) (string, error)
}

func (m *ctxMockLLM) Name() string { return m.name }
func (m *ctxMockLLM) Complete(ctx context.Context, prompt string) (string, error) {
	return m.f(ctx, prompt)
}

func llmTestRouter(t *testing.T, f func(ctx context.Context, prompt string) (string, error)) *ModelRouter {
	t.Helper()
	bus := mustBus(t)
	r := NewModelRouter(RouterConfig{
		Primary: "llm-uw", Cooldown: time.Nanosecond,
		BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond,
	}, bus)
	r.Register(&ctxMockLLM{name: "llm-uw", f: f})
	return r
}

func llmBaseAdvisor() Advisor {
	return func(ctx context.Context, m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload) (domain.UnderwritePlan, error) {
		return domain.UnderwritePlan{
			Approved: true, MaxContracts: 3, MaxPrice: 0.55, MinEdge: 0.02,
			Veto: uwVetoNone, Reason: "base deterministic",
		}, nil
	}
}

func llmSampleInputs() (domain.Market, domain.Book, domain.CommunicatorEstimatePayload) {
	bid := 0.52
	noBid := 0.44
	m := domain.Market{
		Ticker: "KXA", Series: "KXS", Category: "Sports-NFL", Status: "active",
		CloseAt: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC),
		Rules:   "Saints win by 3+",
	}
	b := domain.Book{YesBid: &bid, NoBid: &noBid, YesAsk: 0.55, YesSize: 100, NoSize: 100}
	est := domain.CommunicatorEstimatePayload{PassID: "p-1", Probability: 0.62, Confidence: 0.9, Note: "saints favored"}
	return m, b, est
}

func assertBasePlan(t *testing.T, plan domain.UnderwritePlan) {
	t.Helper()
	if !plan.Approved || plan.MaxContracts != 3 || plan.MaxPrice != 0.55 || plan.Reason != "base deterministic" {
		t.Fatalf("expected strict fail-open to base plan, got %+v", plan)
	}
}

func TestLLMAdvisorApprovesWithinCap(t *testing.T) {
	var gotPrompt string
	router := llmTestRouter(t, func(_ context.Context, prompt string) (string, error) {
		gotPrompt = prompt
		return `{"approved":true,"veto":"none","max_contracts":2,"max_price":0.50,"reason":"ok"}`, nil
	})
	m, b, est := llmSampleInputs()
	adv := NewLLMAdvisor(router, llmBaseAdvisor())
	plan, err := adv(context.Background(), m, b, est)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Approved || plan.Veto != uwVetoNone || plan.MaxContracts != 2 || plan.MaxPrice != 0.50 || plan.Reason != "ok" {
		t.Fatalf("plan = %+v", plan)
	}
	if plan.MinEdge != 0.02 {
		t.Fatalf("MinEdge = %v, want base 0.02", plan.MinEdge)
	}
	// Prompt carries the market/book/estimate summary + the demanded schema.
	for _, want := range []string{"KXA", "saints favored", "0.62", "max_contracts", "calibration_reject", "Respond ONLY with compact JSON"} {
		if !strings.Contains(gotPrompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, gotPrompt)
		}
	}
}

func TestLLMAdvisorTightensAndVetoes(t *testing.T) {
	m, b, est := llmSampleInputs()
	router := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
		return `{"approved":false,"veto":"thin_edge","max_contracts":1,"max_price":0.40,"reason":"edge too thin"}`, nil
	})
	plan, err := NewLLMAdvisor(router, llmBaseAdvisor())(context.Background(), m, b, est)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Approved || plan.Veto != uwVetoThinEdge || plan.MaxContracts != 1 || plan.MaxPrice != 0.40 {
		t.Fatalf("veto plan = %+v", plan)
	}

	// A veto always vetoes even if `approved` says true; each enum is accepted.
	for _, veto := range []string{"illiquid", "thin_edge", "status_misread", "calibration_reject"} {
		veto := veto
		r := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
			return `{"approved":true,"veto":"` + veto + `","max_contracts":2,"max_price":0.5,"reason":"x"}`, nil
		})
		p, err := NewLLMAdvisor(r, llmBaseAdvisor())(context.Background(), m, b, est)
		if err != nil {
			t.Fatal(err)
		}
		if p.Approved || p.Veto != veto {
			t.Fatalf("veto %s -> plan %+v (veto must force approved=false)", veto, p)
		}
	}
}

func TestLLMAdvisorClampsToStaticCap(t *testing.T) {
	m, b, est := llmSampleInputs()
	router := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
		return `{"approved":true,"veto":"none","max_contracts":99,"max_price":0.99,"reason":"aggressive"}`, nil
	})
	plan, err := NewLLMAdvisor(router, llmBaseAdvisor())(context.Background(), m, b, est)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Approved || plan.MaxContracts != 3 || plan.MaxPrice != 0.55 {
		t.Fatalf("clamp failed: %+v (want contracts<=3 price<=0.55)", plan)
	}
	// Tightening below the cap is preserved; zero/absent falls back to the cap.
	router2 := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
		return `{"approved":true,"veto":"none","max_contracts":0,"max_price":0.0,"reason":"defaults"}`, nil
	})
	p2, _ := NewLLMAdvisor(router2, llmBaseAdvisor())(context.Background(), m, b, est)
	if p2.MaxContracts != 3 || p2.MaxPrice != 0.55 {
		t.Fatalf("zero caps = %+v, want base caps 3/0.55", p2)
	}
	// nil base: conservative I4 defaults (3 contracts, clamped to the ask).
	router3 := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
		return `{"approved":true,"veto":"none","max_contracts":50,"max_price":0.99,"reason":"x"}`, nil
	})
	p3, err := NewLLMAdvisor(router3, nil)(context.Background(), m, b, est)
	if err != nil {
		t.Fatal(err)
	}
	if p3.MaxContracts != 3 || p3.MaxPrice != b.YesAsk {
		t.Fatalf("nil-base clamp = %+v, want 3 / ask %.2f", p3, b.YesAsk)
	}
}

func TestLLMAdvisorFailOpen(t *testing.T) {
	m, b, est := llmSampleInputs()
	base := llmBaseAdvisor()

	// Malformed JSON / invalid veto / missing approved field -> base plan.
	malformed := []string{
		`this is not json`,
		`{"approved":true,"veto":"bogus","max_contracts":2,"max_price":0.5,"reason":"x"}`,
		`{"veto":"none","max_contracts":2,"max_price":0.5}`,
		``,
	}
	for _, out := range malformed {
		out := out
		r := llmTestRouter(t, func(_ context.Context, _ string) (string, error) { return out, nil })
		plan, err := NewLLMAdvisor(r, base)(context.Background(), m, b, est)
		if err != nil {
			t.Fatalf("malformed %q: err = %v (must fail open to base)", out, err)
		}
		assertBasePlan(t, plan)
	}

	// Provider error -> base plan.
	rErr := llmTestRouter(t, func(_ context.Context, _ string) (string, error) {
		return "", errors.New("llm down")
	})
	plan, err := NewLLMAdvisor(rErr, base)(context.Background(), m, b, est)
	if err != nil {
		t.Fatalf("provider error: err = %v (must fail open to base)", err)
	}
	assertBasePlan(t, plan)

	// Timeout: provider blocks until ctx dies -> base plan.
	rSlow := llmTestRouter(t, func(ctx context.Context, _ string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	plan, err = NewLLMAdvisor(rSlow, base)(ctx, m, b, est)
	if err != nil {
		t.Fatalf("timeout: err = %v (must fail open to base)", err)
	}
	assertBasePlan(t, plan)

	// nil router -> base plan directly.
	plan, err = NewLLMAdvisor(nil, base)(context.Background(), m, b, est)
	if err != nil {
		t.Fatalf("nil router: err = %v", err)
	}
	assertBasePlan(t, plan)

	// nil router + nil base -> zero value, no error (never panics).
	zero, err := NewLLMAdvisor(nil, nil)(context.Background(), m, b, est)
	if err != nil || zero.Approved {
		t.Fatalf("nil base plan = %+v err=%v", zero, err)
	}
}
