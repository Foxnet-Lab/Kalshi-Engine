package research

// M2-SPEC §4/§7 underwriter tests (I4): vetoes never consume the hourly budget;
// the budget persists across restarts; --uw-timeout fails open to static caps
// with the UNDERWRITER_UNAVAILABLE banner.

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

func uwMarket(ticker string) domain.Market {
	return domain.Market{Ticker: ticker, Category: "Sports-NFL", Status: "active",
		CloseAt: time.Now().UTC().Add(3 * time.Hour)}
}

func goodEst() domain.CommunicatorEstimatePayload {
	return domain.CommunicatorEstimatePayload{Probability: 0.7, Confidence: 1}
}

func liquidBook() domain.Book {
	bid := 0.6
	return domain.Book{YesBid: &bid, YesAsk: 0.64, YesSize: 25, NoSize: 25}
}

// I4: vetoes (illiquid | thin_edge | status_misread | calibration_reject) are
// diagnostics — they NEVER consume the hourly approved-placement budget.
func TestUnderwriterVetoesDoNotConsumeBudget(t *testing.T) {
	bus := mustBus(t)
	uw := NewUnderwriter(UnderwriterOptions{Bus: bus, HourlyBudget: 5, BudgetFile: filepath.Join(t.TempDir(), "uw.json"), MinDepth: 10})
	ctx := context.Background()

	// illiquid: empty book -> veto.
	plan, err := uw.Underwrite(ctx, uwMarket("KXA"), domain.Book{}, goodEst(), "")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Veto != "illiquid" {
		t.Fatalf("veto = %q, want illiquid", plan.Veto)
	}
	// status_misread: market not open.
	closed := uwMarket("KXB")
	closed.Status = "closed"
	if plan, _ := uw.Underwrite(ctx, closed, liquidBook(), goodEst(), ""); plan.Veto != "status_misread" {
		t.Fatalf("veto = %q, want status_misread", plan.Veto)
	}
	// thin_edge: est 0.66 vs ask 0.64 = 2c < min edge 3c (configured below).
	ue := domain.CommunicatorEstimatePayload{Probability: 0.66, Confidence: 1}
	uw2 := NewUnderwriter(UnderwriterOptions{Bus: bus, HourlyBudget: 5, BudgetFile: filepath.Join(t.TempDir(), "uw.json"), MinDepth: 10, MinEdge: 0.03})
	if plan, _ := uw2.Underwrite(ctx, uwMarket("KXC"), liquidBook(), ue, ""); plan.Veto != "thin_edge" {
		t.Fatalf("veto = %q, want thin_edge", plan.Veto)
	}
	// calibration_reject: low confidence.
	low := domain.CommunicatorEstimatePayload{Probability: 0.7, Confidence: 0.4}
	if plan, _ := uw.Underwrite(ctx, uwMarket("KXD"), liquidBook(), low, ""); plan.Veto != "calibration_reject" {
		t.Fatalf("veto = %q, want calibration_reject", plan.Veto)
	}

	if got := uw.HourlyUsed(); got != 0 {
		t.Fatalf("hourly used = %d after 3 vetoes — vetoes consumed budget (I4)", got)
	}
	if v := uw.Vetoes(); v["illiquid"] != 1 || v["status_misread"] != 1 || v["calibration_reject"] != 1 {
		t.Fatalf("veto metrics wrong: %v", v)
	}

	// An approved placement does NOT consume budget during advisory scans (I4,
	// M2-AUD-03) — only CommitPlacement does.
	plan, err = uw.Underwrite(ctx, uwMarket("KXE"), liquidBook(), goodEst(), "")
	if err != nil || !plan.Approved {
		t.Fatalf("approved plan: %+v err=%v", plan, err)
	}
	if got := uw.HourlyUsed(); got != 0 {
		t.Fatalf("hourly used = %d after advisory approval — scans must not consume (I4)", got)
	}
	if !uw.CommitPlacement() {
		t.Fatal("CommitPlacement rejected a placement within budget")
	}
	if got := uw.HourlyUsed(); got != 1 {
		t.Fatalf("hourly used = %d, want 1 after one committed placement", got)
	}
}

// I4/§18.3: the approved-placement budget persists across restarts and, once
// exhausted, blocks placements without ever touching the veto taxonomy.
func TestUnderwriterBudgetPersistsAcrossRestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "uw.json")
	bus := mustBus(t)
	uw1 := NewUnderwriter(UnderwriterOptions{Bus: bus, HourlyBudget: 5, BudgetFile: file, MinDepth: 10})
	for i := 0; i < 5; i++ {
		if !uw1.CommitPlacement() {
			t.Fatalf("CommitPlacement %d rejected within budget", i)
		}
	}
	if got := uw1.HourlyUsed(); got != 5 {
		t.Fatalf("hourly used = %d, want 5", got)
	}

	// Restart: a fresh underwriter on the same file sees the persisted count.
	uw2 := NewUnderwriter(UnderwriterOptions{Bus: bus, HourlyBudget: 5, BudgetFile: file, MinDepth: 10})
	if got := uw2.HourlyUsed(); got != 5 {
		t.Fatalf("persisted hourly used = %d, want 5 after restart", got)
	}
	if uw2.CommitPlacement() {
		t.Fatal("CommitPlacement accepted a 6th placement past the cap")
	}
	// The advisory still reflects budget exhaustion without consuming anything.
	plan, err := uw2.Underwrite(context.Background(), uwMarket("KX6"), liquidBook(), goodEst(), "")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Approved {
		t.Fatalf("budget-exhausted placement approved: %+v", plan)
	}
	if plan.Reason != "hourly_budget_exhausted" {
		t.Fatalf("reason = %q, want hourly_budget_exhausted", plan.Reason)
	}
	if got := uw2.HourlyUsed(); got != 5 {
		t.Fatalf("hourly used changed to %d past the cap", got)
	}
}

// I4/§18.7: --uw-timeout fails open to static caps + UNDERWRITER_UNAVAILABLE
// banner — the pipeline never halts on an underwriter outage.
func TestUnderwriterTimeoutFailsOpen(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	slow := func(ctx context.Context, _ domain.Market, _ domain.Book, _ domain.CommunicatorEstimatePayload) (domain.UnderwritePlan, error) {
		select {
		case <-ctx.Done():
			return domain.UnderwritePlan{}, ctx.Err()
		case <-time.After(5 * time.Second):
			return domain.UnderwritePlan{Approved: true, Veto: "none", Reason: "late"}, nil
		}
	}
	uw := NewUnderwriter(UnderwriterOptions{Bus: bus, HourlyBudget: 5, Timeout: 20 * time.Millisecond,
		BudgetFile: filepath.Join(t.TempDir(), "uw.json"), Advisor: slow, MinDepth: 10})

	start := time.Now()
	plan, err := uw.Underwrite(context.Background(), uwMarket("KXTO"), liquidBook(), goodEst(), "c-1")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("fail-open did not return promptly: %v", elapsed)
	}
	if !plan.Approved || plan.MaxContracts != 3 {
		t.Fatalf("fail-open plan = %+v, want static caps (max 3)", plan)
	}
	if !uw.Unavailable() {
		t.Fatal("UNDERWRITER_UNAVAILABLE state not recorded")
	}
	seen := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvBanner {
				if pl, ok := ev.Payload.(domain.BannerPayload); ok && pl.Text == "UNDERWRITER_UNAVAILABLE" {
					seen = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("UNDERWRITER_UNAVAILABLE banner not emitted")
	}
}
