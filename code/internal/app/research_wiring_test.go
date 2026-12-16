package app

// M2-SPEC §5/§7 app wiring test: StartResearch with deterministic mock
// providers (0 network) drives a full research pass from the runtime wiring —
// research.read / verifier.verdict / communicator.estimate / underwrite.plan
// land on the bus with the shared correlation id, and the AGENTS tab renders.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/research"
)

type appMockLLM struct{}

func (appMockLLM) Name() string { return "mock-primary" }
func (appMockLLM) Complete(_ context.Context, prompt string) (string, error) {
	switch {
	case strings.Contains(prompt, "role=researcher"):
		return `{"p_raw":0.62}`, nil
	case strings.Contains(prompt, "role=verifier"):
		return `{"level":0.60,"confidence":0.85}`, nil
	case strings.Contains(prompt, "role=communicator"):
		return `{"probability":0.64,"confidence":0.95,"note":"wired"}`, nil
	}
	return "", errors.New("unknown role")
}

func TestStartResearchWiringEndToEnd(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "m2-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 256)

	conf := config.Resolved{
		Models:         config.Models{Primary: "mock-primary", CooldownS: 300},
		UWHourlyBudget: 5,
		UWTimeout:      10 * time.Second,
	}
	pl := research.NewPlane(research.PlaneOptions{
		Bus:        bus,
		Conf:       conf,
		BudgetFile: t.TempDir() + "/uw.json",
		Models:     []research.Provider{appMockLLM{}},
	})
	bid := 0.60
	books := map[string]domain.Book{"KXNFL-1": {YesBid: &bid, YesAsk: 0.64, YesSize: 20, NoSize: 20}}
	mkts := make(chan []domain.Market, 1)
	mkts <- []domain.Market{{Ticker: "KXNFL-1", Category: "Sports-NFL", Status: "active",
		CloseAt: time.Now().UTC().Add(2 * time.Hour)}} // pre-loaded: the plane's FIRST pass sees it
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt := StartResearch(ctx, bus, ResearchWiring{
		Plane: pl,
		Markets: func() []domain.Market {
			select {
			case ms := <-mkts:
				return ms
			default:
				return nil
			}
		},
		Books: func(tk string) (domain.Book, bool) { b, ok := books[tk]; return b, ok },
		Corr:  func(tk string) string { return "app-" + tk },
	})
	if rt.Plane == nil || rt.Agents == nil {
		t.Fatal("research runtime not wired")
	}

	sawRead, sawVerdict, sawComm, sawUW, sawAgents := false, false, false, false, false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !(sawRead && sawVerdict && sawComm && sawUW && sawAgents) {
		select {
		case ev := <-sub:
			if ev.CorrelationID != "app-KXNFL-1" {
				continue
			}
			switch ev.Type {
			case domain.EvResearchRead:
				if p, ok := ev.Payload.(domain.ResearchReadPayload); ok && p.PassID != "" && p.PromptHash != "" {
					sawRead = true
				}
			case domain.EvVerifierVerdict:
				sawVerdict = true
			case domain.EvCommunicatorEst:
				sawComm = true
			case domain.EvUnderwritePlan:
				sawUW = true
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
		if tuiAgentsShowRead(rt.Agents) {
			sawAgents = true
		}
	}
	if !sawRead || !sawVerdict || !sawComm || !sawUW {
		t.Fatalf("research pass incomplete: read=%v verdict=%v comm=%v uw=%v", sawRead, sawVerdict, sawComm, sawUW)
	}
	if !sawAgents {
		t.Fatalf("AGENTS tab not fed:\n%s", rt.Agents.Render())
	}
	if out := rt.Agents.Render(); !strings.Contains(out, "mock-primary") || !strings.Contains(out, "RESEARCH") {
		t.Fatalf("AGENTS render missing research pane/model:\n%s", out)
	}
}

// tuiAgentsShowRead reports whether the AGENTS view has a RESEARCH line
// (cheaply — via Render, since the view is a pure reducer).
func tuiAgentsShowRead(v interface{ Render() string }) bool {
	return strings.Contains(v.Render(), "pass=")
}
