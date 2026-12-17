package replay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kalshi-v2/internal/domain"
)

const (
	replayDocsDir     = "../../../docs"
	syntheticManifest = "testdata/synthetic_calibrated_day.json"
	v2AuditManifest   = "testdata/v2_audit_manifest.json"
)

func TestV1FixturesParseAndZeroOrders(t *testing.T) {
	fx, err := LoadV1Fixtures(replayDocsDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(fx.Orders) != 55 || len(fx.Settlements) != 10 {
		t.Fatalf("v1 rows orders=%d settles=%d, want 55/10", len(fx.Orders), len(fx.Settlements))
	}
	if fx.RawOrders != 55 || fx.RawSettlements != 10 || fx.RawPositions != 3 {
		t.Fatalf("raw_exchange counts = %d/%d/%d, want 55/10/3",
			fx.RawOrders, fx.RawSettlements, fx.RawPositions)
	}
	if fx.RawBalance < 5.5 || fx.RawBalance > 5.6 {
		t.Fatalf("raw balance = %v, want 5.532", fx.RawBalance)
	}
	steps := BuildV1Steps(fx)
	restarts := 0
	for _, s := range steps {
		if s.Kind == StepRestart {
			restarts++
		}
	}
	if restarts == 0 {
		t.Fatal("v1 replay must insert simulated restart boundaries")
	}

	rep, err := RunV1Fixtures(replayDocsDir, RunConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.AcceptedOrders != 0 || rep.AcceptedContracts != 0 {
		t.Fatalf("v1 stream accepted %d orders / %.0f contracts, want 0", rep.AcceptedOrders, rep.AcceptedContracts)
	}
	if rep.GoldenHash == "" {
		t.Fatal("v1 golden hash empty")
	}
	if len(rep.Assertions) != 7 {
		t.Fatalf("assertions = %d, want 7", len(rep.Assertions))
	}
	for _, a := range rep.Assertions {
		if !a.Pass {
			t.Fatalf("v1 assertion %s failed: %s", a.ID, a.Detail)
		}
	}
	// The v1 stream carries uncalibrated lanes -> gate 3 must deny every offer.
	if len(rep.Decisions) != len(fx.Orders) {
		t.Fatalf("v1 decisions = %d, want %d", len(rep.Decisions), len(fx.Orders))
	}
	for _, d := range rep.Decisions {
		if d.Kind != "decide" || d.Action != "SKIP" || d.GateFail != 3 {
			t.Fatalf("v1 decision not gate-3 skip: %+v", d)
		}
	}
	// v1 settlements still feed forward-only calibration records (10 rows).
	calN := 0
	for _, lane := range rep.Calibration {
		calN += lane.ForwardN
	}
	if calN != len(fx.Settlements) {
		t.Fatalf("v1 forward calibration records = %d, want %d", calN, len(fx.Settlements))
	}
}

func TestSyntheticPositiveControlDay(t *testing.T) {
	rep, err := RunManifest(syntheticManifest)
	if err != nil {
		t.Fatal(err)
	}
	if rep.AcceptedOrders == 0 {
		t.Fatal("positive control day accepted zero orders")
	}
	hasDecide, hasExit := false, false
	cleanAccepted, noakAccepted := 0, 0.0
	exitBookSeq := int64(-1)
	for _, d := range rep.Decisions {
		if d.Kind == "decide" {
			hasDecide = true
		}
		if d.Kind == "exit" {
			hasExit = true
			exitBookSeq = d.BookSeq
		}
		if d.Kind == "decide" && d.Action == "BUY" && d.GateFail == 0 {
			if strings.Contains(d.Ticker, "NOAKAMARA41-12") {
				noakAccepted += d.Size
			}
			if strings.Contains(d.Ticker, "CLEAN-1") {
				cleanAccepted++
			}
		}
	}
	if !hasDecide || !hasExit {
		t.Fatalf("synthetic decisions missing decide/exit: decide=%v exit=%v", hasDecide, hasExit)
	}
	if cleanAccepted == 0 {
		t.Fatal("clean positive-control order was not accepted")
	}
	if noakAccepted > 3 {
		t.Fatalf("NOAKAMARA accepted %.0f > 3", noakAccepted)
	}
	if exitBookSeq != 30 {
		t.Fatalf("DecideExit BookSeq = %d, want 30", exitBookSeq)
	}
	for _, a := range rep.Assertions {
		if !a.Pass {
			t.Fatalf("synthetic assertion %s failed: %s", a.ID, a.Detail)
		}
	}
	if len(rep.RestartChecks) < 2 {
		t.Fatalf("restart checks = %d, want >=2", len(rep.RestartChecks))
	}
}

func TestV2AuditForcedBookMatching(t *testing.T) {
	events, err := LoadAuditJSONL("testdata/v2_audit_day.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := events[1].Payload.(domain.ResearchReadPayload); !ok {
		t.Fatalf("research.read payload not typed: %T", events[1].Payload)
	}
	if _, ok := events[0].Payload.(domain.BookRecordPayload); !ok {
		t.Fatalf("book.record payload not typed: %T", events[0].Payload)
	}
	// Periodic book.record (seq 1) is never eligible.
	if _, ok, _ := FindForcedBook(events, "c-v2-1", 1); ok {
		t.Fatal("periodic book.record matched forced lookup")
	}
	// Forced book.record matched by correlation_id + BookSeq.
	b, ok, err := FindForcedBook(events, "c-v2-1", 7)
	if err != nil || !ok {
		t.Fatalf("forced book lookup ok=%v err=%v", ok, err)
	}
	if b.Seq != 7 || b.YesBid == nil || *b.YesBid != 0.48 || b.YesAsk != 0.50 {
		t.Fatalf("forced book payload wrong: %+v", b)
	}
	// BookSeq cross-check mismatch is an error, not a silent fallback.
	if _, _, err := FindForcedBook(events, "c-v2-1", 999); err == nil {
		t.Fatal("book seq mismatch not reported")
	}

	rep, err := RunManifest(v2AuditManifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Decisions) != 2 {
		t.Fatalf("v2 decisions = %d, want 2 (decide+exit)", len(rep.Decisions))
	}
	d0, d1 := rep.Decisions[0], rep.Decisions[1]
	if d0.Kind != "decide" || d0.BookSeq != 7 || d0.Action != "BUY" || d0.MaxPrice != 0.50 {
		t.Fatalf("v2 decide did not use forced book seq7: %+v", d0)
	}
	if d1.Kind != "exit" || d1.BookSeq != 9 || d1.Action != "MARKET" || d1.Reason != "take_profit" {
		t.Fatalf("v2 exit did not use forced book seq9: %+v", d1)
	}
	for _, a := range rep.Assertions {
		if !a.Pass {
			t.Fatalf("v2 audit assertion %s failed: %s", a.ID, a.Detail)
		}
	}
}

func TestDeterministicReportAndAtomicWrite(t *testing.T) {
	r1, err := RunManifest(syntheticManifest)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := RunManifest(syntheticManifest)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := json.Marshal(r1)
	b2, _ := json.Marshal(r2)
	if string(b1) != string(b2) {
		t.Fatal("two independent runs produced different serialized reports")
	}
	if r1.GoldenHash != r2.GoldenHash || r1.GoldenHash == "" {
		t.Fatalf("golden hashes differ/empty: %q vs %q", r1.GoldenHash, r2.GoldenHash)
	}
	if r1.GoldenHash != HashDecisions(r1.Decisions) {
		t.Fatal("report golden hash does not match decisions")
	}
	path := filepath.Join(t.TempDir(), "replay_report.json")
	if err := WriteReport(path, r1); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var back Report
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("report JSON invalid: %v", err)
	}
	if back.GoldenHash != r1.GoldenHash || len(back.Assertions) != 7 {
		t.Fatalf("report round-trip mismatch: %+v", back)
	}
}

func TestRunSuite(t *testing.T) {
	suite, err := RunSuite(replayDocsDir, syntheticManifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(suite.Reports) != 2 || len(suite.Assertions) != 7 {
		t.Fatalf("suite shape reports=%d assertions=%d", len(suite.Reports), len(suite.Assertions))
	}
	for _, a := range suite.Assertions {
		if !a.Pass {
			t.Fatalf("suite assertion %s failed: %s", a.ID, a.Detail)
		}
	}
	if suite.GoldenHash == "" || len(suite.Scenarios) != 2 {
		t.Fatalf("suite golden/scenarios missing: %+v", suite)
	}
}
