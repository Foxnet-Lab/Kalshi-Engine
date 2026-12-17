package replay

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runCLIForTest(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errB bytes.Buffer
	code := RunCLI(args, &out, &errB)
	return code, out.String(), errB.String()
}

func TestRunCLIVerifyGolden(t *testing.T) {
	code, out, errB := runCLIForTest(t, "--verify-golden")
	if code != 0 {
		t.Fatalf("--verify-golden exit=%d stderr=%s\n%s", code, errB, out)
	}
	for _, want := range []string{
		"KALSHI REPLAY", "steps replayed", "fills", "settlements",
		"net PnL", "Brier", "ROI", "golden SHA-256",
		V1GoldenHash, "PASS",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("human output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "FAIL") {
		t.Fatalf("passing replay printed FAIL:\n%s", out)
	}
}

func TestRunCLIJSON(t *testing.T) {
	code, out, errB := runCLIForTest(t, "--json")
	if code != 0 {
		t.Fatalf("--json exit=%d stderr=%s", code, errB)
	}
	var rep CLIOutput
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, out)
	}
	if rep.GoldenHash != V1GoldenHash || !rep.GoldenMatch {
		t.Fatalf("golden mismatch in JSON: %+v", rep)
	}
	if rep.Verdict != "PASS" {
		t.Fatalf("verdict = %q, want PASS", rep.Verdict)
	}
	if rep.StepCounts.Total == 0 || rep.StepCounts.Decide == 0 || rep.StepCounts.Settle == 0 {
		t.Fatalf("step counts incomplete: %+v", rep.StepCounts)
	}
	if rep.StepsReplayed != rep.StepCounts.Total {
		t.Fatalf("steps_replayed %d != total %d", rep.StepsReplayed, rep.StepCounts.Total)
	}
	if rep.Settlements != 10 || rep.Orders != 55 || rep.Fills == 0 {
		t.Fatalf("fixture summary wrong: orders=%d fills=%d settlements=%d", rep.Orders, rep.Fills, rep.Settlements)
	}
	if rep.AcceptedOrders != 0 {
		t.Fatalf("v1 replay accepted orders = %d, want 0", rep.AcceptedOrders)
	}
	if len(rep.Assertions) != 7 {
		t.Fatalf("assertions = %d, want 7", len(rep.Assertions))
	}
	for _, a := range rep.Assertions {
		if !a.Pass {
			t.Fatalf("assertion %s failed: %s", a.ID, a.Detail)
		}
	}
	// Required machine-readable fields present as JSON keys.
	for _, key := range []string{`"step_counts"`, `"pnl"`, `"brier"`, `"roi"`, `"golden_hash"`, `"report"`} {
		if !strings.Contains(out, key) {
			t.Fatalf("JSON output missing key %s", key)
		}
	}
}

func TestRunCLIBadFlagExit2(t *testing.T) {
	code, _, errB := runCLIForTest(t, "--definitely-not-a-flag")
	if code != 2 {
		t.Fatalf("bad flag exit=%d, want 2 (stderr=%s)", code, errB)
	}
	if strings.TrimSpace(errB) == "" {
		t.Fatal("bad flag produced no stderr")
	}
	code, _, _ = runCLIForTest(t, "--csv", filepath.Join(t.TempDir(), "missing.csv"))
	if code != 2 {
		t.Fatalf("missing csv exit=%d, want 2", code)
	}
}

func TestRunCLIDeterministicOutput(t *testing.T) {
	for _, args := range [][]string{{}, {"--json"}, {"--verify-golden"}} {
		c1, o1, e1 := runCLIForTest(t, args...)
		c2, o2, e2 := runCLIForTest(t, args...)
		if c1 != c2 || c1 != 0 {
			t.Fatalf("args %v exit codes %d/%d stderr=%s/%s", args, c1, c2, e1, e2)
		}
		if o1 != o2 {
			t.Fatalf("args %v produced non-deterministic output:\n---1---\n%s\n---2---\n%s", args, o1, o2)
		}
	}
}

func TestRunCLIGoldenMismatchExit1(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(replayDocsDir, "trade-orders-24h.csv"))
	if err != nil {
		t.Fatal(err)
	}
	// Change a ticker so the decision sequence (and therefore golden hash)
	// legitimately differs while the CSV remains valid.
	mutated := strings.Replace(string(raw), "KXNFLTOTAL-26DEC19CHIBUF-47", "KXNFLTOTAL-26DEC19MUTATED-47", 1)
	path := filepath.Join(t.TempDir(), "trade-orders-24h.csv")
	if err := os.WriteFile(path, []byte(mutated), 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, errB := runCLIForTest(t, "--verify-golden", "--csv", path)
	if code != 1 {
		t.Fatalf("golden mismatch exit=%d, want 1 (stderr=%s)", code, errB)
	}
	if !strings.Contains(out, "FAIL") {
		t.Fatalf("mismatch output did not print FAIL:\n%s", out)
	}
}

func TestEmbeddedV1FixtureMatchesGolden(t *testing.T) {
	fx, err := embeddedV1Fixtures()
	if err != nil {
		t.Fatal(err)
	}
	if len(fx.Orders) != 55 || len(fx.Settlements) != 10 {
		t.Fatalf("embedded fixture rows = %d/%d, want 55/10", len(fx.Orders), len(fx.Settlements))
	}
	rep, err := RunScenario(RunConfig{Name: "embedded", Kind: "v1"}, BuildV1Steps(fx))
	if err != nil {
		t.Fatal(err)
	}
	if rep.GoldenHash != V1GoldenHash {
		t.Fatalf("embedded golden = %s, want %s", rep.GoldenHash, V1GoldenHash)
	}
}
