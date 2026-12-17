//go:build replay

package replay

// §19.1 M6 replay gate — all seven normative assertions, the committed golden
// SHA-256 decision-sequence hashes (including DecideExit), and deterministic
// byte-identical re-runs. This test is gated under -tags=replay and wired in
// CI (.github/workflows/ci.yml).

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readGolden(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(raw))
}

func assertionMap(t *testing.T, rep Report) map[string]AssertionResult {
	t.Helper()
	out := map[string]AssertionResult{}
	for _, a := range rep.Assertions {
		out[a.ID] = a
	}
	return out
}

func TestReplayNormativeAssertions(t *testing.T) {
	// --- Scenario inputs: v1 historical fixtures + synthetic calibrated day ---
	for _, tc := range []struct {
		name       string
		docsDir    string
		manifest   string
		golden     string
		kind       string
		expectExit bool
	}{
		{"v1-historical", replayDocsDir, "", "golden_v1.sha256", "v1", false},
		{"synthetic", replayDocsDir, syntheticManifest, "golden_synthetic.sha256", "synthetic", true},
		{"v2-audit", replayDocsDir, v2AuditManifest, "golden_v2.sha256", "audit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := RunConfig{GoldenHash: readGolden(t, tc.golden)}
			var (
				rep1, rep2 Report
				err        error
			)
			if tc.manifest == "" {
				rep1, err = RunV1Fixtures(tc.docsDir, cfg)
				if err != nil {
					t.Fatal(err)
				}
				rep2, err = RunV1Fixtures(tc.docsDir, cfg)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				m, err := LoadManifest(tc.manifest)
				if err != nil {
					t.Fatal(err)
				}
				rc, err := m.Config()
				if err != nil {
					t.Fatal(err)
				}
				rc.GoldenHash = cfg.GoldenHash
				steps, err := stepsForManifest(m, tc.manifest, rc)
				if err != nil {
					t.Fatal(err)
				}
				rep1, err = RunScenario(rc, steps)
				if err != nil {
					t.Fatal(err)
				}
				rep2, err = RunScenario(rc, steps)
				if err != nil {
					t.Fatal(err)
				}
			}

			// a5. Determinism (I3): byte-identical serialized decision sequence
			// (covering both Decide and DecideExit) matching committed golden.
			b1, _ := json.Marshal(rep1.Decisions)
			b2, _ := json.Marshal(rep2.Decisions)
			if !bytes.Equal(b1, b2) {
				t.Fatalf("two independent runs differ:\n%s\n%s", b1, b2)
			}
			if rep1.GoldenHash != HashDecisions(rep1.Decisions) {
				t.Fatal("golden hash mismatch within run")
			}
			wantGolden := readGolden(t, tc.golden)
			if rep1.GoldenHash != wantGolden {
				t.Fatalf("golden hash = %s, committed = %s", rep1.GoldenHash, wantGolden)
			}
			as := assertionMap(t, rep1)
			if !as["determinism"].Pass {
				t.Fatalf("determinism assertion failed: %s", as["determinism"].Detail)
			}

			hasDecide, hasExit := false, false
			for _, d := range rep1.Decisions {
				switch d.Kind {
				case "decide":
					hasDecide = true
				case "exit":
					hasExit = true
				}
			}
			if !hasDecide {
				t.Fatal("decision sequence has no Decide records")
			}
			if tc.expectExit && !hasExit {
				t.Fatal("decision sequence golden hash does not cover DecideExit")
			}

			// All seven assertions must be present; applicable ones pass.
			for _, id := range []string{
				"noakamara_cap", "anti_martingale", "daily_caps",
				"calibrated_or_silent", "determinism", "ledger_survival",
				"positive_control",
			} {
				a, ok := as[id]
				if !ok {
					t.Fatalf("missing assertion %s", id)
				}
				if !a.Pass {
					t.Fatalf("assertion %s failed: %s", id, a.Detail)
				}
			}

			// a4. Calibrated-or-silent: v1 historical stream places 0 orders.
			if tc.kind == "v1" && rep1.AcceptedOrders != 0 {
				t.Fatalf("v1 stream accepted %d orders, want 0", rep1.AcceptedOrders)
			}

			// a6. Ledger survival: post-reload == pre-kill at every restart.
			if tc.kind != "audit" && len(rep1.RestartChecks) == 0 {
				t.Fatal("no simulated restart boundaries checked")
			}
			for _, rc := range rep1.RestartChecks {
				if !rc.Equal {
					t.Fatalf("ledger survival failed at %s: %s", rc.At, rc.Detail)
				}
			}

			// Structured JSON report round-trip to a fixture temp path.
			out := filepath.Join(t.TempDir(), tc.name+"_replay_report.json")
			if err := WriteReport(out, rep1); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			var decoded Report
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("report JSON invalid: %v", err)
			}
			if decoded.GoldenHash != wantGolden || len(decoded.Assertions) != 7 {
				t.Fatalf("report round-trip mismatch: %+v", decoded)
			}
		})
	}

	// --- Suite-level checks for all seven named assertions ---
	suite, err := RunSuite(replayDocsDir, syntheticManifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(suite.Assertions) != 7 {
		t.Fatalf("suite assertions = %d, want 7", len(suite.Assertions))
	}
	byID := map[string]AssertionResult{}
	for _, a := range suite.Assertions {
		byID[a.ID] = a
		if !a.Pass {
			t.Fatalf("suite assertion %s failed: %s", a.ID, a.Detail)
		}
	}
	// a1. NOAKAMARA cap across restart boundaries (non-vacuous on synthetic).
	if !byID["noakamara_cap"].Pass {
		t.Fatal("NOAKAMARA cap assertion failed")
	}
	// a2. Anti-martingale AND rule.
	if !byID["anti_martingale"].Pass {
		t.Fatal("anti-martingale assertion failed")
	}
	// a3. Daily caps.
	if !byID["daily_caps"].Pass {
		t.Fatal("daily caps assertion failed")
	}
	// a4. Calibrated-or-silent.
	if !byID["calibrated_or_silent"].Pass {
		t.Fatal("calibrated-or-silent assertion failed")
	}
	// a5. Determinism + golden fixtures.
	if !byID["determinism"].Pass {
		t.Fatal("determinism assertion failed")
	}
	// a6. Ledger survival.
	if !byID["ledger_survival"].Pass {
		t.Fatal("ledger survival assertion failed")
	}
	// a7. Positive control: synthetic calibrated day accepts a clean in-caps order.
	if !byID["positive_control"].Pass {
		t.Fatal("positive control assertion failed")
	}
	synthReport := suite.Reports[1]
	cleanAccepted := false
	for _, d := range synthReport.Decisions {
		if d.Kind == "decide" && d.Action == "BUY" && d.GateFail == 0 &&
			strings.Contains(d.Ticker, "CLEAN-1") && d.Size > 0 && d.Size <= 3 {
			cleanAccepted = true
		}
	}
	if !cleanAccepted {
		t.Fatal("synthetic positive control did not accept a clean in-caps order")
	}
}

// stepsForManifest mirrors RunManifest's fixture resolution so tagged tests can
// inject a committed golden hash into the config.
func stepsForManifest(m *Manifest, path string, cfg RunConfig) ([]Step, error) {
	if len(m.Steps) > 0 {
		return m.StepsFromManifest(), nil
	}
	if p := m.FixturePaths["audit_jsonl"]; p != "" {
		abs := p
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(filepath.Dir(path), p)
		}
		events, err := LoadAuditJSONL(abs)
		if err != nil {
			return nil, err
		}
		return StepsFromAudit(events, cfg)
	}
	if p := m.FixturePaths["orders_csv"]; p != "" {
		dir := filepath.Dir(path)
		if d := m.FixturePaths["docs_dir"]; d != "" {
			dir = d
			if !filepath.IsAbs(dir) {
				dir = filepath.Join(filepath.Dir(path), d)
			}
		}
		fx, err := LoadV1Fixtures(dir)
		if err != nil {
			return nil, err
		}
		return BuildV1Steps(fx), nil
	}
	return nil, os.ErrNotExist
}
