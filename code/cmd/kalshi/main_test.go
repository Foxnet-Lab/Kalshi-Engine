package main

// M4H2-AUD-01 boot/wiring test: the full --m1 --m2 binary (built once in
// TestMain) booted against an httptest API + Websocket mock with a writable
// temp ledger must reach "m2: research plane online" AND "m2b: memory plane
// online" WITHOUT blocking, then shut down cleanly (exit 0) on SIGTERM —
// proving Feeds.Start runs in its own goroutine (no synchronous boot deadlock)
// and the P3-cadence batching loop parks instead of spinning.

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	_ "modernc.org/sqlite"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/research"
)

var bootBin string

// embeddingRequests counts accidental calls to the hosted embeddings endpoint.
// The default deterministic provider must make ZERO requests.
var embeddingRequests atomic.Int64

func TestMain(m *testing.M) {
	tmp, err := os.MkdirTemp("", "kalshi-boot-test")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	bootBin = filepath.Join(tmp, "kalshi_boot")
	args := []string{"build"}
	if testRaceEnabled {
		args = append(args, "-race")
	}
	args = append(args, "-o", bootBin, ".")
	if err := exec.Command("go", args...).Run(); err != nil {
		fmt.Fprintf(os.Stderr, "build kalshi: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(tmp)
	os.Exit(code)
}

// api returns a fake exchange serving every boot/M1 REST endpoint the runtime
// touches plus a Websocket handshake endpoint used by the market WS.
func api(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	respond := func(w http.ResponseWriter, body string) {
		w.Header().Set("X-RateLimit-Limit", "200")
		w.Header().Set("X-RateLimit-Remaining", "180")
		w.Header().Set("X-RateLimit-Reset", "1")
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, body)
	}
	// Board / events walk (openapi EventData/Market shape).
	mux.HandleFunc("/trade-api/v2/events", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"events":[{"event_ticker":"KXE-26DEC17","series_ticker":"KXS","title":"Test event","category":"Sports-NFL",
			"markets":[{"ticker":"KXA","title":"Will X","status":"active","close_time":"2026-12-17T23:00:00Z",
			"rules_primary":"line","rules_secondary":"pts"}]}],"milestones":[],"cursor":""}`)
	})
	mux.HandleFunc("/trade-api/v2/markets", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"markets":[{"ticker":"KXA","status":"active"}]}`)
	})
	mux.HandleFunc("/trade-api/v2/markets/orderbooks", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"orderbooks":[]}`)
	})
	mux.HandleFunc("/trade-api/v2/markets/KXA/orderbook", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"orderbook":{"yes_bid":[{"price":"52","size":"100"}],"no_bid":[{"price":"44","size":"100"}]}}`)
	})
	mux.HandleFunc("/trade-api/v2/portfolio/positions", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"cursor":"","market_positions":[{"ticker":"KXA","position_fp":"0.00","market_exposure_dollars":"0.00","total_traded_dollars":"0.00"}]}`)
	})
	mux.HandleFunc("/trade-api/v2/portfolio/fills", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"cursor":"","fills":[{"trade_id":"t-1","ticker":"KXA","count_fp":"0.00","yes_price_dollars":"0.00","created_time":"2026-12-17T10:00:00Z"}]}`)
	})
	mux.HandleFunc("/trade-api/v2/portfolio/settlements", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"cursor":"","settlements":[{"ticker":"KXA","value_dollars":"1.00"}]}`)
	})
	mux.HandleFunc("/trade-api/v2/portfolio/balance", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"balance_dollars":"100.00"}`)
	})
	mux.HandleFunc("/trade-api/v2/portfolio/orders", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"cursor":"","orders":[{"order_id":"o-1","ticker":"KXA","status":"canceled"}]}`)
	})
	// §12.3: List Non-Default Endpoint Costs — an EMPTY list is by design.
	mux.HandleFunc("/trade-api/v2/account/endpoint_costs", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"default_cost":10,"endpoint_costs":[]}`)
	})
	mux.HandleFunc("/trade-api/v2/account/limits", func(w http.ResponseWriter, r *http.Request) {
		respond(w, `{"usage_tier":"basic"}`)
	})
	// v2.9 §15.9: must NEVER be reached under --embed-provider deterministic.
	mux.HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		embeddingRequests.Add(1)
		http.Error(w, "unexpected embeddings call under deterministic provider", http.StatusInternalServerError)
	})
	mux.HandleFunc("/trade-api/ws/v2", func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Read the client's signed handshake/keepalive frames and idle — the
		// hub works fine with an empty stream.
		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func writeKey(t *testing.T, dir string) string {
	t.Helper()
	priv := ed25519Priv(t)
	der := x509PKCS8(t, priv)
	path := filepath.Join(dir, "k.pem")
	_ = os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600)
	return path
}

func ed25519Priv(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return priv
}

func x509PKCS8(t *testing.T, priv ed25519.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func TestM2BootReachesOnline(t *testing.T) {
	srv := api(t)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/trade-api/ws/v2"

	dir := t.TempDir()
	key := writeKey(t, dir)
	memDB := filepath.Join(dir, "memory.db")
	audit := filepath.Join(dir, "audit")
	riskFile := filepath.Join(dir, "risk_state.json")

	cmd := exec.Command(bootBin,
		"--m1", "--m2",
		"--base", srv.URL,
		"--key-id", "boot-test",
		"--key-file", key,
		"--ws-url", wsURL,
		"--ws-probe=false",
		"--memory-db", memDB,
		"--audit-dir", audit,
		"--risk-file", riskFile,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill() // never leak a stuck child on failure
	}()

	// Continuously drain both pipes into a race-safe buffer.
	var outMu sync.Mutex
	var outBuf strings.Builder
	drain := func(r io.Reader) {
		buf := make([]byte, 4096)
		for {
			n, err := r.Read(buf)
			if n > 0 {
				outMu.Lock()
				outBuf.Write(buf[:n])
				outMu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}
	go drain(stdout)
	go drain(stderr)
	output := func() string {
		outMu.Lock()
		defer outMu.Unlock()
		return outBuf.String()
	}

	// Poll until both boot markers appear (hard deadline).
	saw := ""
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		saw = output()
		if strings.Contains(saw, "m2: research plane online") && strings.Contains(saw, "m2b: memory plane online") {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(saw, "m2: research plane online") || !strings.Contains(saw, "m2b: memory plane online") {
		t.Fatalf("boot did not reach both online markers; output:\n%s", saw)
	}

	// Clean shutdown on SIGTERM with exit code 0.
	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case werr := <-done:
		if werr != nil {
			t.Fatalf("clean shutdown failed: %v (output:\n%s)", werr, output())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("process did not exit after SIGTERM (output:\n%s)", output())
	}
}

// TestDefaultDeterministicBootAndSIGTERM (v2.9 §15.9/§15.10, -race): the
// default --embed-provider deterministic boots the M1/M2/M2b engine with
// vector_version 1.0 and NO embed worker/network calls, even when a
// FREEINFERENCE_API_KEY is present, then exits 0 on SIGTERM.
func TestDefaultDeterministicBootAndSIGTERM(t *testing.T) {
	srv := api(t)
	embeddingRequests.Store(0)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/trade-api/ws/v2"

	dir := t.TempDir()
	key := writeKey(t, dir)
	memDB := filepath.Join(dir, "memory.db")
	auditDir := filepath.Join(dir, "audit")
	riskFile := filepath.Join(dir, "risk_state.json")

	cmd := exec.Command(bootBin,
		"--m1", "--m2",
		"--base", srv.URL,
		"--key-id", "deterministic-boot-test",
		"--key-file", key,
		"--ws-url", wsURL,
		"--ws-probe=false",
		"--memory-db", memDB,
		"--audit-dir", auditDir,
		"--risk-file", riskFile,
	)
	// A key/base URL are present but --embed-provider was not set: the default
	// must still be deterministic. If the worker wrongly starts, calls would
	// hit the /v1/embeddings handler (or external host) instead of staying 0.
	cmd.Env = append(os.Environ(),
		"FREEINFERENCE_API_KEY=test-key-must-not-be-used",
		"KALSHI_EMBED_BASE_URL="+srv.URL+"/v1",
		"KALSHI_EMBED_PROVIDER=",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()

	var outMu sync.Mutex
	var outBuf strings.Builder
	drain := func(r io.Reader) {
		buf := make([]byte, 4096)
		for {
			n, err := r.Read(buf)
			if n > 0 {
				outMu.Lock()
				outBuf.Write(buf[:n])
				outMu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}
	go drain(stdout)
	go drain(stderr)
	output := func() string {
		outMu.Lock()
		defer outMu.Unlock()
		return outBuf.String()
	}

	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		saw := output()
		if strings.Contains(saw, "m2b: memory plane online") &&
			strings.Contains(saw, "embed: provider=deterministic vector_version=1.0 worker=disabled") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	saw := output()
	if !strings.Contains(saw, "m2b: memory plane online") ||
		!strings.Contains(saw, "embed: provider=deterministic vector_version=1.0 worker=disabled") {
		t.Fatalf("deterministic boot markers missing; output:\n%s", saw)
	}

	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case werr := <-done:
		if werr != nil {
			t.Fatalf("clean deterministic SIGTERM shutdown failed: %v (output:\n%s)", werr, output())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("process did not exit after SIGTERM (output:\n%s)", output())
	}
	if n := embeddingRequests.Load(); n != 0 {
		t.Fatalf("deterministic default made %d embeddings network calls, want 0", n)
	}
}

func TestReplaySubcommandVerifyGolden(t *testing.T) {
	out, err := exec.Command(bootBin, "replay", "--verify-golden").CombinedOutput()
	if err != nil {
		t.Fatalf("kalshi replay --verify-golden failed: %v\n%s", err, string(out))
	}
	const wantGolden = "934739fe764b7db3f01bbf56ca3e980e0bd19aa480a3c0e9ec8a1ca8aaaf3548"
	if !strings.Contains(string(out), "verdict") || !strings.Contains(string(out), "PASS") ||
		!strings.Contains(string(out), wantGolden) {
		t.Fatalf("unexpected replay output (want verdict PASS + golden %s):\n%s", wantGolden, string(out))
	}
}

// PROVIDERS-MERGE S1: modelsUseProvider matches a bare provider id against
// "<providerID>/<remoteModel>" modelRefs (prefix), plus exact refs.
func TestModelsUseProviderPrefix(t *testing.T) {
	m := config.Models{
		Primary: "freeinference/deepseek-v4-flash",
		Ladder:  []string{"openrouter/google/gemma-4-31b-it:free"},
	}
	if !modelsUseProvider(m, "freeinference") {
		t.Fatal("freeinference/deepseek-v4-flash must match provider freeinference")
	}
	if !modelsUseProvider(m, "openrouter") {
		t.Fatal("openrouter/google/gemma-4-31b-it:free must match provider openrouter")
	}
	if modelsUseProvider(m, "google") {
		t.Fatal("google provider must not match")
	}
	if !modelsUseProvider(m, "freeinference/deepseek-v4-flash") {
		t.Fatal("exact model ref must still match")
	}
	// An openrouter ref does NOT match the freeinference provider (no false
	// prefix: "openrouter/..." is not "freeinference/...").
	m2 := config.Models{Primary: "openrouter/google/gemma-4-31b-it:free"}
	if modelsUseProvider(m2, "freeinference") {
		t.Fatal("openrouter ref must NOT match freeinference")
	}
	if !modelsUseProvider(m2, "openrouter") {
		t.Fatal("openrouter ref must match openrouter")
	}
	if modelsUseProvider(m2, "openrouter/google/gemma-4-31b-it") {
		t.Fatal("a longer model name must not prefix-match a shorter ref")
	}
}

// PROVIDERS-MERGE: buildLLMProviders builds only keyed providers (full
// modelRef names), lists unkeyed refs as skipped, and never leaks keys into
// KeyValues().
func TestBuildLLMProvidersPartialKeys(t *testing.T) {
	const keyOR = "sk-or-SECRET-111"
	const keyFI = "sk-fi-SECRET-222"
	cfg := config.Resolved{
		Models: config.Models{
			Primary: "openrouter/google/gemma-4-31b-it:free",
			Ladder: []string{
				"freeinference/deepseek-v4-flash",
				"google/gemini-2.5-pro",
				"opencode_go/gpt-5-mini",
			},
			Providers: map[string]config.ModelProviderCfg{
				"openrouter":    {BaseURL: "https://openrouter.ai/api/v1", APIKey: keyOR, MaxInflight: 4},
				"freeinference": {BaseURL: "https://freeinference.org/v1", APIKey: keyFI, MaxInflight: 1},
				"google":        {BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", APIKey: "", MaxInflight: 4},
				"opencode_zen":  {BaseURL: "https://opencode.ai/inference/openai/v1", APIKey: "", MaxInflight: 4},
				"opencode_go":   {BaseURL: "https://opencode.ai/zen/go/v1", APIKey: "", MaxInflight: 4},
			},
		},
	}
	provs, skipped := buildLLMProviders(cfg)
	if len(provs) != 2 {
		t.Fatalf("providers = %d, want 2 (only keyed providers)", len(provs))
	}
	if provs[0].Name() != "openrouter/google/gemma-4-31b-it:free" {
		t.Fatalf("provider[0].Name() = %q", provs[0].Name())
	}
	if provs[1].Name() != "freeinference/deepseek-v4-flash" {
		t.Fatalf("provider[1].Name() = %q", provs[1].Name())
	}
	if len(skipped) != 2 {
		t.Fatalf("skipped = %v, want the 2 unkeyed refs", skipped)
	}
	skipSet := map[string]bool{}
	for _, s := range skipped {
		skipSet[s] = true
	}
	if !skipSet["google/gemini-2.5-pro"] || !skipSet["opencode_go/gpt-5-mini"] {
		t.Fatalf("skipped = %v", skipped)
	}
	// Zero keys leak into the boot key=value dump.
	for k, v := range cfg.KeyValues() {
		if strings.Contains(v, keyOR) || strings.Contains(v, keyFI) ||
			strings.Contains(v, "SECRET-111") || strings.Contains(v, "SECRET-222") {
			t.Fatalf("API key leaked into KeyValues()[%q] = %q", k, v)
		}
	}
}

// WIRE-MERGE: buildWebProviders registers all six env-keyed adapters and
// returns an empty map when no key is present (never logs keys).
func TestBuildWebProvidersAllSix(t *testing.T) {
	if got := len(buildWebProviders()); got != 0 {
		t.Fatalf("no-env providers = %d, want 0", got)
	}
	t.Setenv("EXA_API_KEY", "k-exa")
	t.Setenv("LINKUP_API_KEY", "k-linkup")
	t.Setenv("TINYFISH_API_KEY", "k-tinyfish")
	t.Setenv("BRAVE_API_KEY", "k-brave")
	t.Setenv("TAVILY_API_KEY", "k-tavily")
	t.Setenv("SERPER_API_KEY", "k-serper")
	got := buildWebProviders()
	for _, want := range []string{"web.exa", "web.linkup", "web.tinyfish", "web.brave", "web.tavily", "web.serper"} {
		if got[want] == nil {
			t.Fatalf("provider %s not registered with its key set", want)
		}
	}
	if len(got) != 6 {
		t.Fatalf("providers = %d, want 6: %v", len(got), keysOfWeb(got))
	}
}

func keysOfWeb(m map[string]research.WebProvider) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// llmAdvisorFakeProvider is a router provider that records whether its
// Complete was reached (the LLM underwriter advisor interrogation).
type llmAdvisorFakeProvider struct {
	calls *atomic.Bool
}

func (p *llmAdvisorFakeProvider) Name() string { return "fake" }

func (p *llmAdvisorFakeProvider) Complete(_ context.Context, _ string) (string, error) {
	if p.calls != nil {
		p.calls.Store(true)
	}
	return `{"approved":true,"veto":"none","max_contracts":2,"max_price":0.55,"reason":"wire-test"}`, nil
}

func floatPtr(v float64) *float64 { return &v }

// TestPlaneEnableLLMAdvisor (WIRE-MERGE): EnableLLMAdvisor: true engages the
// I4 LLM underwriter advisor (the registered model is interrogated during
// Underwrite); false keeps the deterministic advisory core (no router call).
func TestPlaneEnableLLMAdvisor(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "r")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()

	run := func(enable bool) bool {
		called := &atomic.Bool{}
		pl := research.NewPlane(research.PlaneOptions{
			Bus: bus,
			Conf: config.Resolved{
				UWHourlyBudget: 5,
				UWTimeout:      10 * time.Second,
				Models:         config.Models{Primary: "fake"},
			},
			Models:           []research.Provider{&llmAdvisorFakeProvider{calls: called}},
			EnableLLMAdvisor: enable,
		})
		mkt := domain.Market{Ticker: "KXT", Series: "KXS", Category: "Sports-NFL", Status: "active", CloseAt: time.Now().UTC().Add(time.Hour)}
		book := domain.Book{YesBid: floatPtr(0.5), YesAsk: 0.55, YesSize: 100, NoSize: 100}
		est := domain.CommunicatorEstimatePayload{Probability: 0.5, Confidence: 0.8}
		_, _ = pl.UW.Underwrite(context.Background(), mkt, book, est, "c-wire")
		return called.Load()
	}

	if !run(true) {
		t.Fatal("EnableLLMAdvisor=true did not engage the LLM advisor (router never called)")
	}
	if run(false) {
		t.Fatal("EnableLLMAdvisor=false called the router — advisor must stay deterministic")
	}
}

// SIM-MERGE §2: `kalshi sim snapshot` captures a WAL SQLite memory.db + audit
// JSONL into an isolated dir, emits the manifest, and hard-fails on overlap.
func TestSimSnapshotSubcommand(t *testing.T) {
	base := t.TempDir()
	auditDir := filepath.Join(base, "audit")
	dataDir := filepath.Join(base, "data")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	line := `{"v":1,"ts":"2026-12-18T10:00:00Z","run_id":"run-soak","correlation_id":"c-1","agent":"bookhub","type":"book.record","ticker":"KXA","payload":{"seq":1,"yes_ask":0.5,"depth":10,"sampler":"forced","correlation_id":"c-1"}}` + "\n"
	if err := os.WriteFile(filepath.Join(auditDir, "2026-12-18.jsonl"), []byte(line), 0o644); err != nil {
		t.Fatal(err)
	}
	memPath := filepath.Join(dataDir, "memory.db")
	db, err := sql.Open("sqlite", memPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"PRAGMA journal_mode=WAL",
		"CREATE TABLE vector_records(id INTEGER PRIMARY KEY AUTOINCREMENT, domain TEXT)",
		"INSERT INTO vector_records(domain) VALUES ('sports.nfl')",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%q: %v", q, err)
		}
	}
	_ = db.Close()
	baseline := filepath.Join(base, "baseline.json")
	if err := os.WriteFile(baseline, []byte(`{"source_run_id":"run-soak","source_commit":"deadbeef"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(base, "snap")
	cmd := exec.Command(bootBin, "sim", "snapshot",
		"--from-audit-dir", auditDir,
		"--from-memory-db", memPath,
		"--from-baseline", baseline,
		"--out", outDir, "--json")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sim snapshot failed: %v\n%s", err, out)
	}
	var man struct {
		SchemaVersion  string `json:"schema_version"`
		DemoOnly       bool   `json:"demo_only"`
		EventCount     int    `json:"event_count"`
		VectorCount    int    `json:"vector_count"`
		AuditSHA256    string `json:"audit_sha256"`
		MemoryDBSHA256 string `json:"memory_db_sha256"`
	}
	if err := json.Unmarshal(out, &man); err != nil {
		t.Fatalf("manifest JSON: %v\n%s", err, out)
	}
	if man.SchemaVersion != "v2.10" || !man.DemoOnly || man.EventCount != 1 || man.VectorCount != 1 ||
		len(man.AuditSHA256) != 64 || len(man.MemoryDBSHA256) != 64 {
		t.Fatalf("manifest = %+v", man)
	}

	// Path overlap (--out inside --from-audit-dir) must hard-fail non-zero.
	bad := exec.Command(bootBin, "sim", "snapshot",
		"--from-audit-dir", auditDir,
		"--from-memory-db", memPath,
		"--from-baseline", baseline,
		"--out", filepath.Join(auditDir, "snap"))
	if bout, err := bad.CombinedOutput(); err == nil {
		t.Fatalf("overlap snapshot should fail, got:\n%s", bout)
	}
}
