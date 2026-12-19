// kalshi-v2 — M0 skeleton (per §19 M0 of BUILD-SPEC-V2).
//
// Thin entry point only: parses config, wires the audit bus and exchange
// client, runs the §12.6 boot validation + endpoint-cost fetch against the
// chosen base (demo by default; dry-run is the only permitted mode without
// --allow-real, I8), and prints the M0 report. No decision or write paths yet.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"text/tabwriter"
	"time"

	"kalshi-v2/internal/app"
	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/copilot"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/read"
	"kalshi-v2/internal/replay"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/risk"
	"kalshi-v2/internal/tui"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "replay":
			os.Exit(replay.RunCLI(os.Args[2:], os.Stdout, os.Stderr))
		case "sim":
			os.Exit(runSimCLI(os.Args[2:], os.Stdout, os.Stderr))
		}
	}
	var (
		base            = flag.String("base", "https://external-api.demo.kalshi.co", "REST base — scheme+host only, empty path (§12.1/§18.3); the client owns the /trade-api/v2 prefix")
		keyID           = flag.String("key-id", os.Getenv("KALSHI_KEY_ID"), "API key id (KALSHI-ACCESS-KEY)")
		keyFile         = flag.String("key-file", os.Getenv("KALSHI_KEY_FILE"), "private-key PEM path (Ed25519 PKCS#8 or RSA)")
		dryRun          = flag.Bool("dry-run", true, "I8: paper default; live requires --dry-run=false + --allow-real")
		allowReal       = flag.Bool("allow-real", false, "required (with --dry-run=false) for live")
		allowDemo       = flag.Bool("allow-demo", os.Getenv("KALSHI_ALLOW_DEMO") == "1", "permit the demo base in live mode (§18.5 gating table; KALSHI_ALLOW_DEMO=1 sets the default)")
		auditDir        = flag.String("audit-dir", defaultHome()+"/.kalshi/logs/audit", "JSONL audit stream dir (§14)")
		skipNet         = flag.Bool("no-net", false, "skip network boot checks (CI/offline): contract + costs are skipped, credentials not required")
		qpuFeed         = flag.String("qpu-feed", "", "path to qpu_priors.json artifact (empty = QPU seam disabled; missing/invalid/expired logs a warning and runs 100% classically)")
		qpuPoll         = flag.Duration("qpu-poll-interval", 30*time.Second, "QPU file poll interval (mtime/SHA-256 dedup)")
		qpuLane         = flag.String("qpu-lane-mode", "shadow", "QPU lane mode: shadow (score in §8 calibration only) or active (participates in Decide if §8-unfrozen)")
		tierFlag        = flag.String("tier", "basic", "fallback account tier (§18.6; live discovery wins when available)")
		m1On            = flag.Bool("m1", false, "enable M1 runtime: book hub + persistent WS + sweeper + governor levers (needs --ws-url or a derivable base)")
		m2On            = flag.Bool("m2", false, "enable M2 research plane: context assembler + /live_data feeds + LLM pipeline + underwriter + AGENTS tab")
		tuiOn           = flag.Bool("tui", false, "enable the Bubble Tea interactive TUI (requires --m1; off = headless/daemon soak logs)")
		tuiTheme        = flag.String("tui-theme", "foxnet", "TUI theme preset: foxnet|tokyo-night|catppuccin|high-contrast")
		configPath      = flag.String("config", config.DefaultPath(), "config file path (§18.1: ~/.kalshi/config.json by default)")
		uwBudget        = flag.Int("uw-hourly-budget", 5, "approved placements per rolling hour, persisted (I4, §18.3)")
		uwTimeout       = flag.Duration("uw-timeout", 10*time.Second, "underwriter advisory timeout -> fail-open to static caps + banner (I4, §18.3)")
		bookUpdateMS    = flag.Int("book-update-ms", 100, "WS orderbook_delta update_interval_ms (0/100/1000; M1-AUD-06)")
		wsProbe         = flag.Bool("ws-probe", true, "boot WS + user-ws handshake/subscribe probe (§12.1); WARN-only when offline/M1")
		wsURL           = flag.String("ws-url", "", "override market-data WS URL (default: derived from --base per §12.1)")
		userWSURL       = flag.String("user-ws-url", "", "override user-ws URL (default: wss://user-ws.kalshi.com/...)")
		memoryDB        = flag.String("memory-db", defaultHome()+"/.kalshi/data/memory.db", "pure-Go SQLite memory.db (WAL mode, M2b §15)")
		rebuildIndex    = flag.Bool("rebuild-index", false, "re-derive vector_records/analog index from the append-only market_records (I7); offline: re-ingest --audit-dir/*.jsonl first")
		askStr          = flag.String("ask", "", "one-shot operator copilot query: 'inform:<q>' | 'inject:dom:type:id:kind:note' | 'directive:scope:action' (needs memory)")
		confirmID       = flag.String("confirm", "", "confirm a pending copilot directive proposal by action_id over the LIVE engine socket (§17.5)")
		copilotSocket   = flag.String("copilot-socket", "", "operator copilot Unix domain socket path (off by default; implied by --allow-copilot-directives in dry-run, §17)")
		allowSocket     = flag.Bool("allow-copilot-socket", false, "permit the copilot IPC socket in LIVE mode (M2BC-AUD-02)")
		allowInject     = flag.Bool("allow-copilot-inject", false, "permit operator fact injection (§17.4)")
		allowDirectives = flag.Bool("allow-copilot-directives", false, "permit two-phase operator directives (§17.5)")
		proposeTTL      = flag.Duration("copilot-propose-ttl", 5*time.Minute, "directive proposal TTL, lazily evaluated on affirm (§17.5)")
		backfillHist    = flag.Bool("backfill-historical", false, "cold-start backfill: seed vector_records from /historical/* when the memory store has 0 vectors (M2BC-AUD-06)")
		// ---- M3-SPEC §1.2 / §18.3 risk + pipeline flags ----
		capOverride     = flag.Bool("cap-override", false, "explicitly raise an invariant cap above its floor (requires --ack-risk)")
		ackRisk         = flag.Bool("ack-risk", false, "acknowledge the invariant-cap floor waiver (with --cap-override)")
		ackExitLoss     = flag.Bool("ack-exit-loss", false, "permit discretionary exits beyond --exit-max-loss")
		readOnlyStores  = flag.Bool("read-only-stores", false, "calibration/risk stores mounted read-only (no ledger writes)")
		maxDailyExp     = flag.Float64("max-daily-exposure", 5.00, "daily exposure cap $ (Gate 6)")
		maxDailyLoss    = flag.Float64("max-daily-loss", 3.00, "daily gross-loss cap $ (realized-loss-only stop)")
		mktCapC         = flag.Float64("market-cap-contracts", 3, "per-market contract cap (Gate 6, floor 3)")
		mktCapD         = flag.Float64("market-cap-dollars", 3.00, "per-market $ cap")
		seriesCapD      = flag.Float64("series-cap-dollars", 3.00, "per-series $ cap")
		equityFrac      = flag.Float64("equity-fraction-cap", 0.15, "Kelly bankroll fraction cap (Gate 8)")
		maxResting      = flag.Int("max-resting-orders", 10, "max resting orders (Gate 6)")
		exitMaxLoss     = flag.Float64("exit-max-loss", 1.00, "discretionary exit loss floor $ (E3)")
		exitCrossMax    = flag.Int("exit-cross-max-spread", 3, "max cross spread x from mid (E2)")
		riskFile        = flag.String("risk-file", defaultHome()+"/.kalshi/data/risk_state.json", "durable risk ledger path (single-writer atomic, schema v2)")
		minEdgeCents    = flag.Float64("min-edge-cents", 2, "minimum net edge after fees (Gate 5)")
		minCalibN       = flag.Int("min-calibration-n", 20, "lane calibration sample floor (Gate 3)")
		eceFreeze       = flag.Float64("ece-freeze", 0.15, "ECE freeze threshold (Gate 3 calibration)")
		brierFreeze     = flag.Float64("brier-freeze", 0.25, "Brier freeze threshold (Gate 3 calibration)")
		antiMart        = flag.Float64("anti-martingale-cents", 5, "adverse-move re-entry block (Gate 7 / I6)")
		reentryAge      = flag.Duration("reentry-min-age", 10*time.Minute, "minimum time since last fill for re-entry (Gate 7)")
		exitStrategy    = flag.String("exit-strategy", "sweep", "exit strategy: sweep|tp-only (reject hold)")
		posRefresh      = flag.Duration("position-refresh", 5*time.Second, "position refresh cadence")
		bookConflateMS  = flag.Int("book-conflate-ms", 150, "book conflation ms")
		bookStaleMS     = flag.Int("book-stale-ms", 5000, "book staleness ms (Gate 4)")
		researchMinMove = flag.Float64("research-min-move-cents", 2, "skip LLM passes when fingerprint unchanged and mid moved < this (Gate/§10.5)")
		llmBatchMax     = flag.Int("llm-batch-max", 8, "LLM micro-batch max changed markets (§10.5)")
		llmBatchWaitMS  = flag.Int("llm-batch-wait-ms", 1000, "LLM micro-batch flush window ms (500ms-2s, §10.5)")
		// ---- v2.9 §18.3 embed provider/queue + research batching flags ----
		embedProvider    = flag.String("embed-provider", config.DefaultEmbedConfig().Provider, "embedding provider: deterministic|freeinference (§15.9; default deterministic = offline/replay-safe)")
		embedModel       = flag.String("embed-model", config.DefaultEmbedConfig().Model, "hosted embedding model id (§15.9; default bge-m3)")
		embedBatchMax    = flag.Int("embed-batch-max", config.DefaultEmbedConfig().BatchMax, "max texts per embed batch (§15.10.2; default 32)")
		embedBatchTokens = flag.Int("embed-batch-tokens", config.DefaultEmbedConfig().BatchTokens, "token budget per embed batch (§15.10.2; default 8000)")
		embedFlushMS     = flag.Int("embed-flush-ms", config.DefaultEmbedConfig().FlushMS, "first-job embed flush window ms (§15.10.2; default 250)")
		embedMaxInflight = flag.Int("embed-max-inflight", config.DefaultEmbedConfig().MaxInflight, "embed worker concurrency (§15.10.2; fixed single in-flight = 1)")
		embedMaxAttempts = flag.Int("embed-max-attempts", config.DefaultEmbedConfig().MaxAttempts, "max embed retry attempts (§15.10.2; default 5)")
		embedQueueCap    = flag.Int("embed-queue-cap", config.DefaultEmbedConfig().QueueCap, "pending embed_jobs backpressure cap (§15.10.2; default 1000)")
		embedHeartbeatS  = flag.Int("embed-heartbeat-s", config.DefaultEmbedConfig().HeartbeatS, "embed.heartbeat cadence seconds (§15.10.3; default 15)")
		llmBatchSize     = flag.Int("llm-batch-request-size", 8, "items per batched LLM transport request (§10.6.1; 1 disables, 1-16)")
		llmFanout        = flag.Int("llm-fanout", 4, "bounded concurrent per-strike LLM calls, outer bound (§10.6.2; 1-8)")
	)
	flag.Parse()

	// M3-AUD-07: --exit-strategy validation fails FAST (even for --no-net).
	if *exitStrategy == "hold" {
		fmt.Fprintln(os.Stderr, "boot fail: --exit-strategy must be sweep|tp-only (hold is never a valid exit strategy)")
		os.Exit(1)
	}

	// §18.3/§18.5: --base is scheme+host with an EMPTY path — the client appends
	// /trade-api/v2/... itself (§12.1). A path-bearing base is a boot fail.
	if err := validateBase(*base); err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: --base %q: %v\n", *base, err)
		os.Exit(1)
	}
	if !*dryRun && !*allowReal {
		fmt.Fprintf(os.Stderr, "boot fail: live requires --dry-run=false AND --allow-real (§18.5 gating table)\n")
		os.Exit(1)
	}
	// §18.5 gating table: live-on-demo needs the demo escape hatch too.
	demoBase := strings.Contains(*base, "demo")
	if !*dryRun && demoBase && !*allowDemo {
		fmt.Fprintf(os.Stderr, "boot fail: live on a demo base requires --allow-demo (or KALSHI_ALLOW_DEMO=1) (§18.5)\n")
		os.Exit(1)
	}

	runID := newRunID()
	bus, err := audit.NewBus(*auditDir, runID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: audit bus: %v\n", err)
		os.Exit(1)
	}
	defer bus.Close()

	// §18.1: ONE config file, resolved CLI > env > file > default. A CLI value
	// participates ONLY when its flag was EXPLICITLY set — the built-in
	// defaults (--uw-hourly-budget 5, --uw-timeout 10s) must not clobber a
	// config-file value. The resolved (redacted) config is dumped to the audit
	// bus at boot — a run is reproducible from logs alone (I7).
	cfgFile, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: config: %v\n", err)
		os.Exit(1)
	}
	for _, w := range cfgFile.Warnings {
		fmt.Fprintf(os.Stderr, "boot warn: %s\n", w)
	}
	cli := config.CLIOverrides{}
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "uw-hourly-budget":
			cli.HourlyBudget = *uwBudget
		case "uw-timeout":
			cli.UWTimeout = *uwTimeout
		case "tier":
			cli.Tier = *tierFlag
		case "embed-provider":
			cli.EmbedProvider = *embedProvider
		case "embed-model":
			cli.EmbedModel = *embedModel
		case "embed-batch-max":
			cli.EmbedBatchMax = *embedBatchMax
		case "embed-batch-tokens":
			cli.EmbedBatchTokens = *embedBatchTokens
		case "embed-flush-ms":
			cli.EmbedFlushMS = *embedFlushMS
		case "embed-max-inflight":
			cli.EmbedMaxInflight = *embedMaxInflight
		case "embed-max-attempts":
			cli.EmbedMaxAttempts = *embedMaxAttempts
		case "embed-queue-cap":
			cli.EmbedQueueCap = *embedQueueCap
		case "embed-heartbeat-s":
			cli.EmbedHeartbeatS = *embedHeartbeatS
		case "llm-batch-request-size":
			cli.LLMBatchRequestSize = *llmBatchSize
		case "llm-fanout":
			cli.LLMFanout = *llmFanout
		}
	})
	cfg := cfgFile.Resolve(environMap(), cli)
	if err := bus.Publishf("config", domain.EvConfigResolved, "", "", domain.ConfigResolvedPayload{Keys: cfg.KeyValues()}); err != nil {
		fmt.Fprintf(os.Stderr, "boot warn: config dump: %v\n", err)
	}

	// M2b §18.5/§18.6 boot: open the WAL memory.db (local only — works offline).
	// The append-only stores + in-process analog index are the memory plane.
	var memStore *memory.Store
	if ms, err := memory.Open(*memoryDB); err != nil {
		fmt.Fprintf(os.Stderr, "boot warn: memory.db (%s): %v — memory plane disabled\n", *memoryDB, err)
	} else {
		memStore = ms
		defer memStore.Close()
		fmt.Printf("  memory: %s (WAL, %d vectors)\n", *memoryDB, ms.VectorCount())
	}

	// M2BC-AUD-04: offline --rebuild-index BEFORE any network checks. If the
	// append-only store has no market_records, re-ingest --audit-dir/*.jsonl in
	// timestamp order (replaying research/communicator/settle state), rebuild
	// vector_records, then exit 0 (or continue serving when --m1).
	if *rebuildIndex && memStore != nil {
		// nil bus: offline recovery must never re-append lines to the audit
		// JSONL (M2BC-AUD-09) — RebuildFromAudit also sets quiet internally.
		emb := embed.NewEmbedder(nil, memStore, nil)
		ingested, ies := emb.RebuildFromAudit(context.Background(), *auditDir)
		if ies != nil {
			fmt.Fprintf(os.Stderr, "  memory: audit re-ingest: %v\n", ies)
		} else if ingested > 0 {
			fmt.Printf("  memory: re-ingested %d audit events (I7 recovery)\n", ingested)
		}
		if err := emb.RebuildIndex(context.Background()); err != nil {
			fmt.Fprintf(os.Stderr, "boot fail: index rebuild: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("  memory: index rebuilt offline (%d vectors)\n", memStore.VectorCount())
		if !*m1On {
			return // pure offline recovery command
		}
	}

	// --confirm <action_id>: two-phase affirmation over the LIVE engine socket —
	// works standalone (no --m1); hard-fails with the named
	// ErrSocketUnreachable when the socket is absent (M2BC-AUD-07).
	if *confirmID != "" {
		sock := socketFlagOrDefault(*copilotSocket)
		if !socketExists(sock) {
			fmt.Fprintf(os.Stderr, "confirm: %v\n", copilot.ErrSocketUnreachable)
			os.Exit(1)
		}
		cl2, derr := copilot.Dial(sock)
		if derr != nil {
			fmt.Fprintf(os.Stderr, "confirm: %v\n", copilot.ErrSocketUnreachable)
			os.Exit(1)
		}
		r, aerr := cl2.Send(copilot.Msg{Kind: "affirm", ActionID: *confirmID})
		_ = cl2.Close()
		if aerr != nil {
			fmt.Fprintf(os.Stderr, "confirm: %v\n", aerr)
			os.Exit(1)
		}
		fmt.Println("confirm OK:", r.Text)
		return
	}

	// --ask: one-shot operator copilot (inform | inject | directive) — dial the
	// LIVE engine socket when the socket file is present, else run locally.
	if *askStr != "" {
		if memStore == nil {
			fmt.Fprintln(os.Stderr, "boot fail: --ask requires a working memory plane (--memory-db)")
			os.Exit(1)
		}
		if rs := socketFlagOrDefault(*copilotSocket); socketExists(rs) {
			if cl2, derr := copilot.Dial(rs); derr == nil {
				_, m := askToMsg(*askStr)
				r, aerr := cl2.Send(m)
				_ = cl2.Close()
				if aerr != nil {
					fmt.Fprintf(os.Stderr, "ask (live): %v\n", aerr)
					os.Exit(1)
				}
				fmt.Println("live:", r.Text)
				return
			}
		}
		askCopCfg := copilot.Config{Bus: bus, Store: memStore, Policy: copilot.Policy{
			AllowSocket: true, AllowInject: *allowInject, AllowDirectives: *allowDirectives, ProposeTTL: *proposeTTL,
		}}
		// WIRE-MERGE: --ask local fallback gets the web-search grounding hook
		// too (no research plane in this path, so no LLM synthesis hook).
		if wp := buildWebProviders(); len(wp) > 0 {
			ws := research.NewMultiWebSearcher(wp, memStore, 5*time.Minute)
			askCopCfg.Search = func(ctx context.Context, query string) ([]domain.FeedObservationPayload, error) {
				return ws.Search(ctx, query, 5)
			}
		}
		cop := copilot.New(askCopCfg)
		askCtx, acancel := context.WithTimeout(context.Background(), 30*time.Second)
		answer, err := runAsk(askCtx, cop, *askStr)
		acancel()
		if err != nil {
			fmt.Fprintf(os.Stderr, "ask: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(answer)
		return
	}

	// --no-net (offline CI): no credentials required, no network.
	if *skipNet {
		fmt.Printf("kalshi-v2 M0 · base=%s · dry-run=%v · run=%s\n", *base, *dryRun, runID)
		fmt.Println("  network checks skipped (--no-net): contract validation + endpoint costs deferred")
		fmt.Println("M0 partial: types + audit bus compile; contract checks must run against a live API.")
		return
	}

	if *keyID == "" || *keyFile == "" {
		fmt.Fprintf(os.Stderr, "boot fail: --key-id and --key-file required (§18.2: creds from flags/env only; use --no-net for offline)\n")
		os.Exit(1)
	}

	cl, err := exchange.New(exchange.Config{
		BaseURL: *base,
		KeyID:   *keyID,
		KeyFile: *keyFile,
		DryRun:  *dryRun,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: client: %v\n", err)
		os.Exit(1)
	}
	cl.SetPublisher(bus) // §12.8: no call is silent — every GET emits a ratelimit event

	// QPU seam (docs/QPU-ENHANCEMENT-SPEC.md §4): optional Read Plane loader.
	// Zero QPU runtime dependency — Go never imports quantum libraries; the
	// worker drops an atomic artifact which this goroutine ingests.
	if *qpuFeed != "" {
		l := read.NewQPULoader(bus, *qpuFeed, *qpuPoll, read.LaneMode(*qpuLane))
		if l == nil {
			fmt.Fprintf(os.Stderr, "boot fail: invalid --qpu-lane-mode %q (shadow|active)\n", *qpuLane)
			os.Exit(1)
		}
		go l.Run(context.Background())
		fmt.Printf("  qpu-feed: %s (%s lane, poll %s) — classical fallback enforced on missing/invalid/expired\n",
			*qpuFeed, *qpuLane, *qpuPoll)
	}

	ctx := context.Background()
	fmt.Printf("kalshi-v2 M0 · base=%s · dry-run=%v · run=%s\n", *base, *dryRun, runID)

	// §12.6 boot contract validation — every read field asserted, never silent-zero.
	deferred, err := cl.ValidateContract(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("  §12.6 contract validation: OK")
	for _, d := range deferred {
		fmt.Printf("    deferred (empty group at boot, re-checked next boot): %s\n", d)
	}

	// §12.6: sample rate-limit headers (balance = dedicated bucket, always described).
	if err := cl.ValidateRateLimitHeaders(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("  §12.6 rate-limit header probe: OK (X-RateLimit-Limit present on /portfolio/balance)")

	// §12.3 endpoint-cost table — schedule against tokens, not req/s.
	if err := cl.FetchEndpointCosts(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: endpoint_costs: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("  endpoint_costs: %d endpoints, default_cost=%d; e.g. GET /trade-api/v2/markets = %d tokens\n",
		len(cl.Costs()), cl.DefaultCost(), cl.Cost("GET", "/trade-api/v2/markets"))

	// §18.6 tier discovery — governor budgets derive from the account tier.
	tier, tierErr := cl.DiscoverTier(ctx, *tierFlag)
	if tierErr != nil {
		fmt.Printf("  tier: WARN %v\n", tierErr)
	}
	cl.SetTier(tier)
	fmt.Printf("  tier: %s (read %0.f tok/s, write %0.f tok/s, bursts %0.fs/%0.fs)\n",
		tier.Name, tier.Read, tier.Write, tier.ReadBurstS, tier.WriteBurstS)

	// §12.1 WS + user-ws boot probe (soft: WARN on failure — streaming is M1).
	if *wsProbe {
		marketWS, userWS, derr := exchange.DeriveWSURLs(*base)
		if *wsURL != "" {
			marketWS = *wsURL
		}
		if *userWSURL != "" {
			userWS = *userWSURL
		}
		if derr != nil {
			fmt.Printf("  ws-probe: WARN %v\n", derr)
		} else {
			// Market-data probe needs a REAL ticker (a tickerless orderbook_delta
			// subscribe returns asyncapi error code 2 — Params required).
			if ticks, terr := cl.FetchProbeTickers(ctx, 1); terr == nil {
				if len(ticks) == 0 {
					fmt.Println("  ws-probe market: skipped (no open probe ticker)")
				} else if res, err := cl.ProbeWS(ctx, marketWS, userWS, ticks); err != nil || !res.MarketConnected {
					fmt.Printf("  ws-probe market + user: WARN %s\n", res.Detail)
				} else if !res.UserAllowListVerified {
					fmt.Printf("  ws-probe: market OK, user host WARN %s\n", res.Detail)
				} else {
					fmt.Printf("  ws-probe: OK (%s)\n", res.Detail)
				}
			} else {
				fmt.Printf("  ws-probe: WARN fetch probe ticker: %v\n", terr)
			}
		}
	}

	fmt.Println("M0 OK: types + audit bus + signed client boot-validate against the API.")
	fmt.Printf("  books: conflate=%dms stale=%dms · position-refresh=%s · exit-strategy=%s\n",
		*bookConflateMS, *bookStaleMS, *posRefresh, *exitStrategy)

	// Cold-start historical backfill (§1, M2BC-AUD-06): explicit --backfill-
	// historical only seeds when the memory store has ZERO vectors (never
	// duplicates live labels; backfills seed priors only, never edge floors).
	if *backfillHist && memStore != nil && memStore.VectorCount() == 0 {
		n, berr := embed.BackfillHistorical(ctx, cl, memStore, embed.VectorVersion, 50)
		if berr != nil {
			fmt.Fprintf(os.Stderr, "  backfill: %v\n", berr)
		} else {
			fmt.Printf("  backfill: seeded %d historical vectors (kalshi.historical)\n", n)
		}
	}

	// M1 runtime (M1-BUNDLE-SPEC): book hub + persistent WS + sweeper + levers.
	// Blocking lifecycle (M1-HOTFIX-3 §5): --m1 keeps the process alive until a
	// shutdown signal, then tears down cleanly.
	if *m2On && !*m1On {
		fmt.Println("  m2: WARN --m2 requires --m1 (research books come from the M1 hub); --m2 ignored")
	}
	if *tuiOn && !*m1On {
		fmt.Println("  tui: WARN --tui requires --m1 — interactive TUI ignored (headless/soak mode)")
	}
	if *m1On {
		mws, _, derr := exchange.DeriveWSURLs(*base)
		if *wsURL != "" {
			mws = *wsURL
		}
		runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		// M3-SPEC §3: durable risk ledger (single-writer atomic risk_state.json,
		// schema v2) + boot reconcile + §18.5.1 arming + KILL_SWITCH.
		pipOpts := pipeline.DefaultOptions()
		pipOpts.MinEdgeCents = *minEdgeCents
		pipOpts.MinCalibrationN = *minCalibN
		pipOpts.ECEFreeze = *eceFreeze
		pipOpts.BrierFreeze = *brierFreeze
		pipOpts.AntiMartingaleCents = *antiMart
		pipOpts.ReentryMinAge = *reentryAge
		pipOpts.BookStale = time.Duration(*bookStaleMS) * time.Millisecond
		pipOpts.MarketCapContracts = *mktCapC
		pipOpts.MarketCapDollars = *mktCapD
		pipOpts.SeriesCapDollars = *seriesCapD
		pipOpts.EquityFractionCap = *equityFrac
		pipOpts.MaxDailyExposure = *maxDailyExp
		pipOpts.MaxDailyLoss = *maxDailyLoss
		pipOpts.MaxRestingOrders = *maxResting
		pipOpts.UWHourlyBudget = cfg.UWHourlyBudget
		pipOpts.CapOverride = *capOverride
		pipOpts.AckRisk = *ackRisk
		pipOpts.AckExitLoss = *ackExitLoss
		pipOpts.ExitMaxLoss = *exitMaxLoss
		pipOpts.ExitCrossMaxSpread = *exitCrossMax

		var ledger *risk.Ledger
		if !*readOnlyStores {
			cwd, _ := os.Getwd()
			var lerr error
			ledger, lerr = risk.Open(*riskFile, bus, risk.Options{
				MaxDailyExposure: *maxDailyExp, MaxDailyLoss: *maxDailyLoss,
				MarketCapDollars: *mktCapD, SeriesCapDollars: *seriesCapD,
				EquityFractionCap: *equityFrac, MaxRestingOrders: *maxResting,
				UWHourlyBudget: cfg.UWHourlyBudget, MarketCapContracts: *mktCapC,
			}, cwd)
			if lerr != nil {
				fmt.Fprintf(os.Stderr, "  risk: %v\n", lerr)
			} else {
				ledger.Reconcile(runCtx, cl) // P0 reconcile; failure -> RiskLocked (I1)
				go ledger.Run(runCtx)        // daily rollover + KILL_SWITCH + 5s flush
				live := risk.Armed(os.Getenv("KALSHI_LIVE") == "true", cfg.ExecutionLive, *dryRun, *allowReal)
				fmt.Printf("  risk: ledger %s (schema v2, locked=%v, live-armed=%v)\n",
					*riskFile, ledger.RiskLocked(), live)
				if !live && !*dryRun {
					fmt.Println("  risk: WARN not live-armed (KALSHI_LIVE / execution.live / dry-run) — dry-run interception at the ExecutionGateway (§18.5.1)")
				}
			}
		} else {
			fmt.Println("  risk: read-only stores — ledger writes disabled")
		}
		// M2 board: /events?status=open walk (REAL close_time/status/rules) +
		// live-data target resolver (M2-AUD-01/02). Built BEFORE StartM1 so the
		// P3 levers can own the research plane cadence.
		var (
			bd         *board
			researchPl *research.Plane
			hubPtr     atomic.Pointer[read.BookHub] // late-bound by StartM1 (M4 signal loop books; race-free)
			// WIRE-MERGE: env-keyed web search adapters + failover searcher
			// (built once per M1 boot; provider NAMES only are ever logged).
			webProviders map[string]research.WebProvider
			webSearcher  *research.MultiWebSearcher
			llmProviders []research.Provider // chat providers (copilot Complete hook)
		)
		providerInflight := map[string]int{}
		for id, pc := range cfg.Models.Providers {
			if pc.MaxInflight > 0 {
				providerInflight[id] = pc.MaxInflight
			}
		}
		// v2.9 §15.10.4: chat and embeddings share ONE freeinference slot ->
		// one SlotArbiter (research-first, bounded embed fairness) is passed to
		// the research router and the embed worker's AcquireSlot hook.
		var sharedArbiter *research.SlotArbiter
		if cfg.Embed.Provider == "freeinference" && modelsUseProvider(cfg.Models, "freeinference") {
			sharedArbiter = research.NewSlotArbiter(5)
		}
		if *m2On {
			bd = newBoard(cl)
			// M2BC §3: memory plane injects point-in-time facts + analogs into
			// the context bundle (nil-safe when memory is disabled). domOf maps
			// a ticker to its §16 domain via the board + research classifier.
			var memProv research.MemoryProvider
			if memStore != nil {
				memProv = app.NewMemoryProvider(memStore, func(tk string) string {
					if bd == nil {
						return ""
					}
					if m, ok := bd.LookupMarket(tk); ok {
						return research.DefaultRegistry().Spec(m).Name
					}
					return ""
				})
			}
			// Live /live_data/* target resolution (feeds skip when no active
			// target — never literal "{...}" paths). The Kalshi feed client is
			// built BEFORE NewPlane and passed via PlaneOptions.Fetcher so the
			// RoutingFetcher (web seam) wraps it — SetFetcher after the plane
			// would clobber the router (M3H2-AUD-03).
			fc := research.NewKalshiFeedClient(cl, bd.Resolve)
			// PROVIDERS-MERGE: build the chat providers for models.primary +
			// models.ladder (skip missing-key / unknown refs; names only in the
			// log — NEVER API keys). Zero providers keeps publish-only=true.
			var llmSkipped []string
			llmProviders, llmSkipped = buildLLMProviders(cfg)
			// WIRE-MERGE: one web-provider set shared by the plane + copilot
			// Search hook; the failover searcher is built when any provider is
			// keyed (names only — never API keys).
			webProviders = buildWebProviders()
			if len(webProviders) > 0 {
				webSearcher = research.NewMultiWebSearcher(webProviders, memStore, 5*time.Minute)
				names := make([]string, 0, len(webProviders))
				for n := range webProviders {
					names = append(names, n)
				}
				sort.Strings(names)
				fmt.Printf("  web: %d search providers active (%s)\n", len(names), strings.Join(names, ", "))
			}
			researchPl = research.NewPlane(research.PlaneOptions{
				Bus:                 bus,
				Conf:                cfg,
				HTTPClient:          cl,
				Fetcher:             fc,
				BudgetFile:          "",
				Models:              llmProviders,
				Mem:                 memProv,
				MinMoveCents:        *researchMinMove,
				BatchMax:            *llmBatchMax,
				BatchWaitMS:         *llmBatchWaitMS,
				WebStore:            memStore,
				Web:                 webProviders,
				EnableLLMAdvisor:    len(llmProviders) > 0,
				BatchRequestSize:    cfg.Models.BatchRequestSize,
				LLMFanout:           cfg.Models.Fanout,
				ProviderMaxInflight: providerInflight,
				Arbiter:             sharedArbiter,
				SharedProvider:      "freeinference",
			})
			bd.walk(runCtx) // immediate first board
			if len(llmProviders) > 0 {
				names := make([]string, 0, len(llmProviders))
				for _, p := range llmProviders {
					names = append(names, p.Name())
				}
				fmt.Printf("  llm: providers active=%v\n", names)
			} else {
				fmt.Println("  llm: no API keys configured — research publish-only (§18.7)")
			}
			if len(llmSkipped) > 0 {
				fmt.Printf("  llm: skipped (no API key / unknown provider): %v\n", llmSkipped)
			}
		}
		// M4 write plane: wire the 6 M3 single-writer boundaries into ONE
		// ExecutionGateway + the risk ledger (BUILDER-A-SPEC §3). Requires a
		// writable ledger; without one the plane stays offline (read-only).
		edgePolicy := calib.NewPolicy(calib.Config{
			MinSliceN:       5,
			MinLaneN:        10,
			MinCalibrationN: *minCalibN,
			ECEFreeze:       *eceFreeze,
			BrierFreeze:     *brierFreeze,
		})
		if memStore != nil {
			edgePolicy.SetPriorSource(memStore)
		}
		var m4 *app.M4Runtime
		if ledger != nil {
			// M4-AUD-04 (§5.1): MarketOf/BookOf drive the signal loop's
			// dispatch (board + hub); the hub boots INSIDE StartM1, so the
			// BookOf closure reads a late-bound variable.
			lookupMarket := func(ticker string) (domain.Market, bool) {
				if bd != nil {
					return bd.LookupMarket(ticker)
				}
				return domain.Market{}, false
			}
			m4 = app.WireM4(runCtx, app.M4Options{
				Bus:           bus,
				Client:        cl,
				Ledger:        ledger,
				Memory:        memStore,
				ResearchPl:    researchPl,
				Pipeline:      pipOpts,
				Edge:          edgePolicy,
				Armed:         risk.Armed(os.Getenv("KALSHI_LIVE") == "true", cfg.ExecutionLive, *dryRun, *allowReal),
				Simulate:      !risk.Armed(os.Getenv("KALSHI_LIVE") == "true", cfg.ExecutionLive, *dryRun, *allowReal),
				KillDirs:      []string{cwdForKillSwitch()},
				OrderIDPrefix: "kalshi",
				// DomainOf falls back to the shared classifier when the board
				// misses (M4-AUD-04) so Gate 3/§8.1 keys stay consistent.
				DomainOf: func(m domain.Market) string {
					if mkt, ok := lookupMarket(m.Ticker); ok {
						return research.DefaultRegistry().Spec(mkt).Name
					}
					return research.DefaultRegistry().Spec(m).Name
				},
				MarketOf: lookupMarket,
				BookOf: func(ticker string) (domain.Book, bool) {
					if h := hubPtr.Load(); h != nil {
						return h.Latest(ticker)
					}
					return domain.Book{}, false
				},
				BatchMax: *llmBatchMax, BatchWait: time.Duration(*llmBatchWaitMS) * time.Millisecond,
				MinMoveCents: *researchMinMove,
			})
			defer m4.Close() // graceful batcher/signal-loop teardown (M4-AUD-04)
			armed := risk.Armed(os.Getenv("KALSHI_LIVE") == "true", cfg.ExecutionLive, *dryRun, *allowReal)
			mode := "paper-sim"
			if armed {
				mode = "LIVE"
			}
			fmt.Printf("  m4: write plane online (%s) — Decide/DecideExit -> gateway, §8.1/§15.8/graduation wired\n", mode)
		}
		if derr != nil && *wsURL == "" {
			fmt.Printf("  m1: WARN cannot derive WS host: %v (set --ws-url)\n", derr)
		} else {
			rt, err := app.StartM1(runCtx, bus, cl, cl.Governor(), app.M1Options{
				MarketWS:         mws,
				HotMax:           500,
				SweepEvery:       60 * time.Second,
				SweepMinDepth:    50,
				StaleAfter:       5 * time.Second,
				RecordEvery:      time.Second,
				RecordMoveCents:  2,
				UpdateIntervalMS: *bookUpdateMS,
				Research:         researchPl, // P3 levers (§12.10)
			})
			if err != nil {
				fmt.Fprintf(os.Stderr, "  m1: %v\n", err)
			} else {
				// Bind the hub so the M4 signal loop can read live books
				// (atomic — read by the signalLoop goroutine).
				hubPtr.Store(rt.Hub)
				if rt.View != nil {
					rt.View.AttachTelemetry(rt.Console, edgePolicy)
				}
				fmt.Printf("  m1: book hub + ws (%s) + sweeper online (hot=%d)\n",
					mws, rt.Hub.Stats().Hot)
			}
			// M2 research plane (M2-SPEC §5): context assembler + canonical
			// /live_data feeds + LLM pipeline + v2 underwriter + AGENTS tab.
			// M4H1-AUD-03: with the write plane live, StartResearch market
			// ticks are ROUTED through the change-gated §10.5 batcher
			// (m4.QueueMarkets -> research.Pipeline.BatchRead) so siblings
			// share one researcher pass; without a ledger the per-market
			// StartResearch loop remains the fallback.
			if *m2On && rt != nil && err == nil && researchPl != nil {
				if m4 != nil {
					// M4H2-AUD-01: the feed loop runs in its OWN goroutine — a
					// synchronous Feeds.Start here would block main's boot until
					// the hub's first request completes (deadlock with the WS
					// handshake that never arrives while boot is still running).
					go researchPl.Feeds.Start(runCtx)
					// AGENTS tab (tui) bus subscriber — matches app.StartResearch.
					ag := tui.NewAgentsView()
					agSub := bus.Subscribe(audit.Lossy, 256)
					go func() {
						for {
							select {
							case <-runCtx.Done():
								return
							case ev := <-agSub:
								ag.OnEvent(ev)
							}
						}
					}()
					go func() {
						queue := func() {
							items := make([]research.BatchItem, 0, 64)
							for _, mk := range bd.Markets() {
								if b, ok := rt.Hub.Latest(mk.Ticker); ok {
									items = append(items, research.BatchItem{Market: mk, Book: b, Corr: newCorrID()})
								}
							}
							m4.QueueMarkets(items)
						}
						if researchPl.Cadence() > 0 && !researchPl.PublishOnly() {
							queue() // immediate initial pass on boot (honoring P3 levers)
						}
						for {
							// M4H2-AUD-01: honor the P3 governor cadence +
							// publish-only choke on EVERY tick (match Plane.Run:
							// park when cadence==0, no passes under publish-only).
							d := researchPl.Cadence()
							if d <= 0 || researchPl.PublishOnly() {
								select {
								case <-runCtx.Done():
									return
								case <-time.After(500 * time.Millisecond):
									continue
								}
							}
							tk := time.NewTicker(d)
							select {
							case <-runCtx.Done():
								tk.Stop()
								return
							case <-tk.C:
								tk.Stop()
								queue()
							}
						}
					}()
				} else {
					rr := app.StartResearch(runCtx, bus, app.ResearchWiring{
						Plane:   researchPl,
						Markets: bd.Markets,
						Books:   rt.Hub.Latest,
						Corr:    func(string) string { return newCorrID() }, // per-pass (M2-AUD-03)
						Cadence: 30 * time.Second,
					})
					_ = rr
				}
				fmt.Printf("  m2: research plane online (feeds=%d, models=%s, publish-only=%v, uw-budget=%d/hr)\n",
					len(researchPl.Feeds.Stats()), researchPl.Router.NamesCSV(), !researchPl.Router.Registered(), cfg.UWHourlyBudget)
			}
			// M2b: memory plane + embedder (durable EvBookRecord capture, index
			// rebuild, settle labels) and the operator copilot socket (§17).
			if memStore != nil {
				meta := func(tk string) (string, string, string) {
					if bd == nil {
						return "", "", ""
					}
					// Lock-only LookupMarket — the durable bus consumer must
					// never trigger HTTP (M2BC-AUD-08).
					if m, ok := bd.LookupMarket(tk); ok {
						return research.DefaultRegistry().Spec(m).Name, m.Category, m.Series
					}
					return "", "", ""
				}
				// Default is deterministic 1.0 (sync M0-M6 path, zero network,
				// no worker). v2.9 provider != deterministic uses the durable
				// embed_jobs producer + worker + 15s embed.heartbeat, draining
				// cleanly on runCtx cancel.
				emb := embed.NewEmbedder(bus, memStore, meta)
				var embWorker *embed.JobWorker
				var embWorkerDone chan struct{}
				activeVersion := embed.VectorVersion
				if cfg.Embed.Provider != "deterministic" {
					provider, fallback, perr := embed.NewProviderWithInfo(embed.ProviderConfig{
						Provider: cfg.Embed.Provider, Model: cfg.Embed.Model,
						BaseURL: cfg.Embed.BaseURL, APIKey: cfg.Embed.APIKey,
						Timeout: 30 * time.Second,
					})
					if perr != nil {
						fmt.Fprintf(os.Stderr, "  embed: %v — deterministic 1.0 fallback\n", perr)
						provider = embed.NewDeterministicProvider()
					} else if fallback {
						fmt.Println("  embed: FREEINFERENCE_API_KEY absent — deterministic 1.0 fallback (no mixed index)")
						provider = embed.NewDeterministicProvider()
					}
					if provider != nil && provider.Version() != embed.VectorVersion {
						activeVersion = provider.Version()
						emb = embed.NewQueuedEmbedder(bus, memStore, meta, provider, cfg.Embed.QueueCap)
						wcfg := embed.DefaultWorkerConfig()
						wcfg.Bus = bus
						wcfg.Store = memStore
						wcfg.Provider = provider
						wcfg.Meta = meta
						wcfg.BatchMax = cfg.Embed.BatchMax
						wcfg.BatchTokens = cfg.Embed.BatchTokens
						wcfg.FlushMS = cfg.Embed.FlushMS
						wcfg.MaxInflight = cfg.Embed.MaxInflight
						wcfg.MaxAttempts = cfg.Embed.MaxAttempts
						wcfg.QueueCap = cfg.Embed.QueueCap
						wcfg.HeartbeatInterval = time.Duration(cfg.Embed.HeartbeatS) * time.Second
						if sharedArbiter != nil {
							wcfg.AcquireSlot = sharedArbiter.AcquireEmbed
						}
						w, werr := embed.NewJobWorker(wcfg)
						if werr != nil {
							fmt.Fprintf(os.Stderr, "  embed: worker disabled: %v — deterministic 1.0 fallback\n", werr)
							emb = embed.NewEmbedder(bus, memStore, meta)
							activeVersion = embed.VectorVersion
						} else {
							embWorker = w
							embWorkerDone = make(chan struct{})
						}
					}
				}
				if *rebuildIndex {
					if err := emb.RebuildIndex(runCtx); err != nil {
						fmt.Fprintf(os.Stderr, "  memory: index rebuild: %v\n", err)
					} else {
						fmt.Printf("  memory: index rebuilt (%d vectors)\n", memStore.VectorCount())
					}
				}
				app.StartMemory(runCtx, bus, memStore, emb)
				if embWorker != nil {
					go func() {
						defer close(embWorkerDone)
						embWorker.Run(runCtx)
					}()
					defer func() { <-embWorkerDone }()
					fmt.Printf("  embed: provider=%s model=%s vector_version=%s worker=online batch_max=%d batch_tokens=%d flush_ms=%d max_inflight=%d queue_cap=%d heartbeat_s=%d shared_slot=%v\n",
						cfg.Embed.Provider, cfg.Embed.Model, activeVersion,
						cfg.Embed.BatchMax, cfg.Embed.BatchTokens, cfg.Embed.FlushMS,
						cfg.Embed.MaxInflight, cfg.Embed.QueueCap, cfg.Embed.HeartbeatS,
						sharedArbiter != nil)
				} else {
					fmt.Printf("  embed: provider=deterministic vector_version=%s worker=disabled (zero network)\n", activeVersion)
				}
				fmt.Printf("  m2b: memory plane online (vectors=%d)\n", memStore.VectorCount())
			}
			// WIRE-MERGE: the runtime copilot — declared at the M1-else scope so
			// the TUI prompt dispatcher below can reach it (nil when memory is
			// disabled -> the OnPrompt hook degrades cleanly).
			var promptCop *copilot.Copilot
			if memStore != nil {
				analogFn := func(dom string, f []float32, t time.Time) (memory.AnalogQueryResult, error) {
					return memStore.AnalogQuery(context.Background(), dom, f, t, 5)
				}
				// §17 socket gating (M2BC-AUD-02): off by default; implied by
				// --allow-copilot-directives in dry-run; requires
				// --allow-copilot-socket in live mode; 0600 perms enforced by
				// the copilot.
				sockPath := *copilotSocket
				wantSocket := sockPath != ""
				if sockPath == "" && *dryRun && *allowDirectives {
					sockPath = defaultHome() + "/.kalshi/copilot.sock"
					wantSocket = true
				}
				if sockPath == "" && *allowSocket {
					sockPath = defaultHome() + "/.kalshi/copilot.sock"
					wantSocket = true
				}
				if !*dryRun && !*allowSocket && wantSocket {
					fmt.Fprintf(os.Stderr, "  copilot: WARN --allow-copilot-socket required to bind the socket in live mode — socket off\n")
					wantSocket = false
				}
				if *allowDirectives && !wantSocket {
					fmt.Fprintf(os.Stderr, "  copilot: WARN directives armed (--allow-copilot-directives) but the socket is off — no remote affirm path\n")
				}
				policy := copilot.Policy{
					AllowSocket: wantSocket, AllowInject: *allowInject,
					AllowDirectives: *allowDirectives, ProposeTTL: *proposeTTL,
				}
				copCfg := copilot.Config{Bus: bus, Store: memStore, Gov: cl.Governor(), Hub: rt.Hub, Analog: analogFn, Policy: policy}
				// WIRE-MERGE: live LLM synthesis + web-search grounding hooks
				// (both nil-safe; absent keys leave the deterministic paths).
				if len(llmProviders) > 0 && researchPl != nil && researchPl.Router != nil {
					router := researchPl.Router
					copCfg.Complete = func(ctx context.Context, prompt string) (string, error) {
						out, _, err := router.Complete(ctx, prompt)
						return out, err
					}
				}
				if webSearcher != nil {
					ws := webSearcher
					copCfg.Search = func(ctx context.Context, query string) ([]domain.FeedObservationPayload, error) {
						return ws.Search(ctx, query, 5)
					}
				}
				cop := copilot.New(copCfg)
				promptCop = cop
				if wantSocket {
					if _, cerr := app.StartCopilot(runCtx, cop, sockPath); cerr != nil {
						fmt.Fprintf(os.Stderr, "  copilot: %v\n", cerr)
					} else {
						fmt.Printf("  copilot: socket %s (0600)\n", sockPath)
					}
				} else {
					fmt.Println("  copilot: dormancy (socket off — ask/confirm reach the engine via the socket only when armed)")
				}
			}
			// TUI-BT-B: Bubble Tea interactive session - attached to the M1
			// console (rt.View) and bound to runCtx. q/Ctrl+C (or a system
			// signal) exits the program and cancels runCtx so the engine,
			// embed worker, and risk ledger flush cleanly before shutdown.
			if *tuiOn && rt != nil && rt.View != nil {
				if !rt.View.SetTheme(*tuiTheme) {
					fmt.Fprintf(os.Stderr, "  tui: unknown theme %q (foxnet|tokyo-night|catppuccin|high-contrast) - using foxnet\n", *tuiTheme)
				}
				// WIRE-MERGE: live CONSOLE prompt -> copilot dispatch (confirm/inject/
				// directive/inform prefixes; bare text = inform). nil copilot
				// (memory plane disabled) degrades cleanly instead of crashing.
				promptFn := func(ctx context.Context, in string) (string, error) {
					if promptCop == nil {
						return "", fmt.Errorf("copilot unavailable (memory plane disabled)")
					}
					in = strings.TrimSpace(in)
					switch {
					case strings.HasPrefix(in, "confirm:"):
						d, err := promptCop.Affirm(ctx, strings.TrimSpace(strings.TrimPrefix(in, "confirm:")))
						if err != nil {
							return "", err
						}
						return fmt.Sprintf("directive %s/%s affirmed (Effective=%v)", d.Scope, d.Action, d.Effective), nil
					case strings.HasPrefix(in, "inform:"), strings.HasPrefix(in, "inject:"), strings.HasPrefix(in, "directive:"):
						return runAsk(ctx, promptCop, in)
					default:
						return runAsk(ctx, promptCop, "inform:"+in)
					}
				}
				prog := tui.NewProgram(runCtx, rt.View, tui.ModelOptions{OnPrompt: promptFn})
				fmt.Println("  tui: interactive session - press ? for keys, q/Ctrl+C to quit")
				if _, perr := prog.Run(); perr != nil {
					fmt.Fprintf(os.Stderr, "  tui: %v\n", perr)
				}
				fmt.Println("  tui: session exited - shutting down engine")
				stop() // cancel runCtx: engine/embed/ledger flush; the wait below returns immediately
			}
		}
		fmt.Println("m1: running — waiting for SIGINT/SIGTERM to shut down")
		<-runCtx.Done()
		fmt.Println("m1: shutdown signal received — engine exiting")
		return
	}
}

// board is the live market board + live-data target registry (M2-AUD-02): one
// paged /events?status=open&with_nested_markets=true&with_milestones=true walk
// (P2 class) supplies market metadata (REAL close_time/status/rules — the
// underwriter never guesses) and the active city / milestone / event targets
// that /live_data/* feeds resolve against (M2-AUD-01). The walk is refreshed
// PERIODICALLY (M2-AUD-07): Markets() re-walks at most every boardWalkInterval
// — driven by the research pass cadence, so P2/P3 choke parking naturally
// throttles it — letting transient boot failures recover and newly
// opened/closed events update the board + feed targets.
type board struct {
	mu           sync.Mutex
	cl           *exchange.Client
	markets      []domain.Market
	cities       []string
	milestones   []string
	eventTickers []string
	seriesOf     map[string]string // event_ticker -> series_ticker (forecast feed)
	lastWalk     time.Time         // periodic-refresh guard (M2-AUD-07)
	walking      bool              // single-flight walk guard
}

// boardWalkInterval bounds board refresh frequency (the research pass cadence
// is the actual pacing; this is a safety floor).
const boardWalkInterval = 60 * time.Second

// newBoard wires the events-walk board.
func newBoard(cl *exchange.Client) *board {
	return &board{cl: cl, seriesOf: map[string]string{}}
}

// eventResp mirrors the nested /events payload (openapi.yaml EventData/Market).
type eventResp struct {
	Events []struct {
		EventTicker  string `json:"event_ticker"`
		SeriesTicker string `json:"series_ticker"`
		Title        string `json:"title"`
		Category     string `json:"category"`
		Markets      []struct {
			Ticker         string `json:"ticker"`
			Title          string `json:"title"`
			Status         string `json:"status"`
			CloseTime      string `json:"close_time"`
			RulesPrimary   string `json:"rules_primary"`
			RulesSecondary string `json:"rules_secondary"`
		} `json:"markets"`
	} `json:"events"`
	Milestones []struct {
		ID string `json:"id"`
	} `json:"milestones"`
	Cursor string `json:"cursor"`
}

// walk fetches the open board and refreshes markets + targets. Single-flight
// (a concurrent walk returns immediately); errors degrade to last-known.
func (b *board) walk(ctx context.Context) {
	b.mu.Lock()
	if b.walking {
		b.mu.Unlock()
		return
	}
	b.walking = true
	b.lastWalk = time.Now()
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.walking = false
		b.mu.Unlock()
	}()
	b.doWalk(ctx)
}

// maybeWalk triggers a periodic refresh if the last walk aged past the
// interval AND no walk is in flight (called from Markets()).
func (b *board) maybeWalk() {
	b.mu.Lock()
	stale := !b.walking && time.Since(b.lastWalk) >= boardWalkInterval
	b.mu.Unlock()
	if !stale {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b.walk(ctx)
}

func (b *board) doWalk(ctx context.Context) {
	var (
		cursor string
		events []eventResp
		pages  int
	)
	for {
		params := url.Values{
			"status":              {"open"},
			"with_nested_markets": {"true"},
			"with_milestones":     {"true"},
			"limit":               {"200"},
		}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := b.cl.AuthedGetClass(ctx, exchange.P2, "/trade-api/v2/events", params)
		if err != nil {
			return // degrade to last-known board
		}
		var resp eventResp
		if err := json.Unmarshal(body, &resp); err != nil {
			return
		}
		events = append(events, resp)
		pages++
		if resp.Cursor == "" || len(resp.Events) == 0 || pages >= 10 {
			break
		}
		cursor = resp.Cursor
	}

	seen := map[string]bool{}
	cities := map[string]bool{}
	milestones := map[string]bool{}
	eventTickers := map[string]bool{}
	seriesOf := map[string]string{}
	var markets []domain.Market
	for _, pg := range events {
		for _, ev := range pg.Events {
			if ev.EventTicker == "" {
				continue
			}
			eventTickers[ev.EventTicker] = true
			if ev.SeriesTicker != "" {
				seriesOf[ev.EventTicker] = ev.SeriesTicker
			}
			for _, alias := range cityAliases {
				if strings.Contains(strings.ToLower(ev.Title), alias.Name) {
					cities[alias.ID] = true
				}
			}
			for _, m := range ev.Markets {
				if m.Status != "active" && m.Status != "open" {
					continue
				}
				if seen[m.Ticker] {
					continue // paging can repeat markets — dedupe
				}
				seen[m.Ticker] = true
				dm := domain.Market{
					Ticker: m.Ticker, Series: ev.SeriesTicker, Category: ev.Category,
					Status: m.Status, Title: m.Title, Rules: m.RulesPrimary,
				}
				if dm.Title == "" {
					dm.Title = ev.Title
				}
				if dm.Rules == "" {
					dm.Rules = m.RulesSecondary
				}
				if t, err := time.Parse(time.RFC3339, m.CloseTime); err == nil {
					dm.CloseAt = t
				}
				markets = append(markets, dm)
			}
		}
		for _, ms := range pg.Milestones {
			if ms.ID != "" {
				milestones[ms.ID] = true
			}
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(markets) > 0 {
		b.markets = markets
	}
	b.cities = sortedKeys(cities)
	b.milestones = sortedKeys(milestones)
	b.eventTickers = sortedKeys(eventTickers)
	b.seriesOf = seriesOf
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// cityAliases maps title substrings to canonical weather-index city IDs.
var cityAliases = []struct{ Name, ID string }{
	{"miami", "miami"}, {"new york", "nyc"}, {"newyork", "nyc"}, {"chicago", "chicago"},
	{"phoenix", "phoenix"}, {"dallas", "dallas"}, {"houston", "houston"},
	{"san francisco", "sanfrancisco"}, {"sanfrancisco", "sanfrancisco"}, {"seattle", "seattle"},
	{"boston", "boston"}, {"washington", "washington"}, {"denver", "denver"},
	{"los angeles", "losangeles"}, {"losangeles", "losangeles"}, {"atlanta", "atlanta"},
	{"philadelphia", "philadelphia"}, {"detroit", "detroit"}, {"minneapolis", "minneapolis"},
	{"las vegas", "lasvegas"}, {"san diego", "sandiego"}, {"portland", "portland"},
	{"new orleans", "neworleans"},
}

// Markets returns the current board (live metadata for research), refreshing
// it periodically (M2-AUD-07): a walk older than boardWalkInterval triggers a
// re-walk so transient boot failures recover and newly opened/closed events
// update both the board and the feed targets.
func (b *board) Markets() []domain.Market {
	b.maybeWalk()
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]domain.Market(nil), b.markets...)
}

// LookupMarket is a LOCK-ONLY read (no maybeWalk, no HTTP I/O — M2BC-AUD-08):
// safe to call from the durable bus consumer's embedder meta.
func (b *board) LookupMarket(ticker string) (domain.Market, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range b.markets {
		if m.Ticker == ticker {
			return m, true
		}
	}
	return domain.Market{}, false
}

// Resolve maps a feed spec to a concrete live path — or reports no active
// target (the feed is skipped, never requested with literal "{...}") (M2-AUD-01).
func (b *board) Resolve(spec research.FeedSpec) (string, url.Values, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch spec.Kind {
	case "kalshi.weather":
		if len(b.cities) == 0 {
			return "", nil, false
		}
		p := strings.Replace(spec.Path, "{city}", url.PathEscape(b.cities[0]), 1)
		return p, url.Values{"last_sec": {"600"}}, true
	case "kalshi.weather.calibrations":
		if len(b.cities) == 0 {
			return "", nil, false
		}
		p := strings.Replace(spec.Path, "{city}", url.PathEscape(b.cities[0]), 1)
		return p, nil, true
	case "kalshi.milestone":
		if len(b.milestones) == 0 {
			return "", nil, false
		}
		p := strings.Replace(spec.Path, "{milestone_id}", b.milestones[0], 1)
		return p, nil, true
	case "kalshi.events":
		if len(b.eventTickers) == 0 {
			return "", nil, false
		}
		p := strings.Replace(spec.Path, "{event_ticker}", url.PathEscape(b.eventTickers[0]), 1)
		return p, nil, true
	case "kalshi.events.forecast":
		evTk, serTk := "", ""
		for ev, ser := range b.seriesOf { // any pair (deterministic single pick)
			evTk, serTk = ev, ser
			break
		}
		if evTk == "" || serTk == "" {
			return "", nil, false
		}
		p := strings.Replace(spec.Path, "{series_ticker}", url.PathEscape(serTk), 1)
		p = strings.Replace(p, "{event_ticker}", url.PathEscape(evTk), 1)
		end := time.Now().UTC().Truncate(time.Minute)
		start := end.Add(-3 * time.Hour)
		return p, url.Values{
			"percentiles":     {"5000"},
			"start_ts":        {fmt.Sprintf("%d", start.Unix())},
			"end_ts":          {fmt.Sprintf("%d", end.Unix())},
			"period_interval": {"60"},
		}, true
	case "kalshi.live_data.batch":
		if len(b.milestones) == 0 {
			return "", nil, false
		}
		// openapi.yaml: milestone_ids is style=form, explode=true (repeated
		// query keys) with maxItems: 100 (M2-AUD-06).
		ids := b.milestones
		if len(ids) > 100 {
			ids = ids[:100]
		}
		return spec.Path, url.Values{"milestone_ids": append([]string(nil), ids...)}, true
	}
	return "", nil, false
}

// modelsUseProvider reports whether the configured chat route (primary or
// fallback ladder) uses the named provider — the §15.10.4 trigger for sharing
// one SlotArbiter with background embedding batches.
func modelsUseProvider(m config.Models, name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return false
	}
	// PROVIDERS-MERGE S1: modelRefs are "<providerID>/<remoteModel>" — match
	// the bare provider id as a PREFIX ("freeinference" matches
	// "freeinference/deepseek-v4-flash") OR an exact ref.
	match := func(ref string) bool {
		r := strings.ToLower(strings.TrimSpace(ref))
		return r == name || strings.HasPrefix(r, name+"/")
	}
	if match(m.Primary) {
		return true
	}
	for _, n := range m.Ladder {
		if match(n) {
			return true
		}
	}
	return false
}

// buildLLMProviders builds the OpenAI-compatible chat providers for the
// configured models.primary + models.ladder (deduplicated, order-preserving
// modelRefs) using the resolved per-provider endpoints (APIKey env-only).
// Returns the providers plus the skipped refs (missing key / unknown provider)
// — names only, NEVER keys.
func buildLLMProviders(cfg config.Resolved) ([]research.Provider, []string) {
	modelRefs := make([]string, 0, 1+len(cfg.Models.Ladder))
	seen := map[string]bool{}
	add := func(ref string) {
		ref = strings.TrimSpace(ref)
		if ref == "" || seen[ref] {
			return
		}
		seen[ref] = true
		modelRefs = append(modelRefs, ref)
	}
	add(cfg.Models.Primary)
	for _, ref := range cfg.Models.Ladder {
		add(ref)
	}
	endpoints := make(map[string]research.ProviderEndpoint, len(cfg.Models.Providers))
	for id, pc := range cfg.Models.Providers {
		endpoints[id] = research.ProviderEndpoint{
			ID: id, BaseURL: pc.BaseURL, APIKey: pc.APIKey,
		}
	}
	return research.BuildProviders(modelRefs, endpoints)
}

// buildWebProviders constructs the §10.4/§10.5+WIRE-A web-search adapters from
// the env keys (EXA/LINKUP/TINYFISH/BRAVE/TAVILY/SERPER_API_KEY — NEVER
// logged) so PlaneOptions.Web + the copilot Search hook only contain providers
// that are actually enabled; absent keys leave the feed strictly disabled.
func buildWebProviders() map[string]research.WebProvider {
	prov := map[string]research.WebProvider{}
	if k := os.Getenv("EXA_API_KEY"); k != "" {
		prov["web.exa"] = research.NewExaAdapter(k, "https://api.exa.ai", nil, 5)
	}
	if k := os.Getenv("LINKUP_API_KEY"); k != "" {
		prov["web.linkup"] = research.NewLinkupAdapter(k, "https://api.linkup.so/v1/search", nil, 5)
	}
	if k := os.Getenv("TINYFISH_API_KEY"); k != "" {
		prov["web.tinyfish"] = research.NewTinyFishAdapter(k, "https://api.search.tinyfish.ai", nil, 5)
	}
	// WIRE-MERGE: three more env-only adapters (default base URLs internal).
	if k := os.Getenv("BRAVE_API_KEY"); k != "" {
		prov["web.brave"] = research.NewBraveAdapter(k, "", nil, 5)
	}
	if k := os.Getenv("TAVILY_API_KEY"); k != "" {
		prov["web.tavily"] = research.NewTavilyAdapter(k, "", nil, 5)
	}
	if k := os.Getenv("SERPER_API_KEY"); k != "" {
		prov["web.serper"] = research.NewSerperAdapter(k, "", nil, 5)
	}
	return prov
}

// newCorrID is a fresh per-pass correlation id (M2-AUD-03 — never static).
// cwdForKillSwitch returns the process working directory as the KILL_SWITCH
// search root (repo root / cwd — §18.5.1).
func cwdForKillSwitch() string {
	d, _ := os.Getwd()
	return d
}

func newCorrID() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return "c-" + hex.EncodeToString(b)
}

// runAsk executes one --ask copilot request:
//   - "inform:<question>"            -> memory-grounded answer
//   - "inject:domain:type:id:kind:note" -> operator fact injection (§17.4)
//   - "directive:scope:action"       -> proposal_status recorded (§17.5)
func runAsk(ctx context.Context, cop *copilot.Copilot, ask string) (string, error) {
	ask = strings.TrimSpace(ask)
	switch {
	case strings.HasPrefix(ask, "inform:"):
		return cop.Inform(ctx, strings.TrimSpace(strings.TrimPrefix(ask, "inform:")), "cli")
	case strings.HasPrefix(ask, "inject:"):
		parts := strings.Split(strings.TrimPrefix(ask, "inject:"), ":")
		if len(parts) < 4 {
			return "", fmt.Errorf("inject needs domain:type:id:kind[:note]")
		}
		dom, etype, eid, kind := parts[0], parts[1], parts[2], parts[3]
		note := ""
		if len(parts) > 4 {
			note = strings.Join(parts[4:], ":")
		}
		return cop.Inject(ctx, dom, etype, eid, kind, map[string]any{"text": note}, note)
	case strings.HasPrefix(ask, "directive:"):
		parts := strings.Split(strings.TrimPrefix(ask, "directive:"), ":")
		if len(parts) < 2 {
			return "", fmt.Errorf("directive needs scope:action")
		}
		d := domain.DirectivePayload{Scope: parts[0], Action: parts[1], RequestedBy: "operator.cli", Status: "proposed"}
		if len(parts) > 2 {
			d.RequestID = parts[2]
		}
		if err := cop.Directive(ctx, d); err != nil {
			return "", err
		}
		return fmt.Sprintf("directive %s/%s recorded (%s)", d.Scope, d.Action, d.Status), nil
	}
	return "", fmt.Errorf("--ask must start with inform: | inject: | directive:")
}

// socketFlagOrDefault returns the copilot socket path: the explicit flag if
// set, else ~/.kalshi/copilot.sock (M2BC-AUD-07 — no directive-gating).
func socketFlagOrDefault(flagPath string) string {
	if flagPath != "" {
		return flagPath
	}
	return defaultHome() + "/.kalshi/copilot.sock"
}

// socketExists reports whether the copilot socket file is present (the probe
// for --ask/--confirm routing — M2BC-AUD-07).
func socketExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// askToMsg converts a --ask string to the socket wire message.
func askToMsg(ask string) (string, copilot.Msg) {
	ask = strings.TrimSpace(ask)
	switch {
	case strings.HasPrefix(ask, "inform:"):
		return "inform", copilot.Msg{Kind: "inform", Text: strings.TrimSpace(strings.TrimPrefix(ask, "inform:"))}
	case strings.HasPrefix(ask, "inject:"):
		parts := strings.Split(strings.TrimPrefix(ask, "inject:"), ":")
		m := copilot.Msg{Kind: "inject", Domain: parts[0], EntityType: parts[1], EntityID: parts[2], FactKind: parts[3]}
		if len(parts) > 4 {
			m.Note = strings.Join(parts[4:], ":")
			m.Payload = map[string]any{"text": m.Note}
		}
		return "inject", m
	case strings.HasPrefix(ask, "directive:"):
		parts := strings.Split(strings.TrimPrefix(ask, "directive:"), ":")
		d := domain.DirectivePayload{Scope: parts[0], Action: parts[1], RequestedBy: "operator.cli", Status: "proposed"}
		if len(parts) > 2 {
			d.RequestID = parts[2]
		}
		return "directive", copilot.Msg{Kind: "directive", Directive: d}
	}
	return "inform", copilot.Msg{Kind: "inform", Text: ask}
}

// environMap flattens os.Environ() into a map for config resolution (§18.1).
func environMap() map[string]string {
	m := map[string]string{}
	for _, kv := range os.Environ() {
		if i := strings.IndexByte(kv, '='); i > 0 {
			m[kv[:i]] = kv[i+1:]
		}
	}
	return m
}

// validateBase enforces §18.3/§18.5: scheme http(s), host present, path EMPTY.
func validateBase(b string) error {
	u, err := url.Parse(b)
	if err != nil {
		return err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("scheme must be http(s), got %q", u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("host required")
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("path must be empty (the client owns the /trade-api/v2 prefix); got %q", u.Path)
	}
	if strings.Contains(b, "trade-api/v2") {
		return fmt.Errorf("the base must NOT include /trade-api/v2 (client appends it)")
	}
	return nil
}

// newRunID generates a per-process run id (§14: per process — two concurrent
// runs must not share one, or replay attribution corrupts).
func newRunID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return "r-" + hex.EncodeToString(b)
}

func defaultHome() string {
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return "."
}

// runSimCLI dispatches `kalshi sim <subcommand>` (v2.10 SIM-MERGE §2). The only
// subcommand today is `sim snapshot`, which atomically captures the soak audit
// JSONL + memory.db with a WAL-safe SQLite copy (replay.CaptureSnapshot).
func runSimCLI(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "snapshot" {
		fmt.Fprintln(stderr, "usage: kalshi sim snapshot --out <dir> [--from-audit-dir <dir>] [--from-memory-db <path>] [--from-baseline <path>] [--json]")
		return 2
	}
	fs := flag.NewFlagSet("sim snapshot", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := defaultHome()
	defaultAudit := filepath.Join(home, ".kalshi", "logs", "audit")
	defaultMem := filepath.Join(home, ".kalshi", "data", "memory.db")
	defaultBaseline := filepath.Join(home, ".kalshi", "soak-v2.baseline.json")
	fromAudit := fs.String("from-audit-dir", defaultAudit, "source soak audit JSONL dir (read-only)")
	fromMem := fs.String("from-memory-db", defaultMem, "source memory.db SQLite path (WAL-safe read-only copy)")
	fromBaseline := fs.String("from-baseline", defaultBaseline, "optional source baseline manifest (run_id/commit metadata)")
	out := fs.String("out", "", "output snapshot dir (required; must not overlap any source or live dir)")
	jsonOut := fs.Bool("json", false, "emit the manifest as JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "sim snapshot: unexpected argument(s): %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	if strings.TrimSpace(*out) == "" {
		fmt.Fprintln(stderr, "sim snapshot: --out is required")
		return 2
	}
	// The default baseline is optional: if the operator did not pass it
	// explicitly and the file does not exist, omit it rather than failing on
	// a fresh install. An explicitly-passed missing baseline still errors.
	baseline := *fromBaseline
	baselineExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "from-baseline" {
			baselineExplicit = true
		}
	})
	if baseline != "" && !baselineExplicit {
		if _, err := os.Stat(baseline); err != nil {
			baseline = ""
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	man, err := replay.CaptureSnapshot(ctx, replay.SnapshotOptions{
		FromAuditDir: *fromAudit,
		FromMemoryDB: *fromMem,
		FromBaseline: baseline,
		OutDir:       *out,
	})
	if err != nil {
		fmt.Fprintf(stderr, "sim snapshot: %v\n", err)
		return 1
	}
	if *jsonOut {
		raw, err := json.MarshalIndent(man, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "sim snapshot: encode json: %v\n", err)
			return 2
		}
		fmt.Fprintln(stdout, string(raw))
		return 0
	}
	fmt.Fprintf(stdout, "KALSHI SIM SNAPSHOT · %s\n", man.SchemaVersion)
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "field\tvalue")
	fmt.Fprintf(tw, "captured_at\t%s\n", man.CapturedAt.Format(time.RFC3339))
	fmt.Fprintf(tw, "source_run_id\t%s\n", man.SourceRunID)
	fmt.Fprintf(tw, "source_commit\t%s\n", man.SourceCommit)
	fmt.Fprintf(tw, "demo_only\t%v\n", man.DemoOnly)
	fmt.Fprintf(tw, "event_count\t%d\n", man.EventCount)
	fmt.Fprintf(tw, "vector_count\t%d\n", man.VectorCount)
	fmt.Fprintf(tw, "audit_sha256\t%s\n", man.AuditSHA256)
	fmt.Fprintf(tw, "memory_db_sha256\t%s\n", man.MemoryDBSHA256)
	fmt.Fprintf(tw, "out_dir\t%s\n", *out)
	_ = tw.Flush()
	return 0
}
