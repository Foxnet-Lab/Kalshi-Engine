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
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kalshi-v2/internal/app"
	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/read"
	"kalshi-v2/internal/research"
)

func main() {
	var (
		base         = flag.String("base", "https://external-api.demo.kalshi.co", "REST base — scheme+host only, empty path (§12.1/§18.3); the client owns the /trade-api/v2 prefix")
		keyID        = flag.String("key-id", os.Getenv("KALSHI_KEY_ID"), "API key id (KALSHI-ACCESS-KEY)")
		keyFile      = flag.String("key-file", os.Getenv("KALSHI_KEY_FILE"), "private-key PEM path (Ed25519 PKCS#8 or RSA)")
		dryRun       = flag.Bool("dry-run", true, "I8: paper default; live requires --dry-run=false + --allow-real")
		allowReal    = flag.Bool("allow-real", false, "required (with --dry-run=false) for live")
		allowDemo    = flag.Bool("allow-demo", os.Getenv("KALSHI_ALLOW_DEMO") == "1", "permit the demo base in live mode (§18.5 gating table; KALSHI_ALLOW_DEMO=1 sets the default)")
		auditDir     = flag.String("audit-dir", defaultHome()+"/.kalshi/logs/audit", "JSONL audit stream dir (§14)")
		skipNet      = flag.Bool("no-net", false, "skip network boot checks (CI/offline): contract + costs are skipped, credentials not required")
		qpuFeed      = flag.String("qpu-feed", "", "path to qpu_priors.json artifact (empty = QPU seam disabled; missing/invalid/expired logs a warning and runs 100% classically)")
		qpuPoll      = flag.Duration("qpu-poll-interval", 30*time.Second, "QPU file poll interval (mtime/SHA-256 dedup)")
		qpuLane      = flag.String("qpu-lane-mode", "shadow", "QPU lane mode: shadow (score in §8 calibration only) or active (participates in Decide if §8-unfrozen)")
		tierFlag     = flag.String("tier", "basic", "fallback account tier (§18.6; live discovery wins when available)")
		m1On         = flag.Bool("m1", false, "enable M1 runtime: book hub + persistent WS + sweeper + governor levers (needs --ws-url or a derivable base)")
		m2On         = flag.Bool("m2", false, "enable M2 research plane: context assembler + /live_data feeds + LLM pipeline + underwriter + AGENTS tab")
		configPath   = flag.String("config", config.DefaultPath(), "config file path (§18.1: ~/.kalshi/config.json by default)")
		uwBudget     = flag.Int("uw-hourly-budget", 5, "approved placements per rolling hour, persisted (I4, §18.3)")
		uwTimeout    = flag.Duration("uw-timeout", 10*time.Second, "underwriter advisory timeout -> fail-open to static caps + banner (I4, §18.3)")
		bookUpdateMS = flag.Int("book-update-ms", 100, "WS orderbook_delta update_interval_ms (0/100/1000; M1-AUD-06)")
		wsProbe      = flag.Bool("ws-probe", true, "boot WS + user-ws handshake/subscribe probe (§12.1); WARN-only when offline/M1")
		wsURL        = flag.String("ws-url", "", "override market-data WS URL (default: derived from --base per §12.1)")
		userWSURL    = flag.String("user-ws-url", "", "override user-ws URL (default: wss://user-ws.kalshi.com/...)")
	)
	flag.Parse()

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
		}
	})
	cfg := cfgFile.Resolve(environMap(), cli)
	if err := bus.Publishf("config", domain.EvConfigResolved, "", "", domain.ConfigResolvedPayload{Keys: cfg.KeyValues()}); err != nil {
		fmt.Fprintf(os.Stderr, "boot warn: config dump: %v\n", err)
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

	// M1 runtime (M1-BUNDLE-SPEC): book hub + persistent WS + sweeper + levers.
	// Blocking lifecycle (M1-HOTFIX-3 §5): --m1 keeps the process alive until a
	// shutdown signal, then tears down cleanly.
	if *m2On && !*m1On {
		fmt.Println("  m2: WARN --m2 requires --m1 (research books come from the M1 hub); --m2 ignored")
	}
	if *m1On {
		mws, _, derr := exchange.DeriveWSURLs(*base)
		if *wsURL != "" {
			mws = *wsURL
		}
		runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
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
			})
			if err != nil {
				fmt.Fprintf(os.Stderr, "  m1: %v\n", err)
			} else {
				fmt.Printf("  m1: book hub + ws (%s) + sweeper online (hot=%d)\n",
					mws, rt.Hub.Stats().Hot)
			}
			// M2 research plane (M2-SPEC §5): context assembler + canonical
			// /live_data feeds + LLM pipeline + v2 underwriter + AGENTS tab.
			// Providers are registered by future vendor wiring; with none the
			// pipeline degrades to publish-only per §18.7 (never blocks).
			if *m2On && rt != nil && err == nil {
				pl := research.NewPlane(research.PlaneOptions{
					Bus:        bus,
					Conf:       cfg,
					HTTPClient: cl,
					BudgetFile: "",
				})
				rr := app.StartResearch(runCtx, bus, app.ResearchWiring{
					Plane:   pl,
					Markets: boardMarkets(cl),
					Books:   rt.Hub.Latest,
					Corr:    func(tk string) string { return "c-" + tk },
					Cadence: 30 * time.Second,
				})
				_ = rr
				fmt.Printf("  m2: research plane online (feeds=%d, models=%s, publish-only=%v, uw-budget=%d/hr)\n",
					len(pl.Feeds.Stats()), pl.Router.NamesCSV(), !pl.Router.Registered(), cfg.UWHourlyBudget)
			}
		}
		fmt.Println("m1: running — waiting for SIGINT/SIGTERM to shut down")
		<-runCtx.Done()
		fmt.Println("m1: shutdown signal received — engine exiting")
		return
	}
}

// boardMarkets returns the research market source: a cursor-paginated /markets
// walk (P2 class, like the sweeper) carrying REAL close_time/status/Rules so
// the v2 underwriter never guesses (I4). Live /markets returns
// status:"active" and string _fp fields.
func boardMarkets(cl *exchange.Client) func() []domain.Market {
	return func() []domain.Market {
		var (
			cursor string
			out    []domain.Market
			pages  int
		)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for {
			params := url.Values{"limit": {"200"}}
			if cursor != "" {
				params.Set("cursor", cursor)
			}
			body, err := cl.AuthedGetClass(ctx, exchange.P2, "/trade-api/v2/markets", params)
			if err != nil {
				return out
			}
			var resp struct {
				Markets []struct {
					Ticker      string `json:"ticker"`
					Category    string `json:"category"`
					Status      string `json:"status"`
					CloseTime   string `json:"close_time"`
					EventTicker string `json:"event_ticker"`
					Rules       string `json:"rules"`
				} `json:"markets"`
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return out
			}
			pages++
			for _, m := range resp.Markets {
				if m.Status != "active" && m.Status != "open" {
					continue
				}
				dm := domain.Market{Ticker: m.Ticker, Category: m.Category, Status: m.Status, Rules: m.Rules}
				if t, err := time.Parse(time.RFC3339, m.CloseTime); err == nil {
					dm.CloseAt = t
				}
				out = append(out, dm)
			}
			if resp.Cursor == "" || len(resp.Markets) == 0 || pages >= 10 {
				break
			}
			cursor = resp.Cursor
		}
		return out
	}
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
