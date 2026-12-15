// kalshi-v2 — M0 skeleton (per §19 M0 of BUILD-SPEC-V2).
//
// Thin entry point only: parses config, wires the audit bus and exchange
// client, runs the §12.6 boot validation + endpoint-cost fetch against the
// chosen base (demo by default; dry-run is the only permitted mode without
// --allow-real, I8), and prints the M0 report. No decision or write paths yet.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/exchange"
)

func main() {
	var (
		base      = flag.String("base", "https://external-api.demo.kalshi.co", "REST base; must contain trade-api/v2 (§18.3)")
		keyID     = flag.String("key-id", os.Getenv("KALSHI_KEY_ID"), "API key id (KALSHI-ACCESS-KEY)")
		keyFile   = flag.String("key-file", os.Getenv("KALSHI_KEY_FILE"), "private-key PEM path (Ed25519 PKCS#8 or RSA)")
		dryRun    = flag.Bool("dry-run", true, "I8: paper default; live requires --dry-run=false + --allow-real")
		allowReal = flag.Bool("allow-real", false, "required (with --dry-run=false) for live")
		auditDir  = flag.String("audit-dir", defaultHome()+"/.kalshi/logs/audit", "JSONL audit stream dir (§14)")
		skipNet   = flag.Bool("no-net", false, "skip network boot checks (CI/offline): contract + costs are skipped")
	)
	flag.Parse()

	if !strings.Contains(*base, "trade-api/v2") {
		fmt.Fprintf(os.Stderr, "boot fail: --base must contain 'trade-api/v2' (§18.5)\n")
		os.Exit(1)
	}
	if !*dryRun && !*allowReal {
		fmt.Fprintf(os.Stderr, "boot fail: live requires --dry-run=false AND --allow-real (§18.5 gating table)\n")
		os.Exit(1)
	}
	if *keyID == "" || *keyFile == "" {
		fmt.Fprintf(os.Stderr, "boot fail: --key-id and --key-file required (§18.2: creds from flags/env only)\n")
		os.Exit(1)
	}

	bus, err := audit.NewBus(*auditDir, "m0-run")
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: audit bus: %v\n", err)
		os.Exit(1)
	}
	defer bus.Close()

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

	ctx := context.Background()
	fmt.Printf("kalshi-v2 M0 · base=%s · dry-run=%v\n", *base, *dryRun)

	if *skipNet {
		fmt.Println("  network checks skipped (--no-net): contract validation + endpoint costs deferred")
		fmt.Println("M0 partial: types + audit bus compile; contract checks must run against demo.")
		return
	}

	// §12.6 boot contract validation — every read field asserted, never silent-zero.
	if err := cl.ValidateContract(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("  §12.6 contract validation: OK (markets/positions/settlements/balance/orders shapes asserted)")

	// §12.3 endpoint-cost table — schedule against tokens, not req/s.
	if err := cl.FetchEndpointCosts(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "boot fail: endpoint_costs: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("  endpoint_costs: table built (%d endpoints); e.g. GET %s = %d tokens\n",
		len(cl.Costs()), "/trade-api/v2/markets", cl.Cost("GET", "/trade-api/v2/markets"))

	_ = filepath.Base(*auditDir) // (audit dir already created by NewBus)
	fmt.Println("M0 OK: types + audit bus + signed client boot-validate against the API.")
}

func defaultHome() string {
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return "."
}
