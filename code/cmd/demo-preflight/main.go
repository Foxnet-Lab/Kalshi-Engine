// Command demo-preflight is a small read-only Demo probe (M0 demo-creds boot
// check + §12.3/§19.1 V2 endpoint verification before the 48h soak). It uses
// ONLY the existing signed M1/M2 REST client and performs strictly GET calls:
// exchange status, portfolio balance, and account endpoint_costs. No order or
// any other write path is imported or called.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"kalshi-v2/internal/exchange"
)

const defaultDemoBaseURL = "https://external-api.demo.kalshi.co"

type checkResult struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

type endpointPresence struct {
	Endpoint string   `json:"endpoint"`
	Present  bool     `json:"present"`
	Matches  []string `json:"matches,omitempty"`
}

type preflightReport struct {
	BaseURL       string             `json:"base_url"`
	Checks        []checkResult      `json:"checks"`
	V2Endpoints   []endpointPresence `json:"v2_endpoints"`
	AllV2Present  bool               `json:"all_v2_endpoints_present"`
	EndpointCount int                `json:"endpoint_count"`
	DefaultCost   int                `json:"default_cost,omitempty"`
	Tier          string             `json:"tier,omitempty"`
	Pass          bool               `json:"pass"`
}

var v2Endpoints = []string{
	"/portfolio/events/orders",
	"/portfolio/events/orders/{order_id}",
	"/amend",
	"/decrease",
	"/with_exit_trigger",
	"/portfolio/order_groups/create",
}

func main() {
	os.Exit(Run(os.Args[1:], os.Stdout, os.Stderr))
}

// Run executes the probe with process environment credentials.
func Run(args []string, stdout, stderr io.Writer) int {
	return run(args, stdout, stderr, os.Getenv)
}

func run(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	fs := flag.NewFlagSet("demo-preflight", flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("base-url", defaultDemoBaseURL, "Demo REST base URL (scheme+host)")
	jsonOut := fs.Bool("json", false, "emit structured JSON report")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "demo-preflight: unexpected argument(s): %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	keyID := strings.TrimSpace(getenv("KALSHI_KEY_ID"))
	keyFile := strings.TrimSpace(getenv("KALSHI_KEY_FILE"))
	if keyID == "" || keyFile == "" {
		fmt.Fprintln(stderr, "demo-preflight: missing env credentials: KALSHI_KEY_ID and KALSHI_KEY_FILE are required (exit 2)")
		return 2
	}
	if err := validateBaseURL(*baseURL); err != nil {
		fmt.Fprintf(stderr, "demo-preflight: --base-url: %v\n", err)
		return 1
	}
	cl, err := exchange.New(exchange.Config{
		BaseURL: *baseURL, KeyID: keyID, KeyFile: keyFile,
		DryRun: true, Timeout: 15 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(stderr, "demo-preflight: client: %v\n", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	report := probe(ctx, cl, *baseURL)
	if *jsonOut {
		raw, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "demo-preflight: encode json: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, string(raw))
	} else {
		writeHuman(stdout, report)
	}
	if report.Pass {
		return 0
	}
	return 1
}

func probe(ctx context.Context, cl *exchange.Client, baseURL string) preflightReport {
	rep := preflightReport{BaseURL: baseURL}

	// 1) GET /trade-api/v2/exchange/status
	statusCheck := checkResult{Name: "exchange.status", Path: "/trade-api/v2/exchange/status"}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, statusCheck.Path, nil); err != nil {
		statusCheck.Detail = err.Error()
	} else {
		var obj map[string]any
		if jerr := json.Unmarshal(body, &obj); jerr != nil || obj == nil {
			statusCheck.Detail = "invalid JSON response"
		} else {
			statusCheck.OK = true
			statusCheck.Detail = "status endpoint reachable"
		}
	}
	rep.Checks = append(rep.Checks, statusCheck)

	// 2) GET /trade-api/v2/portfolio/balance
	balCheck := checkResult{Name: "portfolio.balance", Path: "/trade-api/v2/portfolio/balance"}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, balCheck.Path, nil); err != nil {
		balCheck.Detail = err.Error()
	} else {
		var obj map[string]any
		if jerr := json.Unmarshal(body, &obj); jerr != nil || obj == nil {
			balCheck.Detail = "invalid JSON response"
		} else if _, ok1 := obj["balance"]; !ok1 {
			if _, ok2 := obj["balance_dollars"]; !ok2 {
				balCheck.Detail = "response missing balance/balance_dollars"
			}
		}
		if balCheck.Detail == "" {
			balCheck.OK = true
			if bd, ok := obj["balance_dollars"]; ok {
				balCheck.Detail = fmt.Sprintf("balance_dollars=%v", bd)
			} else {
				balCheck.Detail = fmt.Sprintf("balance=%v", obj["balance"])
			}
		}
	}
	rep.Checks = append(rep.Checks, balCheck)

	// 3) GET /trade-api/v2/account/endpoint_costs — inspect V2 write endpoint presence.
	costsCheck := checkResult{Name: "account.endpoint_costs", Path: "/trade-api/v2/account/endpoint_costs"}
	rows := []endpointCostRow{}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, costsCheck.Path, nil); err != nil {
		costsCheck.Detail = err.Error()
	} else {
		var resp endpointCostsResp
		if jerr := json.Unmarshal(body, &resp); jerr != nil {
			costsCheck.Detail = "invalid JSON response: " + jerr.Error()
		} else if resp.DefaultCost == nil && len(resp.EndpointCosts) == 0 && resp.Tier == "" {
			costsCheck.Detail = "response missing default_cost and endpoint_costs"
		} else {
			rows = resp.EndpointCosts
			if resp.DefaultCost != nil {
				rep.DefaultCost = *resp.DefaultCost
			}
			rep.Tier = resp.Tier
			costsCheck.OK = true
			costsCheck.Detail = fmt.Sprintf("%d endpoint cost rows, default_cost=%d", len(rows), rep.DefaultCost)
		}
	}
	rep.Checks = append(rep.Checks, costsCheck)
	rep.EndpointCount = len(rows)

	rep.AllV2Present = costsCheck.OK
	for _, target := range v2Endpoints {
		ep := endpointPresence{Endpoint: target}
		for _, row := range rows {
			n := normalizeEndpointPath(row.Path)
			if endpointMatches(target, n) {
				m := strings.ToUpper(strings.TrimSpace(row.Method)) + " " + row.Path
				ep.Matches = append(ep.Matches, m)
			}
		}
		sort.Strings(ep.Matches)
		ep.Present = len(ep.Matches) > 0
		if !ep.Present {
			rep.AllV2Present = false
		}
		rep.V2Endpoints = append(rep.V2Endpoints, ep)
	}

	rep.Pass = rep.AllV2Present
	for _, c := range rep.Checks {
		if !c.OK {
			rep.Pass = false
		}
	}
	return rep
}

type endpointCostsResp struct {
	DefaultCost   *int              `json:"default_cost"`
	EndpointCosts []endpointCostRow `json:"endpoint_costs"`
	Tier          string            `json:"tier"`
}

type endpointCostRow struct {
	Method string      `json:"method"`
	Path   string      `json:"path"`
	Cost   json.Number `json:"cost"`
}

func normalizeEndpointPath(p string) string {
	p = strings.TrimSpace(p)
	if i := strings.IndexAny(p, "?#"); i >= 0 {
		p = p[:i]
	}
	if strings.HasPrefix(p, "http://") || strings.HasPrefix(p, "https://") {
		if u, err := url.Parse(p); err == nil {
			p = u.Path
		}
	}
	p = strings.TrimPrefix(p, "/trade-api/v2")
	p = strings.ReplaceAll(p, ":order_id", "{order_id}")
	p = strings.TrimSuffix(p, "/")
	if p == "" {
		return "/"
	}
	return p
}

func endpointMatches(target, normalizedPath string) bool {
	switch target {
	case "/portfolio/events/orders":
		return normalizedPath == target || strings.HasSuffix(normalizedPath, target)
	case "/portfolio/events/orders/{order_id}":
		return strings.HasSuffix(normalizedPath, "/portfolio/events/orders/{order_id}") ||
			strings.HasSuffix(normalizedPath, "/portfolio/events/orders/:order_id")
	case "/amend":
		return strings.Contains(normalizedPath, "/amend")
	case "/decrease":
		return strings.Contains(normalizedPath, "/decrease")
	case "/with_exit_trigger":
		return strings.Contains(normalizedPath, "/with_exit_trigger")
	case "/portfolio/order_groups/create":
		return strings.Contains(normalizedPath, "/portfolio/order_groups/create")
	}
	return false
}

func validateBaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if u.Host == "" {
		return fmt.Errorf("missing host")
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("base URL must be scheme+host with empty path (got %q)", u.Path)
	}
	return nil
}

func writeHuman(w io.Writer, rep preflightReport) {
	fmt.Fprintf(w, "DEMO PREFLIGHT · base=%s\n", rep.BaseURL)
	for _, c := range rep.Checks {
		status := "PASS"
		if !c.OK {
			status = "FAIL"
		}
		fmt.Fprintf(w, "[%s] GET %s — %s\n", status, c.Path, c.Detail)
	}
	fmt.Fprintln(w, "V2 endpoints:")
	for _, ep := range rep.V2Endpoints {
		status := "missing"
		if ep.Present {
			status = "present"
		}
		line := fmt.Sprintf("  [%s] %s", status, ep.Endpoint)
		if len(ep.Matches) > 0 {
			line += " (" + strings.Join(ep.Matches, "; ") + ")"
		}
		fmt.Fprintln(w, line)
	}
	verdict := "PASS"
	if !rep.Pass {
		verdict = "FAIL"
	}
	fmt.Fprintf(w, "PREFLIGHT: %s\n", verdict)
}
