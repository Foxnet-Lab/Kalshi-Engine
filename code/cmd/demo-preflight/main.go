// Command demo-preflight is a small read-only Demo probe (M0 demo-creds boot
// check + §12.3/§19.1 V2 endpoint verification before the 48h soak). It uses
// ONLY the existing signed M1/M2 REST client and performs strictly GET calls:
// exchange status, portfolio balance, account endpoint_costs, order_groups, and
// a limit=1 orders read. No order or any other write path is imported/called.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/exchange"
)

const defaultDemoBaseURL = "https://external-api.demo.kalshi.co"

type checkResult struct {
	Name        string `json:"name"`
	Path        string `json:"path"`
	OK          bool   `json:"ok"`
	Detail      string `json:"detail,omitempty"`
	HTTPStatus  int    `json:"http_status,omitempty"`
	Maintenance bool   `json:"maintenance,omitempty"`
}

type endpointPresence struct {
	Endpoint     string   `json:"endpoint"`
	Method       string   `json:"method,omitempty"`
	Present      bool     `json:"present"`
	Source       string   `json:"source,omitempty"` // endpoint_costs|default_cost|missing
	Cost         int      `json:"cost,omitempty"`
	ExpectedCost int      `json:"expected_cost,omitempty"`
	Matches      []string `json:"matches,omitempty"`
	Detail       string   `json:"detail,omitempty"`
}

type preflightReport struct {
	BaseURL        string             `json:"base_url"`
	Checks         []checkResult      `json:"checks"`
	V2Endpoints    []endpointPresence `json:"v2_endpoints"`
	AllV2Present   bool               `json:"all_v2_endpoints_present"`
	EndpointCount  int                `json:"endpoint_count"`
	DefaultCost    int                `json:"default_cost,omitempty"`
	Tier           string             `json:"tier,omitempty"`
	ExchangeActive *bool              `json:"exchange_active,omitempty"`
	TradingActive  *bool              `json:"trading_active,omitempty"`
	Pass           bool               `json:"pass"`
}

type v2EndpointSpec struct {
	Method       string
	Path         string
	NonDefault   bool // explicit endpoint_costs row with required cost 2
	ExpectedCost int
}

var v2Endpoints = []v2EndpointSpec{
	// Non-default sentinel: only an exact DELETE on the Predictions V2 path
	// with cost 2 satisfies this (never GET, never /margin/*).
	{Method: "DELETE", Path: "/portfolio/events/orders/{order_id}", NonDefault: true, ExpectedCost: 2},
	// Default-cost (10-token) V2 write surfaces: when omitted from endpoint_costs[]
	// they resolve via default_cost rather than reporting missing.
	{Method: "POST", Path: "/portfolio/events/orders", ExpectedCost: 10},
	{Method: "POST", Path: "/portfolio/events/orders/{order_id}/amend", ExpectedCost: 10},
	{Method: "POST", Path: "/portfolio/events/orders/{order_id}/decrease", ExpectedCost: 10},
	{Method: "POST", Path: "/portfolio/events/orders/with_exit_trigger", ExpectedCost: 10},
	{Method: "POST", Path: "/portfolio/order_groups/create", ExpectedCost: 10},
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
	requireTrading := fs.Bool("require-trading-active", false, "exit 1 when exchange status reports trading_active=false")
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

	report := probe(ctx, cl, *baseURL, *requireTrading)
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

func probe(ctx context.Context, cl *exchange.Client, baseURL string, requireTradingActive bool) preflightReport {
	rep := preflightReport{BaseURL: baseURL}

	// 1) GET /trade-api/v2/exchange/status (200, or 503 maintenance/shard-0
	// pause with a valid ExchangeStatus JSON body).
	statusCheck := checkResult{Name: "exchange.status", Path: "/trade-api/v2/exchange/status"}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, statusCheck.Path, nil); err != nil {
		if code, errBody, ok := parseStatusError(err, statusCheck.Path); ok && code == 503 {
			statusCheck.HTTPStatus = 503
			var st exchangeStatus
			if jerr := json.Unmarshal([]byte(errBody), &st); jerr == nil && st.ExchangeActive != nil && st.TradingActive != nil {
				rep.ExchangeActive, rep.TradingActive = st.ExchangeActive, st.TradingActive
				statusCheck.OK = true
				statusCheck.Maintenance = true
				statusCheck.Detail = fmt.Sprintf("HTTP 503 maintenance/shard-0 pause (exchange_active=%v trading_active=%v)",
					*st.ExchangeActive, *st.TradingActive)
				if requireTradingActive && !*st.TradingActive {
					statusCheck.OK = false
					statusCheck.Detail += " — --require-trading-active: trading_active=false"
				}
			} else {
				statusCheck.Detail = "HTTP 503 with invalid ExchangeStatus JSON: " + errBody
			}
		} else {
			statusCheck.Detail = err.Error()
		}
	} else {
		statusCheck.HTTPStatus = 200
		var st exchangeStatus
		if jerr := json.Unmarshal(body, &st); jerr != nil || st.ExchangeActive == nil || st.TradingActive == nil {
			statusCheck.Detail = "invalid ExchangeStatus JSON response"
		} else {
			rep.ExchangeActive, rep.TradingActive = st.ExchangeActive, st.TradingActive
			statusCheck.OK = true
			statusCheck.Detail = fmt.Sprintf("HTTP 200 (exchange_active=%v trading_active=%v)",
				*st.ExchangeActive, *st.TradingActive)
			if requireTradingActive && !*st.TradingActive {
				statusCheck.OK = false
				statusCheck.Detail += " — --require-trading-active: trading_active=false"
			}
		}
	}
	rep.Checks = append(rep.Checks, statusCheck)

	// 2) GET /trade-api/v2/portfolio/balance
	balCheck := checkResult{Name: "portfolio.balance", Path: "/trade-api/v2/portfolio/balance"}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, balCheck.Path, nil); err != nil {
		balCheck.Detail = err.Error()
	} else {
		balCheck.HTTPStatus = 200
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

	// 3) GET /trade-api/v2/account/endpoint_costs — verify default_cost and the
	// non-default V2 sentinel; default-cost write routes resolve via default_cost.
	costsCheck := checkResult{Name: "account.endpoint_costs", Path: "/trade-api/v2/account/endpoint_costs"}
	rows := []endpointCostRow{}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, costsCheck.Path, nil); err != nil {
		costsCheck.Detail = err.Error()
	} else {
		costsCheck.HTTPStatus = 200
		var resp endpointCostsResp
		if jerr := json.Unmarshal(body, &resp); jerr != nil {
			costsCheck.Detail = "invalid JSON response: " + jerr.Error()
		} else if resp.DefaultCost == nil || *resp.DefaultCost <= 0 {
			costsCheck.Detail = "missing/invalid default_cost (must be > 0; expected 10)"
		} else {
			rows = resp.EndpointCosts
			rep.DefaultCost = *resp.DefaultCost
			rep.Tier = resp.Tier
			costsCheck.OK = true
			costsCheck.Detail = fmt.Sprintf("%d endpoint cost rows, default_cost=%d", len(rows), rep.DefaultCost)
			if rep.DefaultCost != 10 {
				costsCheck.Detail += " (expected 10)"
			}
		}
	}
	rep.Checks = append(rep.Checks, costsCheck)
	rep.EndpointCount = len(rows)

	rep.AllV2Present = costsCheck.OK
	for _, spec := range v2Endpoints {
		ep := endpointPresence{
			Endpoint: spec.Path, Method: spec.Method,
			ExpectedCost: spec.ExpectedCost,
		}
		for _, row := range rows {
			method, cost, ok := matchEndpointRow(row, spec.Method, spec.Path)
			if method == "" {
				continue
			}
			label := method + " " + row.Path
			if !ok {
				if spec.NonDefault {
					ep.Cost = cost
					ep.Detail = fmt.Sprintf("matched %s but cost=%d, required %d", label, cost, spec.ExpectedCost)
				}
				continue
			}
			if spec.NonDefault && cost != spec.ExpectedCost {
				ep.Cost = cost
				ep.Detail = fmt.Sprintf("matched %s but cost=%d, required %d", label, cost, spec.ExpectedCost)
				continue
			}
			ep.Matches = append(ep.Matches, label)
			ep.Present = true
			ep.Source = "endpoint_costs"
			ep.Cost = cost
		}
		sort.Strings(ep.Matches)
		if !ep.Present {
			if spec.NonDefault {
				ep.Source = "missing"
				if ep.Detail == "" {
					ep.Detail = fmt.Sprintf("missing explicit %s %s cost=%d row in endpoint_costs[]",
						spec.Method, spec.Path, spec.ExpectedCost)
				}
				rep.AllV2Present = false
			} else if costsCheck.OK && rep.DefaultCost > 0 {
				// Omitted non-default table row -> default_cost applies (expected 10).
				ep.Present = true
				ep.Source = "default_cost"
				ep.Cost = rep.DefaultCost
				ep.Detail = fmt.Sprintf("default_cost (%d)", rep.DefaultCost)
			} else {
				ep.Source = "missing"
				ep.Detail = "default_cost unavailable"
				rep.AllV2Present = false
			}
		}
		rep.V2Endpoints = append(rep.V2Endpoints, ep)
	}

	// 4) GET /trade-api/v2/portfolio/order_groups (authorized order-group surface)
	ogCheck := checkResult{Name: "portfolio.order_groups", Path: "/trade-api/v2/portfolio/order_groups"}
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, ogCheck.Path, nil); err != nil {
		ogCheck.Detail = err.Error()
	} else if !validJSONObject(body) {
		ogCheck.Detail = "invalid JSON response"
	} else {
		ogCheck.OK = true
		ogCheck.HTTPStatus = 200
		ogCheck.Detail = "HTTP 200 order_groups surface reachable"
	}
	rep.Checks = append(rep.Checks, ogCheck)

	// 5) GET /trade-api/v2/portfolio/orders?limit=1 (V2 order surface + auth)
	ordCheck := checkResult{Name: "portfolio.orders", Path: "/trade-api/v2/portfolio/orders?limit=1"}
	ordBase := "/trade-api/v2/portfolio/orders"
	if body, err := cl.AuthedGetClass(ctx, exchange.P0, ordBase, url.Values{"limit": {"1"}}); err != nil {
		ordCheck.Detail = err.Error()
	} else if !validJSONObject(body) {
		ordCheck.Detail = "invalid JSON response"
	} else {
		ordCheck.OK = true
		ordCheck.HTTPStatus = 200
		ordCheck.Detail = "HTTP 200 orders?limit=1 surface reachable"
	}
	rep.Checks = append(rep.Checks, ordCheck)

	rep.Pass = rep.AllV2Present
	for _, c := range rep.Checks {
		if !c.OK {
			rep.Pass = false
		}
	}
	return rep
}

type exchangeStatus struct {
	ExchangeActive *bool `json:"exchange_active"`
	TradingActive  *bool `json:"trading_active"`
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

func validJSONObject(body []byte) bool {
	var obj map[string]any
	return json.Unmarshal(body, &obj) == nil && obj != nil
}

// parseStatusError extracts the HTTP status + clipped response body from the
// existing client's non-200 error string ("GET <path>: <code> <body>"), so a
// valid Demo 503 maintenance body can be handled without treating it as a
// transport/auth failure.
func parseStatusError(err error, path string) (int, string, bool) {
	if err == nil {
		return 0, "", false
	}
	prefix := "GET " + path + ": "
	s := err.Error()
	if !strings.HasPrefix(s, prefix) {
		return 0, "", false
	}
	rest := strings.TrimPrefix(s, prefix)
	sp := strings.IndexByte(rest, ' ')
	if sp <= 0 {
		return 0, "", false
	}
	code, cerr := strconv.Atoi(rest[:sp])
	if cerr != nil {
		return 0, "", false
	}
	return code, rest[sp+1:], true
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

// matchEndpointRow returns the normalized uppercase method and parsed cost when
// the row matches method+path exactly (strictly scoped; /margin/* or a different
// HTTP method never matches a Predictions V2 route). method=="" means no match.
func matchEndpointRow(row endpointCostRow, wantMethod, wantPath string) (string, int, bool) {
	method := strings.ToUpper(strings.TrimSpace(row.Method))
	if method == "" || method != strings.ToUpper(wantMethod) {
		return "", 0, false
	}
	got := normalizeEndpointPath(row.Path)
	want := normalizeEndpointPath(wantPath)
	if got != want {
		return "", 0, false
	}
	cost, ok := parseEndpointCost(row.Cost)
	return method, cost, ok
}

func parseEndpointCost(n json.Number) (int, bool) {
	s := strings.TrimSpace(n.String())
	if s == "" {
		return 0, false
	}
	if iv, err := strconv.Atoi(s); err == nil {
		return iv, true
	}
	fv, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) || fv != math.Trunc(fv) {
		return 0, false
	}
	return int(fv), true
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
		label := "missing"
		if ep.Present {
			switch ep.Source {
			case "default_cost":
				label = fmt.Sprintf("default_cost (%d)", ep.Cost)
			default:
				label = "present"
			}
		}
		line := fmt.Sprintf("  [%s] %s %s", label, ep.Method, ep.Endpoint)
		if ep.Cost > 0 && ep.Source == "endpoint_costs" {
			line += fmt.Sprintf(" cost=%d", ep.Cost)
		}
		if len(ep.Matches) > 0 {
			line += " (" + strings.Join(ep.Matches, "; ") + ")"
		}
		if ep.Detail != "" {
			line += " — " + ep.Detail
		}
		fmt.Fprintln(w, line)
	}
	verdict := "PASS"
	if !rep.Pass {
		verdict = "FAIL"
	}
	fmt.Fprintf(w, "PREFLIGHT: %s\n", verdict)
}
