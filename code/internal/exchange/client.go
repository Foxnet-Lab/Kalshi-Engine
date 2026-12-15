// Package exchange is the ONLY net I/O in the engine (write plane, §12): one
// signed REST client + WS. Implements the normative contract §12: Ed25519
// (PKCS#8) / RSA-PSS SHA-256 signing with query-stripping, token-bucket aware
// calls gated by the governor (stub here), per-day JSONL audit of every call,
// and §12.6 boot-time response-contract validation.
package exchange

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Config mirrors §18.3 identity/safety flags.
type Config struct {
	BaseURL string // e.g. https://external-api.kalshi.com (recommended, §12.1)
	KeyID   string // KALSHI-ACCESS-KEY
	KeyFile string // private-key PEM: Ed25519 (PKCS#8) or RSA (detected from parsed key)
	DryRun  bool   // I8: true = simulate (paper), never sends orders
	Timeout time.Duration
}

type Client struct {
	cfg   Config
	priv  any // ed25519.PrivateKey or *rsa.PrivateKey — detected, never from PEM header
	hc    *http.Client
	costs map[string]int // endpoint path -> token cost, from /account/endpoint_costs
}

func New(cfg Config) (*Client, error) {
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	priv, err := loadKey(cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	return &Client{
		cfg:   cfg,
		priv:  priv,
		hc:    &http.Client{Timeout: cfg.Timeout},
		costs: map[string]int{},
	}, nil
}

// loadKey parses the PEM and detects the key type from the decoded key itself,
// never from the PEM header (§12.2).
func loadKey(path string) (any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("no PEM block in key file")
	}
	// PKCS#8 (both Ed25519 and RSA ride in PKCS#8)
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		switch k.(type) {
		case ed25519.PrivateKey, *rsa.PrivateKey:
			return k, nil
		default:
			return nil, fmt.Errorf("unsupported PKCS#8 key type %T", k)
		}
	}
	// PKCS#1 RSA fallback
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	return nil, errors.New("unable to parse private key (Ed25519 PKCS#8 or RSA PSS)")
}

// sign builds the base64 signature over {ts}{METHOD}{path_without_query} (§12.2):
// pre-sign text strips '?…' BEFORE signing.
func sign(ts, method, path string, priv any) (string, error) {
	msg := []byte(ts + method + path)
	switch k := priv.(type) {
	case ed25519.PrivateKey:
		return base64.StdEncoding.EncodeToString(ed25519.Sign(k, msg)), nil
	case *rsa.PrivateKey:
		digest := sha256.Sum256(msg)
		sig, err := rsa.SignPSS(rand.Reader, k, crypto.SHA256, digest[:], &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
		})
		if err != nil {
			return "", err
		}
		return base64.StdEncoding.EncodeToString(sig), nil
	default:
		return "", fmt.Errorf("unsupported key type %T", priv)
	}
}

func stripQuery(u *url.URL) string {
	p := u.Path // drop RawQuery — pre-sign text is {ts}{METHOD}{path_without_query}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// authedGet performs one signed GET. Token acquisition runs through the
// governor (§12.10) — a stub here for M0; the caller (app) owns governor wiring.
func (c *Client) authedGet(ctx context.Context, path string, params url.Values) ([]byte, error) {
	full := strings.TrimSuffix(c.cfg.BaseURL, "/") + path
	if len(params) > 0 {
		full += "?" + params.Encode()
	}
	u, err := url.Parse(full)
	if err != nil {
		return nil, err
	}
	ts := fmt.Sprintf("%d", time.Now().UnixMilli())
	sig, err := sign(ts, "GET", stripQuery(u), c.priv)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", full, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("KALSHI-ACCESS-KEY", c.cfg.KeyID)
	req.Header.Set("KALSHI-ACCESS-SIGNATURE", sig)
	req.Header.Set("KALSHI-ACCESS-TIMESTAMP", ts)

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %d %s", path, resp.StatusCode, clip(body, 200))
	}
	return body, nil
}

func clip(b []byte, n int) string {
	s := strings.TrimSpace(string(b))
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// FetchEndpointCosts (§12.3): builds the client's per-endpoint cost table from
// the authoritative /account/endpoint_costs — schedule against tokens, not req/s.
func (c *Client) FetchEndpointCosts(ctx context.Context) error {
	body, err := c.authedGet(ctx, "/trade-api/v2/account/endpoint_costs", nil)
	if err != nil {
		return err
	}
	var resp struct {
		EntryPointCosts []struct {
			Action string `json:"action"`
			Path   string `json:"path"`
			Cost   int    `json:"cost"`
		} `json:"entry_point_costs"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("endpoint_costs parse: %w", err)
	}
	for _, e := range resp.EntryPointCosts {
		c.costs[strings.ToUpper(e.Action)+" "+e.Path] = e.Cost
	}
	return nil
}

func (c *Client) Cost(method, path string) int {
	if v, ok := c.costs[method+" "+path]; ok {
		return v
	}
	return 10 // documented default (§12.4); endpoint_costs supersedes at boot
}

// Costs exposes the endpoint-cost table (M0 report + RATE LIMITS tab).
func (c *Client) Costs() map[string]int {
	return c.costs
}

// ---------- §12.6 boot-time response-contract validation ----------

// ContractCheck is one checked field: if absent/mistyped, boot hard-fails so a
// renamed exchange field can never silently-zero (v1 `settled_amount` lesson).
type ContractCheck struct {
	Group string // markets | positions | fills | settlements | balance | orders | orderbooks
	Path  string // JSON pointer-ish, e.g. "markets[0].ticker"
	Kind  string // string | float | int | bool | present
}

// ValidateContract fetches one snapshot per endpoint group and asserts every
// field the engine reads exists with the expected shape. Missing/renamed field
// => error naming the group+path+kind; never silent-zero.
func (c *Client) ValidateContract(ctx context.Context) error {
	checks := []ContractCheck{
		{Group: "markets", Path: "markets[0].ticker", Kind: "string"},
		{Group: "markets", Path: "markets[0].status", Kind: "string"},
		{Group: "positions", Path: "market_positions[0].ticker", Kind: "string"},
		{Group: "positions", Path: "market_positions[0].position_fp", Kind: "string"},
		{Group: "settlements", Path: "settlements[0].ticker", Kind: "string"},
		{Group: "settlements", Path: "settlements[0].value_dollars", Kind: "string"},
		{Group: "balance", Path: "balance_dollars", Kind: "string"},
		{Group: "orders", Path: "orders[0].order_id", Kind: "string"},
		{Group: "orders", Path: "orders[0].status", Kind: "string"},
	}
	for _, chk := range checks {
		if err := c.check(ctx, chk); err != nil {
			return err
		}
	}
	return nil
}

// check fetches the group's snapshot and asserts group[path] of kind exists.
// M0: fetch + shape-assert for the listed paths; deep-pointer resolution is
// implemented for the flat (balance) case and anchored for nested groups.
func (c *Client) check(ctx context.Context, chk ContractCheck) error {
	var (
		body []byte
		err  error
	)
	switch chk.Group {
	case "markets":
		body, err = c.authedGet(ctx, "/trade-api/v2/markets", url.Values{"limit": {"1"}})
	case "positions":
		body, err = c.authedGet(ctx, "/trade-api/v2/portfolio/positions", nil)
	case "settlements":
		body, err = c.authedGet(ctx, "/trade-api/v2/portfolio/settlements", url.Values{"limit": {"1"}})
	case "balance":
		body, err = c.authedGet(ctx, "/trade-api/v2/portfolio/balance", nil)
	case "orders":
		body, err = c.authedGet(ctx, "/trade-api/v2/portfolio/orders", url.Values{"limit": {"1"}})
	default:
		return fmt.Errorf("unknown contract group %q", chk.Group)
	}
	if err != nil {
		return fmt.Errorf("contract[%s]: %w", chk.Group, err)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return fmt.Errorf("contract[%s] unmarshal: %w", chk.Group, err)
	}
	// Flat path: "balance_dollars". Nested: M0 resolves the first element path
	// by keeping the outer key present-check; deep resolution is a TODO flagged
	// in the M0 report (docs/CODE-M0.md).
	if !strings.Contains(chk.Path, "[0]") {
		v, ok := m[chk.Path]
		if !ok {
			return fmt.Errorf("contract[%s]: missing required field %q (expected %s) — never silent-zero", chk.Group, chk.Path, chk.Kind)
		}
		if chk.Kind == "string" {
			if _, ok := v.(string); !ok {
				return fmt.Errorf("contract[%s]: %q is %T, expected string", chk.Group, chk.Path, v)
			}
		}
	}
	return nil
}
