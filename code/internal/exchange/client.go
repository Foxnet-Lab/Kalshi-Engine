// Package exchange is the ONLY net I/O in the engine (write plane, §12): one
// signed REST client + WS. Implements the normative contract §12: Ed25519
// (PKCS#8) / RSA-PSS SHA-256 signing with query-stripping, token-bucket aware
// calls gated by the governor (stub here), and §12.6 boot-time response-contract
// validation with the documented empty-group policy.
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

	"golang.org/x/crypto/ssh"
)

// Config mirrors §18.3 identity/safety flags.
type Config struct {
	BaseURL string // scheme+host ONLY; client appends /trade-api/v2 (§12.1/§18.3)
	KeyID   string // KALSHI-ACCESS-KEY
	KeyFile string // private-key PEM: Ed25519 (PKCS#8) or RSA (detected from parsed key)
	DryRun  bool   // I8: true = simulate (paper), never sends orders
	Timeout time.Duration
}

type Client struct {
	cfg         Config
	priv        any // ed25519.PrivateKey or *rsa.PrivateKey — detected, never from PEM header
	hc          *http.Client
	costs       map[string]int // endpoint "METHOD /trade-api/v2/path" -> token cost
	defaultCost int            // response default_cost; documented 10 fallback (§12.4)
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
		cfg:         cfg,
		priv:        priv,
		hc:          &http.Client{Timeout: cfg.Timeout},
		costs:       map[string]int{},
		defaultCost: 10, // §12.4 documented default; superseded by endpoint_costs at boot
	}, nil
}

// loadKey parses the PEM (PKCS#8 or — the common production case — OpenSSH
// format) and detects the key type from the decoded key itself, never from the
// PEM header (§12.2). OpenSSH keys ride `-----BEGIN OPENSSH PRIVATE KEY-----`.
func loadKey(path string) (any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("no PEM block in key file")
	}
	if block.Type == "OPENSSH PRIVATE KEY" {
		// ParseRawPrivateKey takes the WHOLE PEM file (it does its own decode);
		// ParseRawPrivateKey handles the OpenSSH wrapper (v1's loader uses this
		// exact call). Passphrased keys are a TODO — the prod key is plaintext.
		k, err := ssh.ParseRawPrivateKey(raw)
		if err != nil {
			return nil, fmt.Errorf("parse OpenSSH key: %w", err)
		}
		switch k := k.(type) {
		case ed25519.PrivateKey:
			return k, nil
		case *ed25519.PrivateKey:
			return *k, nil
		case *rsa.PrivateKey:
			return k, nil
		default:
			return nil, fmt.Errorf("unsupported OpenSSH key type %T", k)
		}
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		switch k.(type) {
		case ed25519.PrivateKey, *rsa.PrivateKey:
			return k, nil
		default:
			return nil, fmt.Errorf("unsupported PKCS#8 key type %T", k)
		}
	}
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	return nil, errors.New("unable to parse private key (Ed25519 PKCS#8/RSA PSS, or OpenSSH format)")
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

// stripQuery returns the path WITHOUT the query — pre-sign text is
// {ts}{METHOD}{path_without_query} (§12.2).
func stripQuery(u *url.URL) string {
	p := u.Path
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// authedGet performs one signed GET. Token acquisition routes through the
// governor (§12.10) — a stub here for M0; the caller (app) owns governor wiring.
// §12.8 "no call is silent": callers should publish a ratelimit event; the
// client holds no bus handle yet (M0 TODO, listed in docs/CODE-M0.md).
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
	if resp.StatusCode == http.StatusUnauthorized {
		// §18.7 ex.auth: 401/403 → lock trading; header_timestamp_expired → re-sync clock,
		// never retry. M0: surface it; the app wires the lock.
		return nil, fmt.Errorf("GET %s: 401 %s", path, clip(body, 200))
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

// ---------- §12.3 endpoint costs ----------

// FetchEndpointCosts builds the per-endpoint cost table from the authoritative
// /account/endpoint_costs — RESPONSE SHAPE (docs: List Non-Default Endpoint
// Costs): {"default_cost": N, "endpoint_costs": [{"method","path","cost"}]}.
// default_cost is the engine's fallback for endpoints not enumerated (§12.4's
// documented 10 becomes the fallback only if the response omits default_cost).
// Missing BOTH keys is a hard fail — no silent table (B2).
type endpointCostsResp struct {
	DefaultCost   *int `json:"default_cost"`
	EndpointCosts []struct {
		Method string      `json:"method"`
		Path   string      `json:"path"`
		Cost   json.Number `json:"cost"`
	} `json:"endpoint_costs"`
}

func (c *Client) FetchEndpointCosts(ctx context.Context) error {
	body, err := c.authedGet(ctx, "/trade-api/v2/account/endpoint_costs", nil)
	if err != nil {
		return err
	}
	var resp endpointCostsResp
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("endpoint_costs parse: %w", err)
	}
	if resp.DefaultCost == nil && len(resp.EndpointCosts) == 0 {
		return fmt.Errorf("endpoint_costs: response missing both default_cost and endpoint_costs — refusing silent defaults (§12.6)")
	}
	if resp.DefaultCost != nil {
		c.defaultCost = *resp.DefaultCost
	}
	for _, e := range resp.EndpointCosts {
		raw, err := e.Cost.Int64()
		if err != nil {
			continue // skip malformed rows; presence is what §12.6 cares about
		}
		c.costs[strings.ToUpper(e.Method)+" "+e.Path] = int(raw)
	}
	return nil
}

// Cost returns the token cost for an endpoint: enumerated cost, else default_cost
// (from the response, else the §12.4 documented 10) — never silently 10 for an
// endpoint the response DOES enumerate (that's what default_cost is for).
func (c *Client) Cost(method, path string) int {
	if v, ok := c.costs[strings.ToUpper(method)+" "+path]; ok {
		return v
	}
	return c.defaultCost
}

// DefaultCost exposes the current fallback (report + RATE LIMITS tab).
func (c *Client) DefaultCost() int { return c.defaultCost }

// Costs exposes the enumerated endpoint-cost table.
func (c *Client) Costs() map[string]int { return c.costs }

// ---------- §12.6 boot-time response-contract validation ----------

// ContractCheck is one checked field: if absent/mistyped, boot hard-fails so a
// renamed exchange field can never silently-zero (v1 `settled_amount` lesson).
type ContractCheck struct {
	Group string // markets | positions | fills | settlements | balance | orders | orderbooks
	Path  string // "balance_dollars" (flat) or "markets[0].ticker" (first-element)
	Kind  string // string | float | int | bool | present
}

// ValidateContract fetches one snapshot per endpoint group and asserts every
// field the engine reads exists with the expected shape. Missing/renamed field
// => error naming the group+path+kind; never silent-zero.
//
// Empty-group policy (§12.6): a FRESH demo account has empty market_positions /
// settlements / orders, so [0] assertions can never pass there. Such checks are
// DEFERRED (returned in the deferred list), not failed — array presence is still
// asserted, and field asserts resume automatically at a later boot once the
// group is non-empty.
func (c *Client) ValidateContract(ctx context.Context) (deferred []string, err error) {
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
		dfd, err := c.check(ctx, chk)
		if err != nil {
			return deferred, err
		}
		if dfd {
			deferred = append(deferred, chk.Group+":"+chk.Path)
		}
	}
	return deferred, nil
}

// check fetches the group snapshot and resolves path:
//
//	flat ("balance_dollars")            -> assert leaf kind on the object
//	nested ("markets[0].ticker")        -> outer key is an array; take [0],
//	                                       assert the leaf field's kind.
//
// Empty array -> deferred (empty-group policy). Missing key -> hard fail.
func (c *Client) check(ctx context.Context, chk ContractCheck) (deferred bool, err error) {
	var (
		body []byte
		e    error
	)
	switch chk.Group {
	case "markets":
		body, e = c.authedGet(ctx, "/trade-api/v2/markets", url.Values{"limit": {"1"}})
	case "positions":
		body, e = c.authedGet(ctx, "/trade-api/v2/portfolio/positions", nil)
	case "settlements":
		body, e = c.authedGet(ctx, "/trade-api/v2/portfolio/settlements", url.Values{"limit": {"1"}})
	case "orders":
		body, e = c.authedGet(ctx, "/trade-api/v2/portfolio/orders", url.Values{"limit": {"1"}})
	case "balance":
		body, e = c.authedGet(ctx, "/trade-api/v2/portfolio/balance", nil)
	default:
		return false, fmt.Errorf("unknown contract group %q", chk.Group)
	}
	if e != nil {
		return false, fmt.Errorf("contract[%s]: %w", chk.Group, e)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return false, fmt.Errorf("contract[%s] unmarshal: %w", chk.Group, err)
	}

	// Nested first-element path: group[0].leaf
	if idx := strings.Index(chk.Path, "[0]"); idx >= 0 {
		outer := chk.Path[:idx]
		arr, ok := m[outer]
		if !ok {
			return false, fmt.Errorf("contract[%s]: missing array %q (never silent-zero)", chk.Group, outer)
		}
		list, ok := arr.([]any)
		if !ok {
			return false, fmt.Errorf("contract[%s]: %q is %T, expected array", chk.Group, outer, arr)
		}
		if len(list) == 0 {
			// Empty-group policy (§12.6): array present but empty — defer the
			// leaf assert to a later boot when the account has data.
			return true, nil
		}
		leaf := strings.TrimPrefix(chk.Path[idx+3:], ".")
		first, ok := list[0].(map[string]any)
		if !ok {
			return false, fmt.Errorf("contract[%s]: %s[0] is %T, expected object", chk.Group, outer, list[0])
		}
		v, ok := first[leaf]
		if !ok {
			return false, fmt.Errorf("contract[%s]: missing %s[0].%s (expected %s) — never silent-zero", chk.Group, outer, leaf, chk.Kind)
		}
		if err := assertKind(chk.Kind, v); err != nil {
			return false, fmt.Errorf("contract[%s]: %s[0].%s %v", chk.Group, outer, leaf, err)
		}
		return false, nil
	}

	// Flat path: leaf directly on the object.
	v, ok := m[chk.Path]
	if !ok {
		return false, fmt.Errorf("contract[%s]: missing required field %q (expected %s) — never silent-zero", chk.Group, chk.Path, chk.Kind)
	}
	if err := assertKind(chk.Kind, v); err != nil {
		return false, fmt.Errorf("contract[%s]: %q %v", chk.Group, chk.Path, err)
	}
	return false, nil
}

func assertKind(kind string, v any) error {
	switch kind {
	case "string":
		if _, ok := v.(string); !ok {
			return fmt.Errorf("is %T, expected string", v)
		}
	case "float":
		switch v.(type) {
		case float64, json.Number:
			return nil
		default:
			return fmt.Errorf("is %T, expected float", v)
		}
	case "int":
		switch v.(type) {
		case float64, json.Number, int64:
			return nil
		default:
			return fmt.Errorf("is %T, expected int", v)
		}
	case "bool":
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("is %T, expected bool", v)
		}
	}
	return nil
}
