// Package exchange is the ONLY net I/O in the engine (write plane, §12): one
// signed REST client + WS. Implements the normative contract §12: Ed25519
// (PKCS#8) / RSA-PSS SHA-256 signing with query-stripping, token-bucket calls
// gated by the governor (§12.10 M0 scope), §12.8 ratelimit telemetry, and
// §12.6 boot-time response-contract validation with the empty-group policy.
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ssh"

	"kalshi-v2/internal/domain"
)

// ErrClockSkew marks a 401 header_timestamp_expired (§12.2): re-sync the clock
// (NTP), never blind-retry. The app locks trading on ex.auth (§18.7).
var ErrClockSkew = errors.New("exchange clock skew: 401 header_timestamp_expired — re-sync NTP, not retry")

// Publisher is the audit-bus surface the client needs for §12.8 telemetry
// ("no call is silent"). audit.Bus satisfies it; nil = telemetry disabled
// (fixture tests).
type Publisher interface {
	Publishf(agent string, et domain.EventType, ticker, corr string, payload any) error
}

// Config mirrors §18.3 identity/safety flags.
type Config struct {
	BaseURL string // scheme+host ONLY; client appends /trade-api/v2 (§12.1/§18.3)
	KeyID   string // KALSHI-ACCESS-KEY
	KeyFile string // private-key PEM: Ed25519 (PKCS#8/OpenSSH) or RSA; encrypted PKCS#8 via KALSHI_KEY_PASSPHRASE
	DryRun  bool   // I8: true = simulate (paper), never sends orders
	Timeout time.Duration
}

// keyPassphraseEnv names the env var carrying the PKCS#8 passphrase (§18.2).
const keyPassphraseEnv = "KALSHI_KEY_PASSPHRASE"

type Client struct {
	cfg         Config
	priv        any // ed25519.PrivateKey or *rsa.PrivateKey — detected, never from PEM header
	hc          *http.Client
	costs       map[string]int // endpoint "METHOD /trade-api/v2/path" -> token cost (templates allowed)
	defaultCost int            // response default_cost; documented 10 fallback (§12.4)
	gov         *Governor      // §12.10 — every call acquires tokens; nil = fixture/test mode
	pub         Publisher      // §12.8 telemetry; nil = disabled

	costsTier string // optional `tier` field from endpoint_costs (§18.6 discovery)
	tierHdr   string // last-seen X-Kalshi-Tier header (caputured by get())

	rlMu  sync.Mutex
	rlHdr http.Header // last-seen rate-limit headers, captured by get() (probe reuse)

	hubDrops int64 // §12.9 ingest-overflow drops (atomic)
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
		gov:         NewBasicGovernor(),
	}, nil
}

// SetPublisher wires the audit bus for §12.8 ratelimit telemetry.
func (c *Client) SetPublisher(p Publisher) { c.pub = p }

// Governor exposes the token governor (app wiring / levers, §12.10).
func (c *Client) Governor() *Governor { return c.gov }

// loadKey parses the PEM (PKCS#8, PKCS#1 RSA, or OpenSSH format) and detects
// the key type from the decoded key itself, never from the PEM header (§12.2).
// §18.5: the key file must be 0600 — group/other access is a boot hard-fail.
// Passphrase-protected OpenSSH keys: KALSHI_KEY_PASSPHRASE env (§18.2 — creds
// from env/flags only, never a deploy script).
func loadKey(path string) (any, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat key: %w", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("key file %s has mode %04o — must be 0600 (§18.5)", path, info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("no PEM block in key file")
	}
	// Encrypted PKCS#8 (§18.2 / M1 carryover): decrypt with KALSHI_KEY_PASSPHRASE
	// before parsing (stdlib x509 path, no cgo). Deprecated-but-only-stdlib.
	der := block.Bytes
	if x509.IsEncryptedPEMBlock(block) {
		pass := os.Getenv("KALSHI_KEY_PASSPHRASE")
		if pass == "" {
			return nil, fmt.Errorf("encrypted PKCS#8 key requires KALSHI_KEY_PASSPHRASE (§18.2)")
		}
		der, err = x509.DecryptPEMBlock(block, []byte(pass))
		if err != nil {
			return nil, fmt.Errorf("decrypt PKCS#8 key: %w", err)
		}
	}
	if block.Type == "OPENSSH PRIVATE KEY" {
		k, err := ssh.ParseRawPrivateKey(raw)
		var missing *ssh.PassphraseMissingError
		if errors.As(err, &missing) {
			pass := os.Getenv("KALSHI_KEY_PASSPHRASE")
			if pass == "" {
				return nil, fmt.Errorf("key is passphrase-protected: set KALSHI_KEY_PASSPHRASE (§18.2)")
			}
			k, err = ssh.ParseRawPrivateKeyWithPassphrase(raw, []byte(pass))
		}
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
	if k, err := x509.ParsePKCS8PrivateKey(der); err == nil {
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

// sign builds the base64 signature over {ts}{METHOD}{path_without_query} (§12.2).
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

// authedGet performs one signed GET through the governor (§12.10), publishing
// a ratelimit event per call (§12.8 — no call is silent).
func (c *Client) authedGet(ctx context.Context, path string, params url.Values) ([]byte, error) {
	return c.authedGetClass(ctx, P0, path, params)
}

// authedGetClass is authedGet with an explicit governor priority class (§12.10
// — the sweeper walks as P2, books fallback as P1, survival stays P0).
func (c *Client) authedGetClass(ctx context.Context, class GovClass, path string, params url.Values) ([]byte, error) {
	body, _, err := c.get(ctx, class, path, params)
	return body, err
}

// AuthedGetClass is the exported form (used by internal/sweep — that package
// must not depend on unexported identifiers).
func (c *Client) AuthedGetClass(ctx context.Context, class GovClass, path string, params url.Values) ([]byte, error) {
	return c.authedGetClass(ctx, class, path, params)
}

// get is the signed GET core with an explicit class + response headers.
func (c *Client) get(ctx context.Context, class GovClass, path string, params url.Values) ([]byte, http.Header, error) {
	full := strings.TrimSuffix(c.cfg.BaseURL, "/") + path
	if len(params) > 0 {
		full += "?" + params.Encode()
	}
	u, err := url.Parse(full)
	if err != nil {
		return nil, nil, err
	}

	// §12.10: token acquisition BEFORE the request. Boot/contract calls are
	// survival-class (P0). Bucket: balance has its own dedicated 1/s bucket
	// (§12.4/F4 — zero burst, modeled on the governor) and is never charged to
	// the shared Read bucket (review item §1.6).
	cost := c.Cost("GET", u.Path)
	var waited time.Duration
	if c.gov != nil {
		if isBalancePath(u.Path) {
			waited, err = c.gov.AcquireBalance(ctx, cost)
		} else {
			waited, err = c.gov.Acquire(ctx, class, false, cost)
		}
		if err != nil {
			return nil, nil, err
		}
	}

	ts := fmt.Sprintf("%d", time.Now().UnixMilli())
	sig, err := sign(ts, "GET", stripQuery(u), c.priv)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", full, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("KALSHI-ACCESS-KEY", c.cfg.KeyID)
	req.Header.Set("KALSHI-ACCESS-SIGNATURE", sig)
	req.Header.Set("KALSHI-ACCESS-TIMESTAMP", ts)

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	// §12.8 telemetry: bucket state + rate-limit headers + status + governor wait.
	c.publishRateLimit(u.Path, resp.Header, resp.StatusCode, cost, waited)
	// Capture rate-limit headers (+ X-Kalshi-Tier) so the §12.6 header probe can
	// reuse them (balance has a dedicated 1/s bucket — a second call in the same
	// second 429s, which is what the probe used to hit and fail the live boot).
	c.captureRLHeaders(resp.Header)

	if resp.StatusCode == http.StatusUnauthorized {
		// §12.2/§18.7 ex.auth: header_timestamp_expired → re-sync, never retry.
		var e struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(body, &e)
		if e.Error.Code == "header_timestamp_expired" {
			return nil, resp.Header, fmt.Errorf("%w (GET %s)", ErrClockSkew, path)
		}
		return nil, resp.Header, fmt.Errorf("GET %s: 401 %s", path, clip(body, 200))
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.Header, fmt.Errorf("GET %s: %d %s", path, resp.StatusCode, clip(body, 200))
	}
	return body, resp.Header, nil
}

// publishRateLimit emits the §12.8 ratelimit event (nil publisher = disabled).
func (c *Client) publishRateLimit(path string, h http.Header, status, cost int, waited time.Duration) {
	if c.pub == nil {
		return
	}
	bucket := "read"
	if isBalancePath(path) {
		bucket = "balance" // dedicated bucket (§12.4) — never the shared Read bucket
	}
	tokens, _ := strconv.ParseFloat(h.Get("X-RateLimit-Remaining"), 64)
	var refill float64
	if c.gov != nil {
		_, _, refill = c.gov.Stats(false)
	}
	_ = c.pub.Publishf("exchange", domain.EvRateLimit, "", "", domain.RateLimitPayload{
		Bucket:     bucket,
		Tokens:     tokens,
		Refill:     refill,
		Endpoint:   path,
		StatusCode: status,
		BackoffMS:  waited.Milliseconds(),
	})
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
// Missing BOTH keys is a hard fail — no silent table (B2).
type endpointCostsResp struct {
	DefaultCost   *int `json:"default_cost"`
	EndpointCosts []struct {
		Method string      `json:"method"`
		Path   string      `json:"path"`
		Cost   json.Number `json:"cost"`
	} `json:"endpoint_costs"`
	Tier string `json:"tier"` // optional: account tier (tier discovery §18.6)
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
	if resp.DefaultCost == nil && len(resp.EndpointCosts) == 0 && resp.Tier == "" {
		return fmt.Errorf("endpoint_costs: response missing both default_cost and endpoint_costs — refusing silent defaults (§12.6)")
	}
	if resp.DefaultCost != nil {
		c.defaultCost = *resp.DefaultCost
	}
	c.costsTier = strings.ToLower(strings.TrimSpace(resp.Tier))
	for _, e := range resp.EndpointCosts {
		raw, err := e.Cost.Int64()
		if err != nil {
			continue // skip malformed rows; presence is what §12.6 cares about
		}
		c.costs[strings.ToUpper(e.Method)+" "+e.Path] = int(raw)
	}
	return nil
}

// matchTemplate matches a concrete path against a template. Segment forms
// (checked against the LIVE /account/endpoint_costs response, 2026-12-15):
//   - {param}              OpenAPI form (/portfolio/orders/{order_id})
//   - :param               Kalshi live form (/portfolio/orders/:order_id)
//   - *endpoint            catch-all, matches the rest of the path
//     (e.g. /cfbenchmarks/*endpoint — cost 50)
func matchTemplate(tmpl, path string) bool {
	ts := strings.Split(strings.Trim(tmpl, "/"), "/")
	ps := strings.Split(strings.Trim(path, "/"), "/")
	for i, seg := range ts {
		if strings.HasPrefix(seg, "*") {
			return true // catch-all: matches the remaining segments
		}
		if i >= len(ps) {
			return false
		}
		switch {
		case strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}"):
			if ps[i] == "" {
				return false
			}
		case strings.HasPrefix(seg, ":") && len(seg) > 1:
			if ps[i] == "" {
				return false
			}
		default:
			if seg != ps[i] {
				return false
			}
		}
	}
	return len(ts) == len(ps)
}

// costOverrides is the §12.4 documented-cost layer for endpoints NOT enumerated
// by /account/endpoint_costs but with known costs in practice: balance charges
// its OWN 1/s bucket at 1 token (capacity 1 — a 10-token default here would
// deadlock the bucket); GET /events and GET /markets/trades cost 50 tokens.
// Checked against live Demo behavior 2026-12-15; re-verify at boot (§12.6).
var costOverrides = map[string]int{
	"GET /trade-api/v2/portfolio/balance": 1,
	"GET /trade-api/v2/events":            50,
	"GET /trade-api/v2/markets/trades":    50,
}

// Cost returns the token cost for a CONCRETE endpoint path: exact match first,
// then template match against the endpoint_costs table, then the static
// documented overrides, then default_cost — never silently 10 for a path the
// table or overrides cover.
func (c *Client) Cost(method, path string) int {
	method = strings.ToUpper(method)
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	if v, ok := c.costs[method+" "+path]; ok {
		return v
	}
	for key, v := range c.costs {
		sp := strings.SplitN(key, " ", 2)
		if len(sp) != 2 || sp[0] != method {
			continue
		}
		if matchTemplate(sp[1], path) {
			return v
		}
	}
	if v, ok := costOverrides[method+" "+path]; ok {
		return v
	}
	return c.defaultCost
}

// isBalancePath reports whether the call targets the dedicated balance bucket
// (§12.4/F4: 1/s, zero burst, separate from the shared Read bucket).
func isBalancePath(p string) bool { return strings.HasSuffix(p, "/portfolio/balance") }

// countHubDrop records a bounded-ingest overflow drop (§12.9.1).
func (c *Client) countHubDrop() { atomic.AddInt64(&c.hubDrops, 1) }

// HubDrops exposes the drop counter (RATE LIMITS / BOOKS telemetry).
func (c *Client) HubDrops() int64 { return atomic.LoadInt64(&c.hubDrops) }

// DefaultCost exposes the current fallback (report + RATE LIMITS tab).
func (c *Client) DefaultCost() int { return c.defaultCost }

// Costs exposes the enumerated endpoint-cost table.
func (c *Client) Costs() map[string]int { return c.costs }

// ---------- §12.6 boot-time response-contract validation ----------

// ContractCheck is one checked field: if absent/mistyped, boot hard-fails so a
// renamed exchange field can never silently-zero (v1 `settled_amount` lesson).
type ContractCheck struct {
	Group string // markets | positions | fills | settlements | balance | orders
	Path  string // "balance_dollars" (flat) or "markets[0].ticker" (first-element)
	Kind  string // string | float | int | bool | present
}

// ValidateContract fetches one snapshot per endpoint group and asserts every
// field the engine reads exists with the expected shape.
//
// Empty-group policy (§12.6/B3): a FRESH account has empty market_positions /
// settlements / orders / fills, so [0] assertions can never pass there. Such
// checks are DEFERRED (returned in the deferred list), not failed — array
// presence is still asserted, and field asserts resume at a later boot.
func (c *Client) ValidateContract(ctx context.Context) (deferred []string, err error) {
	checks := []ContractCheck{
		{Group: "markets", Path: "markets[0].ticker", Kind: "string"},
		{Group: "markets", Path: "markets[0].status", Kind: "string"},
		{Group: "positions", Path: "market_positions[0].ticker", Kind: "string"},
		{Group: "positions", Path: "market_positions[0].position_fp", Kind: "string"},
		{Group: "fills", Path: "fills[0].trade_id", Kind: "string"},
		{Group: "fills", Path: "fills[0].ticker", Kind: "string"},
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

// ValidateRateLimitHeaders (§12.6: sample rate-limit headers at boot).
//
// PREFERS headers captured during contract validation (zero extra calls) —
// balance has a dedicated 1/s bucket (§12.4), so a second balance call in the
// same second 429s; that dedicated-bucket collision is what used to fail the
// live boot. Missing X-RateLimit-Limit => hard fail (contract drift).
func (c *Client) ValidateRateLimitHeaders(ctx context.Context) error {
	if h := c.snapshotRLHeaders(); h.Get("X-RateLimit-Limit") != "" {
		return nil
	}
	// Fallback probe: only when nothing was captured. One call; on 429 (the
	// dedicated bucket), back off >1s once and retry — never blind-retry.
	var h http.Header
	_, h, err := c.get(ctx, P0, "/trade-api/v2/portfolio/balance", nil)
	if err != nil {
		if strings.Contains(err.Error(), "429") {
			time.Sleep(1100 * time.Millisecond)
			_, h, err = c.get(ctx, P0, "/trade-api/v2/portfolio/balance", nil)
		}
		if err != nil {
			return fmt.Errorf("rate-limit header probe: %w", err)
		}
	}
	if h.Get("X-RateLimit-Limit") == "" {
		return fmt.Errorf("rate-limit header probe: X-RateLimit-Limit absent on /portfolio/balance — contract drift (§12.6)")
	}
	return nil
}

// captureRLHeaders stores the last-seen rate-limit headers + X-Kalshi-Tier
// (thread-safe under rlMu).
func (c *Client) captureRLHeaders(h http.Header) {
	if h == nil {
		return
	}
	c.rlMu.Lock()
	c.rlHdr = h.Clone()
	if v := h.Get("X-Kalshi-Tier"); v != "" {
		c.tierHdr = strings.ToLower(strings.TrimSpace(v))
	}
	c.rlMu.Unlock()
}

// snapshotRLHeaders returns the last captured rate-limit headers.
func (c *Client) snapshotRLHeaders() http.Header {
	c.rlMu.Lock()
	defer c.rlMu.Unlock()
	if c.rlHdr == nil {
		return nil
	}
	return c.rlHdr.Clone()
}

// tierFromCosts returns the tier name from the endpoint_costs response (§18.6).
func (c *Client) tierFromCosts() string { return c.costsTier }

// snapshotTierHeader returns the last-seen X-Kalshi-Tier header value.
func (c *Client) snapshotTierHeader() string {
	c.rlMu.Lock()
	defer c.rlMu.Unlock()
	return c.tierHdr
}

// check fetches the group snapshot and resolves path:
//
//	flat ("balance_dollars")     -> assert leaf kind on the object
//	nested ("markets[0].ticker") -> outer key is an array; take [0], assert leaf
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
	case "fills":
		body, e = c.authedGet(ctx, "/trade-api/v2/portfolio/fills", url.Values{"limit": {"1"}})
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
			return true, nil // empty-group policy: defer, never report as checked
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

// assertKind checks the leaf's JSON type. An UNKNOWN kind is an error — a
// typo'd kind must never silently check nothing.
func assertKind(kind string, v any) error {
	switch kind {
	case "present":
		return nil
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
	default:
		return fmt.Errorf("unknown contract kind %q — check definition is wrong", kind)
	}
	return nil
}
