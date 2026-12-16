package exchange

// Tier discovery (§18.6: "account tier is discovered, not configured" — the
// governor's Read/Write budgets derive from the account tier at boot;
// config.tier is only a fallback, so a wrong config value can't over-admit).
//
// Sources tried in order at boot (review-verified 2026-12-15):
//   1. GET /account/limits  — the canonical endpoint: {"usage_tier", "read",
//                              "write", "grants"}; live per-second budgets win
//                              over the static table when present.
//   2. a `tier` field in the /account/endpoint_costs response (sometimes present),
//   3. the `X-Kalshi-Tier` response header on any signed call,
//   4. the explicit fallback (--tier flag / config.tier) — with a banner.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Tier describes a token tier's budgets (§12.3 read/write tokens per second,
// burst in seconds: 3s of budget, except Basic Write = 1s) plus the dedicated
// balance bucket's rate (1/s Basic/Advanced, 5/s higher tiers, no burst — §12.4).
type Tier struct {
	Name        string
	Read        float64 // tokens/s
	Write       float64 // tokens/s
	ReadBurstS  float64 // seconds of budget in the read bucket
	WriteBurstS float64 // seconds of budget in the write bucket
	BalanceRate float64 // dedicated balance bucket, req/s (zero burst)
}

var tierTable = map[string]Tier{
	"basic":    {Name: "basic", Read: 200, Write: 100, ReadBurstS: 3, WriteBurstS: 1, BalanceRate: 1},
	"advanced": {Name: "advanced", Read: 300, Write: 300, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 1},
	"expert":   {Name: "expert", Read: 600, Write: 600, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 5},
	"premier":  {Name: "premier", Read: 1200, Write: 1200, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 5},
	"paragon":  {Name: "paragon", Read: 2400, Write: 2400, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 5},
	"prime":    {Name: "prime", Read: 4800, Write: 4800, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 5},
	"prestige": {Name: "prestige", Read: 12000, Write: 9600, ReadBurstS: 3, WriteBurstS: 3, BalanceRate: 5},
}

// TierFromName resolves a tier name ("" => basic). Unknown names fall back to
// basic with an error so the banner is explicit.
func TierFromName(name string) (Tier, error) {
	t, ok := tierTable[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return tierTable["basic"], fmt.Errorf("unknown tier %q; falling back to basic", name)
	}
	return t, nil
}

// SetTier reconfigures the governor buckets from a resolved tier.
func (c *Client) SetTier(tier Tier) {
	if c.gov == nil {
		return
	}
	c.gov.SetBudgets(tier.Read, tier.Write, tier.ReadBurstS, tier.WriteBurstS, tier.BalanceRate)
}

// accountLimitsResp mirrors GET /account/limits (canonical tier source).
type accountLimitsResp struct {
	UsageTier string          `json:"usage_tier"`
	Read      json.RawMessage `json:"read"`
	Write     json.RawMessage `json:"write"`
	Grants    []string        `json:"grants,omitempty"`
}

// findRate extracts a per-second budget from the read/write sub-object,
// tolerating field-name drift ("tokens_per_second", "limit_per_second",
// "per_second", "limit").
func findRate(raw json.RawMessage) float64 {
	if len(raw) == 0 {
		return 0
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return 0
	}
	for _, k := range []string{"tokens_per_second", "limit_per_second", "per_second", "tps", "limit"} {
		if v, ok := m[k].(float64); ok && v > 0 {
			return v
		}
	}
	return 0
}

// fetchAccountLimits is the PRIMARY tier source (§1 of the review): the
// canonical GET /account/limits endpoint. Returns ok=false on any failure
// (caller falls through to the next source — never fatal).
func (c *Client) fetchAccountLimits(ctx context.Context) (Tier, bool) {
	body, err := c.authedGet(ctx, "/trade-api/v2/account/limits", nil)
	if err != nil {
		return Tier{}, false
	}
	var resp accountLimitsResp
	if err := json.Unmarshal(body, &resp); err != nil {
		return Tier{}, false
	}
	t, err := TierFromName(resp.UsageTier)
	if err != nil {
		return Tier{}, false
	}
	if r := findRate(resp.Read); r > 0 {
		t.Read = r
	}
	if w := findRate(resp.Write); w > 0 {
		t.Write = w
	}
	return t, true
}

// DiscoverTier resolves the account tier at boot (§18.6). Primary source:
// GET /account/limits (canonical). Secondary: endpoint_costs.tier, then the
// X-Kalshi-Tier header. Last: the explicit fallback, with a non-nil error
// (banner) so the operator knows discovery failed — never silent.
func (c *Client) DiscoverTier(ctx context.Context, fallbackName string) (Tier, error) {
	if t, ok := c.fetchAccountLimits(ctx); ok {
		return t, nil
	}
	if t, err := TierFromName(c.tierFromCosts()); err == nil {
		return t, nil
	}
	if t, err := TierFromName(c.snapshotTierHeader()); err == nil {
		return t, nil
	}
	t, err := TierFromName(fallbackName)
	if err != nil {
		t = tierTable["basic"]
	}
	return t, fmt.Errorf("tier not discoverable from /account/limits, endpoint_costs, or headers; using %s (config/flag fallback)", t.Name)
}
