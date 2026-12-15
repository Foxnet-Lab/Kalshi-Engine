package exchange

// Tier discovery (§18.6: "account tier is discovered, not configured" — the
// governor's Read/Write budgets derive from the account tier at boot;
// config.tier is only a fallback, so a wrong config value can't over-admit).
//
// Sources tried in order at boot:
//   1. a `tier` field in the /account/endpoint_costs response (if present),
//   2. the `X-Kalshi-Tier` response header on any signed call,
//   3. the explicit fallback (--tier flag / config.tier) — with a banner.
// The token budgets per tier are fixed by the docs (§12.3).

import (
	"context"
	"fmt"
	"strings"
)

// Tier describes a token tier's budgets (§12.3 read/write tokens per second,
// burst in seconds: 3s of budget, except Basic Write = 1s).
type Tier struct {
	Name        string
	Read        float64 // tokens/s
	Write       float64 // tokens/s
	ReadBurstS  float64 // seconds of budget in the read bucket
	WriteBurstS float64 // seconds of budget in the write bucket
}

var tierTable = map[string]Tier{
	"basic":    {Name: "basic", Read: 200, Write: 100, ReadBurstS: 3, WriteBurstS: 1},
	"advanced": {Name: "advanced", Read: 300, Write: 300, ReadBurstS: 3, WriteBurstS: 3},
	"expert":   {Name: "expert", Read: 600, Write: 600, ReadBurstS: 3, WriteBurstS: 3},
	"premier":  {Name: "premier", Read: 1200, Write: 1200, ReadBurstS: 3, WriteBurstS: 3},
	"paragon":  {Name: "paragon", Read: 2400, Write: 2400, ReadBurstS: 3, WriteBurstS: 3},
	"prime":    {Name: "prime", Read: 4800, Write: 4800, ReadBurstS: 3, WriteBurstS: 3},
	"prestige": {Name: "prestige", Read: 12000, Write: 9600, ReadBurstS: 3, WriteBurstS: 3},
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
	c.gov.SetBudgets(tier.Read, tier.Write, tier.ReadBurstS, tier.WriteBurstS)
}

// DiscoverTier resolves the account tier at boot (§18.6). It inspects the
// endpoint_costs response tier field (captured by FetchEndpointCosts), then the
// X-Kalshi-Tier header of the most recent signed call, then falls back to the
// provided fallback name with a non-nil error (banner), never silently.
func (c *Client) DiscoverTier(ctx context.Context, fallbackName string) (Tier, error) {
	// 1. endpoint_costs `tier` field.
	if t, err := TierFromName(c.tierFromCosts()); err == nil {
		return t, nil
	}
	// 2. X-Kalshi-Tier header captured by get().
	if t, err := TierFromName(c.snapshotTierHeader()); err == nil {
		return t, nil
	}
	// 3. Explicit fallback (--tier / config.tier) with a banner.
	t, err := TierFromName(fallbackName)
	if err != nil {
		t = tierTable["basic"]
	}
	return t, fmt.Errorf("tier not discoverable from live sources; using %s (config/flag fallback)", t.Name)
}
