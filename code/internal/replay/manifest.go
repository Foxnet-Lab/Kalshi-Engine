package replay

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/pipeline"
)

// Manifest is the §19.1 replay manifest JSON: fixture paths, initial RiskState
// (equity $25 fresh ledger), clock mode, expected assertion set, options, and
// (for synthetic days) explicit deterministic steps.
type Manifest struct {
	Name               string                    `json:"name"`
	Kind               string                    `json:"kind"` // sync|synthetic|audit
	ClockMode          string                    `json:"clock_mode"`
	FixturePaths       map[string]string         `json:"fixture_paths,omitempty"`
	InitialState       domain.RiskState          `json:"initial_state"`
	Options            ManifestOptions           `json:"options,omitempty"`
	ExpectedAssertions []string                  `json:"expected_assertions,omitempty"`
	Steps              []ManifestStep            `json:"steps,omitempty"`
	Markets            map[string]ManifestMarket `json:"markets,omitempty"`
	ExitInputs         map[string]ManifestExit   `json:"exit_inputs,omitempty"`
}

// ManifestOptions overrides pipeline.Options using flag-style names.
type ManifestOptions struct {
	MinEdgeCents        *float64 `json:"min_edge_cents,omitempty"`
	MinCalibrationN     *int     `json:"min_calibration_n,omitempty"`
	ECEFreeze           *float64 `json:"ece_freeze,omitempty"`
	BrierFreeze         *float64 `json:"brier_freeze,omitempty"`
	AntiMartingaleCents *float64 `json:"anti_martingale_cents,omitempty"`
	ReentryMinAge       string   `json:"reentry_min_age,omitempty"`
	BookStaleMS         *int64   `json:"book_stale_ms,omitempty"`
	MarketCapContracts  *float64 `json:"market_cap_contracts,omitempty"`
	MarketCapDollars    *float64 `json:"market_cap_dollars,omitempty"`
	SeriesCapDollars    *float64 `json:"series_cap_dollars,omitempty"`
	EquityFractionCap   *float64 `json:"equity_fraction_cap,omitempty"`
	MaxDailyExposure    *float64 `json:"max_daily_exposure,omitempty"`
	MaxDailyLoss        *float64 `json:"max_daily_loss,omitempty"`
	MaxRestingOrders    *int     `json:"max_resting_orders,omitempty"`
	UWHourlyBudget      *int     `json:"uw_hourly_budget,omitempty"`
	ExitMaxLoss         *float64 `json:"exit_max_loss,omitempty"`
	MinCloseHorizon     string   `json:"min_close_horizon,omitempty"`
	AckExitLoss         *bool    `json:"ack_exit_loss,omitempty"`
}

// Apply merges manifest option overrides onto base.
func (m ManifestOptions) Apply(base pipeline.Options) (pipeline.Options, error) {
	if m.MinEdgeCents != nil {
		base.MinEdgeCents = *m.MinEdgeCents
	}
	if m.MinCalibrationN != nil {
		base.MinCalibrationN = *m.MinCalibrationN
	}
	if m.ECEFreeze != nil {
		base.ECEFreeze = *m.ECEFreeze
	}
	if m.BrierFreeze != nil {
		base.BrierFreeze = *m.BrierFreeze
	}
	if m.AntiMartingaleCents != nil {
		base.AntiMartingaleCents = *m.AntiMartingaleCents
	}
	if m.ReentryMinAge != "" {
		d, err := time.ParseDuration(m.ReentryMinAge)
		if err != nil {
			return base, err
		}
		base.ReentryMinAge = d
	}
	if m.BookStaleMS != nil {
		base.BookStale = time.Duration(*m.BookStaleMS) * time.Millisecond
	}
	if m.MarketCapContracts != nil {
		base.MarketCapContracts = *m.MarketCapContracts
	}
	if m.MarketCapDollars != nil {
		base.MarketCapDollars = *m.MarketCapDollars
	}
	if m.SeriesCapDollars != nil {
		base.SeriesCapDollars = *m.SeriesCapDollars
	}
	if m.EquityFractionCap != nil {
		base.EquityFractionCap = *m.EquityFractionCap
	}
	if m.MaxDailyExposure != nil {
		base.MaxDailyExposure = *m.MaxDailyExposure
	}
	if m.MaxDailyLoss != nil {
		base.MaxDailyLoss = *m.MaxDailyLoss
	}
	if m.MaxRestingOrders != nil {
		base.MaxRestingOrders = *m.MaxRestingOrders
	}
	if m.UWHourlyBudget != nil {
		base.UWHourlyBudget = *m.UWHourlyBudget
	}
	if m.ExitMaxLoss != nil {
		base.ExitMaxLoss = *m.ExitMaxLoss
	}
	if m.MinCloseHorizon != "" {
		d, err := time.ParseDuration(m.MinCloseHorizon)
		if err != nil {
			return base, err
		}
		base.MinCloseHorizon = d
	}
	if m.AckExitLoss != nil {
		base.AckExitLoss = *m.AckExitLoss
	}
	return base, nil
}

// ManifestMarket is the JSON shape for a market metadata entry.
type ManifestMarket struct {
	Ticker                   string    `json:"ticker"`
	Series                   string    `json:"series"`
	Category                 string    `json:"category"`
	Status                   string    `json:"status"`
	CloseAt                  time.Time `json:"close_at"`
	Title                    string    `json:"title,omitempty"`
	Rules                    string    `json:"rules,omitempty"`
	Strike                   float64   `json:"strike,omitempty"`
	Verified                 *bool     `json:"verified,omitempty"`
	MakerFeeMultiplier       float64   `json:"maker_fee_multiplier,omitempty"`
	FractionalTradingEnabled bool      `json:"fractional_trading_enabled,omitempty"`
	ExchangeIndex            int       `json:"exchange_index,omitempty"`
}

func (m ManifestMarket) Domain() domain.Market {
	verified := true
	if m.Verified != nil {
		verified = *m.Verified
	}
	status := m.Status
	if status == "" {
		status = "active"
	}
	return domain.Market{
		Ticker: m.Ticker, Series: m.Series, Category: m.Category, Status: status,
		CloseAt: m.CloseAt, Title: m.Title, Rules: m.Rules, Strike: m.Strike,
		Verified: verified, MakerFeeMultiplier: m.MakerFeeMultiplier,
		FractionalTradingEnabled: m.FractionalTradingEnabled, ExchangeIndex: m.ExchangeIndex,
	}
}

// ManifestBook is the JSON orderbook shape; asks are implied from bids when
// omitted (yes_ask = 1 - no_bid).
type ManifestBook struct {
	YesBid             *float64   `json:"yes_bid,omitempty"`
	NoBid              *float64   `json:"no_bid,omitempty"`
	YesAsk             *float64   `json:"yes_ask,omitempty"`
	NoAsk              *float64   `json:"no_ask,omitempty"`
	Depth              *float64   `json:"depth,omitempty"`
	Seq                int64      `json:"seq"`
	At                 *time.Time `json:"at,omitempty"`
	CrossedConflations int        `json:"crossed_conflations,omitempty"`
	Stale              bool       `json:"stale,omitempty"`
}

func (b *ManifestBook) Domain(at time.Time) domain.Book {
	if b == nil {
		return domain.Book{}
	}
	out := domain.Book{Seq: b.Seq, At: at, CrossedConflations: b.CrossedConflations, Stale: b.Stale}
	if b.At != nil {
		out.At = *b.At
	}
	if b.YesBid != nil {
		v := *b.YesBid
		out.YesBid = &v
	}
	if b.NoBid != nil {
		v := *b.NoBid
		out.NoBid = &v
	}
	if b.YesAsk != nil {
		out.YesAsk = *b.YesAsk
	} else if out.NoBid != nil {
		out.YesAsk = 1 - *out.NoBid
	}
	if b.NoAsk != nil {
		out.NoAsk = *b.NoAsk
	} else if out.YesBid != nil {
		out.NoAsk = 1 - *out.YesBid
	}
	depth := 1.0
	if b.Depth != nil {
		depth = *b.Depth
	}
	if depth > 0 {
		out.YesSize, out.NoSize = depth, depth
	}
	return out
}

// ManifestSignal is the JSON signal shape.
type ManifestSignal struct {
	Source             string     `json:"source"`
	PYesRaw            float64    `json:"p_yes_raw"`
	PYesCal            float64    `json:"p_yes_cal"`
	Confidence         float64    `json:"confidence"`
	ExpiresAt          *time.Time `json:"expires_at,omitempty"`
	ResearchPassID     string     `json:"research_pass_id"`
	Context            string     `json:"context,omitempty"`
	PassTS             *time.Time `json:"pass_ts,omitempty"`
	ContextFingerprint string     `json:"context_fingerprint,omitempty"`
}

func (s *ManifestSignal) Domain(at time.Time) domain.Signal {
	if s == nil {
		return domain.Signal{}
	}
	out := domain.Signal{
		Source: s.Source, PYesRaw: s.PYesRaw, PYesCal: s.PYesCal,
		Confidence: s.Confidence, ResearchPassID: s.ResearchPassID,
		Context: s.Context, ContextFingerprint: s.ContextFingerprint,
		PassTS: at,
	}
	if out.Source == "" {
		out.Source = "manifest"
	}
	if s.PassTS != nil {
		out.PassTS = *s.PassTS
	}
	if s.ExpiresAt != nil {
		out.ExpiresAt = *s.ExpiresAt
	} else {
		out.ExpiresAt = at.Add(time.Hour)
	}
	return out
}

// ManifestPlan is the JSON underwriter plan shape.
type ManifestPlan struct {
	Approved     bool    `json:"approved"`
	MaxContracts float64 `json:"max_contracts"`
	MaxPrice     float64 `json:"max_price"`
	MinEdge      float64 `json:"min_edge"`
	Veto         string  `json:"veto"`
	Reason       string  `json:"reason"`
}

func (p *ManifestPlan) Domain() domain.UnderwritePlan {
	if p == nil {
		return domain.UnderwritePlan{}
	}
	return domain.UnderwritePlan{
		Approved: p.Approved, MaxContracts: p.MaxContracts, MaxPrice: p.MaxPrice,
		MinEdge: p.MinEdge, Veto: p.Veto, Reason: p.Reason,
	}
}

// ManifestPosition is the JSON position shape.
type ManifestPosition struct {
	Ticker        string     `json:"ticker"`
	Side          string     `json:"side"`
	Count         float64    `json:"count"`
	EntryAvg      float64    `json:"entry_avg"`
	LastFillPrice float64    `json:"last_fill_price"`
	LastFillAt    *time.Time `json:"last_fill_at,omitempty"`
	OpenedAt      *time.Time `json:"opened_at,omitempty"`
}

func (p *ManifestPosition) Domain() domain.Position {
	if p == nil {
		return domain.Position{}
	}
	out := domain.Position{
		Ticker: p.Ticker, Side: p.Side, Count: p.Count, EntryAvg: p.EntryAvg,
		LastFillPrice: p.LastFillPrice,
	}
	if p.LastFillAt != nil {
		out.LastFillAt = *p.LastFillAt
	}
	if p.OpenedAt != nil {
		out.OpenedAt = *p.OpenedAt
	}
	return out
}

// ManifestExitRequest is the JSON DecideExit request shape.
type ManifestExitRequest struct {
	Reason         string            `json:"reason"`
	Threshold      float64           `json:"threshold,omitempty"`
	ReferencePrice float64           `json:"reference_price,omitempty"`
	Directive      *domain.Directive `json:"directive,omitempty"`
}

// ManifestExit is one exit input entry (keyed by correlation_id).
type ManifestExit struct {
	Position    ManifestPosition    `json:"position"`
	ExitRequest ManifestExitRequest `json:"exit_request"`
}

func (e ManifestExit) Domain() ExitInput {
	req := domain.ExitRequest{
		Reason: e.ExitRequest.Reason, Threshold: e.ExitRequest.Threshold,
		ReferencePrice: e.ExitRequest.ReferencePrice,
	}
	if e.ExitRequest.Directive != nil {
		req.Directive = *e.ExitRequest.Directive
	}
	return ExitInput{Position: e.Position.Domain(), Request: req}
}

// ManifestSettle is the JSON settle input shape.
type ManifestSettle struct {
	Ticker     string     `json:"ticker,omitempty"`
	Outcome    *float64   `json:"outcome,omitempty"`
	Result     string     `json:"result,omitempty"`
	SettleTS   *time.Time `json:"settle_ts,omitempty"`
	Entry      float64    `json:"entry,omitempty"`
	Size       float64    `json:"size,omitempty"`
	Pnl        float64    `json:"pnl,omitempty"`
	Capital    float64    `json:"capital,omitempty"`
	Domain     string     `json:"domain,omitempty"`
	Category   string     `json:"category,omitempty"`
	Series     string     `json:"series,omitempty"`
	Side       string     `json:"side,omitempty"`
	Rules      string     `json:"rules,omitempty"`
	EdgeBucket float64    `json:"edge_bucket,omitempty"`
	ModelProb  float64    `json:"model_prob,omitempty"`
	PlacedAt   *time.Time `json:"placed_at,omitempty"`
}

// ManifestStep is one explicit synthetic/audit-manifest step.
type ManifestStep struct {
	Kind          string               `json:"kind"`
	At            time.Time            `json:"at"`
	Tag           string               `json:"tag,omitempty"`
	CorrelationID string               `json:"correlation_id,omitempty"`
	Ticker        string               `json:"ticker,omitempty"`
	Market        *ManifestMarket      `json:"market,omitempty"`
	Book          *ManifestBook        `json:"book,omitempty"`
	Signal        *ManifestSignal      `json:"signal,omitempty"`
	Plan          *ManifestPlan        `json:"plan,omitempty"`
	Position      *ManifestPosition    `json:"position,omitempty"`
	ExitRequest   *ManifestExitRequest `json:"exit_request,omitempty"`
	Settle        *ManifestSettle      `json:"settle,omitempty"`
}

// LoadManifest reads and parses a replay manifest JSON file.
func LoadManifest(path string) (*Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("manifest %s: %w", path, err)
	}
	return &m, nil
}

// Config converts the manifest into a RunConfig (options applied to defaults).
func (m *Manifest) Config() (RunConfig, error) {
	pipeOpts, err := m.Options.Apply(pipeline.DefaultOptions())
	if err != nil {
		return RunConfig{}, err
	}
	cfg := RunConfig{
		Name: m.Name, Kind: m.Kind, Pipeline: pipeOpts, Initial: m.InitialState,
		Markets: map[string]domain.Market{}, Exits: map[string]ExitInput{},
	}
	if cfg.Name == "" {
		cfg.Name = "replay-manifest"
	}
	if cfg.Kind == "" {
		cfg.Kind = "synthetic"
	}
	for tk, mm := range m.Markets {
		dm := mm.Domain()
		if dm.Ticker == "" {
			dm.Ticker = tk
		}
		cfg.Markets[tk] = dm
	}
	for corr, ei := range m.ExitInputs {
		cfg.Exits[corr] = ei.Domain()
	}
	return cfg, nil
}

// Steps converts manifest inline steps into replay Steps.
func (m *Manifest) StepsFromManifest() []Step {
	out := make([]Step, 0, len(m.Steps))
	for _, ms := range m.Steps {
		st := Step{
			Kind: StepKind(ms.Kind), At: ms.At.UTC(), Tag: ms.Tag,
			CorrelationID: ms.CorrelationID, Ticker: ms.Ticker,
		}
		if st.Kind == "" {
			st.Kind = StepDecide
		}
		if ms.Market != nil {
			st.Market = ms.Market.Domain()
		} else if mm, ok := m.Markets[ms.Ticker]; ok && ms.Ticker != "" {
			st.Market = mm.Domain()
		} else if ms.Ticker != "" {
			st.Market = inferMarket(ms.Ticker, ms.At)
		}
		if st.Ticker == "" {
			st.Ticker = st.Market.Ticker
		}
		if st.Market.Ticker == "" {
			st.Market.Ticker = st.Ticker
		}
		if st.Market.Series == "" && st.Ticker != "" {
			st.Market.Series = seriesOf(st.Ticker)
		}
		if ms.Book != nil {
			st.Book = ms.Book.Domain(ms.At)
		}
		if ms.Signal != nil {
			st.Signal = ms.Signal.Domain(ms.At)
		}
		if ms.Plan != nil {
			st.Plan = ms.Plan.Domain()
		}
		if ms.Position != nil {
			st.Position = ms.Position.Domain()
		}
		if ms.ExitRequest != nil {
			st.ExitRequest = domain.ExitRequest{
				Reason: ms.ExitRequest.Reason, Threshold: ms.ExitRequest.Threshold,
				ReferencePrice: ms.ExitRequest.ReferencePrice,
			}
			if ms.ExitRequest.Directive != nil {
				st.ExitRequest.Directive = *ms.ExitRequest.Directive
			}
		}
		if ms.Settle != nil {
			s := ms.Settle
			si := SettleInput{
				Ticker: s.Ticker, Entry: s.Entry, Size: s.Size, Pnl: s.Pnl,
				Capital: s.Capital, Domain: s.Domain, Category: s.Category,
				Series: s.Series, Side: s.Side, Rules: s.Rules,
				EdgeBucket: s.EdgeBucket, ModelProb: s.ModelProb,
			}
			if si.Ticker == "" {
				si.Ticker = st.Ticker
			}
			if s.Outcome != nil {
				si.Outcome = *s.Outcome
			} else if s.Result != "" {
				if v, err := outcomeFloat(s.Result); err == nil {
					si.Outcome = v
				}
			}
			si.OutcomeStr = s.Result
			if s.SettleTS != nil {
				si.SettleTS = *s.SettleTS
			} else {
				si.SettleTS = ms.At
			}
			if s.PlacedAt != nil {
				si.PlacedAt = *s.PlacedAt
			}
			st.Settle = si
		}
		out = append(out, st)
	}
	return out
}

// RunManifest loads a manifest, resolves its fixture paths (inline steps,
// audit_jsonl, or v1 CSV), and runs the deterministic scenario.
func RunManifest(path string) (Report, error) {
	m, err := LoadManifest(path)
	if err != nil {
		return Report{}, err
	}
	cfg, err := m.Config()
	if err != nil {
		return Report{}, err
	}
	baseDir := filepath.Dir(path)
	var steps []Step
	switch {
	case len(m.Steps) > 0:
		steps = m.StepsFromManifest()
	case m.FixturePaths["audit_jsonl"] != "":
		p := m.FixturePaths["audit_jsonl"]
		if !filepath.IsAbs(p) {
			p = filepath.Join(baseDir, p)
		}
		events, err := LoadAuditJSONL(p)
		if err != nil {
			return Report{}, err
		}
		steps, err = StepsFromAudit(events, cfg)
		if err != nil {
			return Report{}, err
		}
	case m.FixturePaths["orders_csv"] != "":
		dir := baseDir
		if d := m.FixturePaths["docs_dir"]; d != "" {
			if !filepath.IsAbs(d) {
				d = filepath.Join(baseDir, d)
			}
			dir = d
		}
		fx, err := LoadV1Fixtures(dir)
		if err != nil {
			return Report{}, err
		}
		steps = BuildV1Steps(fx)
	default:
		return Report{}, fmt.Errorf("manifest %s has no steps or fixture paths", path)
	}
	return RunScenario(cfg, steps)
}
