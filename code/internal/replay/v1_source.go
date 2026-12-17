package replay

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
)

// V1Order is one row of docs/trade-orders-24h.csv (also present in
// raw_exchange_orders.json).
type V1Order struct {
	CreatedTime  time.Time
	Ticker       string
	Side         string
	Price        float64
	OrderType    string
	InitialCount float64
	FillCount    float64
	FillCostUSD  float64
	Status       string
}

// V1Settlement is one row of docs/trade-settlements-24h.csv.
type V1Settlement struct {
	SettledTime time.Time
	Event       string
	Ticker      string
	Result      string
	YesCount    float64
	NoCount     float64
	CostUSD     float64
	RevenueUSD  float64
	FeeUSD      float64
	PnlGross    float64
}

// V1Fixtures is the parsed v1 historical day (CSV orders/settlements plus the
// raw_exchange_*.json snapshots).
type V1Fixtures struct {
	Orders      []V1Order
	Settlements []V1Settlement

	RawOrders      int     `json:"raw_orders"`
	RawSettlements int     `json:"raw_settlements"`
	RawPositions   int     `json:"raw_positions"`
	RawBalance     float64 `json:"raw_balance"`
}

// LoadV1Fixtures loads the v1 CSV adapters and raw_exchange_*.json fixtures
// from docsDir.
func LoadV1Fixtures(docsDir string) (*V1Fixtures, error) {
	fx := &V1Fixtures{}
	ordersPath := filepath.Join(docsDir, "trade-orders-24h.csv")
	if err := loadOrdersCSV(ordersPath, &fx.Orders); err != nil {
		return nil, err
	}
	settlePath := filepath.Join(docsDir, "trade-settlements-24h.csv")
	if err := loadSettlementsCSV(settlePath, &fx.Settlements); err != nil {
		return nil, err
	}
	if err := loadRawExchange(docsDir, fx); err != nil {
		return nil, err
	}
	return fx, nil
}

func loadOrdersCSV(path string, out *[]V1Order) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := csv.NewReader(f)
	hdr, err := r.Read()
	if err != nil {
		return fmt.Errorf("%s: read header: %w", path, err)
	}
	col := map[string]int{}
	for i, h := range hdr {
		col[strings.TrimSpace(h)] = i
	}
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		get := func(name string) string {
			if i, ok := col[name]; ok && i < len(rec) {
				return strings.TrimSpace(rec[i])
			}
			return ""
		}
		ts, err := time.Parse(time.RFC3339Nano, get("created_time"))
		if err != nil {
			return fmt.Errorf("%s: created_time %q: %w", path, get("created_time"), err)
		}
		px, err := strconv.ParseFloat(get("px"), 64)
		if err != nil {
			return fmt.Errorf("%s: px: %w", path, err)
		}
		initC, _ := strconv.ParseFloat(get("initial_count"), 64)
		fillC, _ := strconv.ParseFloat(get("fill_count"), 64)
		cost, _ := strconv.ParseFloat(get("fill_cost_usd"), 64)
		*out = append(*out, V1Order{
			CreatedTime: ts.UTC(), Ticker: get("ticker"), Side: get("side"),
			Price: px, OrderType: get("order_type"), InitialCount: initC,
			FillCount: fillC, FillCostUSD: cost, Status: get("status"),
		})
	}
	return nil
}

func loadSettlementsCSV(path string, out *[]V1Settlement) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := csv.NewReader(f)
	hdr, err := r.Read()
	if err != nil {
		return fmt.Errorf("%s: read header: %w", path, err)
	}
	col := map[string]int{}
	for i, h := range hdr {
		col[strings.TrimSpace(h)] = i
	}
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		get := func(name string) string {
			if i, ok := col[name]; ok && i < len(rec) {
				return strings.TrimSpace(rec[i])
			}
			return ""
		}
		ts, err := time.Parse(time.RFC3339Nano, get("settled_time"))
		if err != nil {
			return fmt.Errorf("%s: settled_time %q: %w", path, get("settled_time"), err)
		}
		pf := func(name string) float64 {
			v, _ := strconv.ParseFloat(get(name), 64)
			return v
		}
		*out = append(*out, V1Settlement{
			SettledTime: ts.UTC(), Event: get("event"), Ticker: get("ticker"),
			Result: get("result"), YesCount: pf("yes_count"), NoCount: pf("no_count"),
			CostUSD: pf("cost_usd"), RevenueUSD: pf("revenue_usd"),
			FeeUSD: pf("fee_usd"), PnlGross: pf("pnl_usd_gross"),
		})
	}
	return nil
}

func loadRawExchange(dir string, fx *V1Fixtures) error {
	readJSON := func(name string, dst any) error {
		path := filepath.Join(dir, name)
		raw, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if len(strings.TrimSpace(string(raw))) == 0 {
			return nil
		}
		if err := json.Unmarshal(raw, dst); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		return nil
	}
	var orders struct {
		Orders []json.RawMessage `json:"orders"`
	}
	if err := readJSON("raw_exchange_orders.json", &orders); err != nil {
		return err
	}
	fx.RawOrders = len(orders.Orders)
	var settles struct {
		Settlements []json.RawMessage `json:"settlements"`
	}
	if err := readJSON("raw_exchange_settlements.json", &settles); err != nil {
		return err
	}
	fx.RawSettlements = len(settles.Settlements)
	var positions struct {
		MarketPositions []json.RawMessage `json:"market_positions"`
	}
	if err := readJSON("raw_exchange_positions.json", &positions); err != nil {
		return err
	}
	fx.RawPositions = len(positions.MarketPositions)
	var balance struct {
		BalanceDollars string `json:"balance_dollars"`
	}
	if err := readJSON("raw_exchange_balance.json", &balance); err != nil {
		return err
	}
	if balance.BalanceDollars != "" {
		fx.RawBalance, _ = strconv.ParseFloat(balance.BalanceDollars, 64)
	}
	return nil
}

// BuildV1Steps converts the v1 day into deterministic replay inputs. Each
// placed order is offered to Decide with a null/empty UnderwritePlan and no
// book (v1 raw exchange fixtures carry no orderbook, so a missing book must
// stay unsane rather than become a permissive default); settlements become
// SettlePayload + forward-only calibration records; ledger reloads are
// inserted at simulated process (UTC-hour) boundaries.
func BuildV1Steps(fx *V1Fixtures) []Step {
	type orderRef struct {
		first time.Time
		side  string
	}
	byTicker := map[string]orderRef{}
	for _, o := range fx.Orders {
		ref, ok := byTicker[o.Ticker]
		if !ok {
			byTicker[o.Ticker] = orderRef{first: o.CreatedTime, side: o.Side}
			continue
		}
		if o.CreatedTime.Before(ref.first) {
			ref.first = o.CreatedTime
			byTicker[o.Ticker] = ref
		}
	}

	type timedStep struct {
		at       time.Time
		priority int
		step     Step
	}
	var all []timedStep
	for i, o := range fx.Orders {
		tag := "v1_order"
		lt := strings.ToLower(o.Ticker)
		if strings.Contains(lt, "noakamara41-12") {
			tag = "v1_noakamara"
		} else if strings.Contains(lt, "rsoatm") {
			tag = "v1_rsoatm"
		}
		m := inferMarket(o.Ticker, o.CreatedTime)
		// v1 probabilities: PYesRaw from the order price; PYesCal unset (gate 3
		// must deny an uncalibrated lane — the intended v2 outcome).
		sig := domain.Signal{
			Source: "v1-csv", PYesRaw: o.Price, PYesCal: 0, Confidence: 0.5,
			ExpiresAt:      o.CreatedTime.Add(time.Hour),
			ResearchPassID: fmt.Sprintf("v1-pass-%04d", i),
			Context:        "v1-order", PassTS: o.CreatedTime,
			ContextFingerprint: fmt.Sprintf("v1-order-%04d", i),
		}
		all = append(all, timedStep{at: o.CreatedTime, priority: 0, step: Step{
			Kind: StepDecide, At: o.CreatedTime.UTC(), Tag: tag,
			CorrelationID: fmt.Sprintf("v1-order-%04d", i),
			Ticker:        o.Ticker, Market: m, Signal: sig,
			Plan: domain.UnderwritePlan{Approved: true}, // §19.1 pass-through null-plan advisor
			Book: domain.Book{},                         // absent book -> gate 4 unsane
		}})
	}
	for i, s := range fx.Settlements {
		outcome, err := outcomeFloat(s.Result)
		if err != nil {
			outcome = 0.5
		}
		ref, ok := byTicker[s.Ticker]
		placedAt := ref.first
		if !ok {
			placedAt = s.SettledTime.Add(-time.Hour)
		}
		side := ref.side
		if side == "" {
			side = "yes"
		}
		entry := 0.0
		if s.YesCount+s.NoCount > 0 {
			entry = s.CostUSD / (s.YesCount + s.NoCount)
		}
		all = append(all, timedStep{at: s.SettledTime, priority: 1, step: Step{
			Kind: StepSettle, At: s.SettledTime.UTC(), Ticker: s.Ticker, Tag: "v1_settle",
			CorrelationID: fmt.Sprintf("v1-settle-%04d", i),
			Settle: SettleInput{
				Ticker: s.Ticker, Outcome: outcome, OutcomeStr: s.Result,
				SettleTS: s.SettledTime, Entry: entry, Size: s.YesCount + s.NoCount,
				Pnl: s.PnlGross, Capital: s.CostUSD,
				Series: seriesOf(s.Ticker), Side: side,
				EdgeBucket: floorCent(entry), ModelProb: entry,
				PlacedAt: placedAt,
			},
		}})
	}
	sort.SliceStable(all, func(i, j int) bool {
		if all[i].at.Equal(all[j].at) {
			return all[i].priority < all[j].priority
		}
		return all[i].at.Before(all[j].at)
	})
	var steps []Step
	prevHour := -1
	prevDay := ""
	for _, ts := range all {
		utc := ts.step.At.UTC()
		dayHour := utc.Format("2006-01-02T15")
		if prevHour >= 0 && dayHour != prevDay {
			// Simulated process/restart boundary (ledger reload).
			steps = append(steps, Step{Kind: StepRestart, At: utc, Tag: "v1_restart"})
		}
		steps = append(steps, ts.step)
		prevDay = dayHour
		prevHour = utc.Hour()
	}
	return steps
}

func floorCent(p float64) float64 {
	return float64(int(p*10)) / 10
}

func inferMarket(ticker string, at time.Time) domain.Market {
	return domain.Market{
		Ticker: ticker, Series: seriesOf(ticker), Category: "",
		Status: "active", CloseAt: at.Add(24 * time.Hour),
		Title: ticker, Verified: true,
	}
}
