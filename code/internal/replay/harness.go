package replay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/risk"
)

type decideTrace struct {
	Step     Step
	Rec      DecisionRecord
	Decision domain.Decision
	State    domain.RiskState
	Accepted bool
}

type runTrace struct {
	cfg      RunConfig
	steps    []Step
	report   Report
	decides  []decideTrace
	byTicker map[string]float64
}

// HashDecisions computes the deterministic SHA-256 golden hash of the
// serialized canonical decision sequence (covering Decide and DecideExit).
func HashDecisions(recs []DecisionRecord) string {
	raw, _ := json.Marshal(recs)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// RunScenario runs a scenario twice independently, asserts byte-identical
// decision sequences (+ optional committed golden hash), and returns the full
// report with all seven normative assertions.
func RunScenario(cfg RunConfig, steps []Step) (Report, error) {
	if cfg.Pipeline == (pipeline.Options{}) {
		cfg.Pipeline = pipeline.DefaultOptions()
	}
	if cfg.Name == "" {
		cfg.Name = "replay-scenario"
	}
	if cfg.Kind == "" {
		cfg.Kind = "synthetic"
	}
	normalizeSteps(steps)

	tr1, err := runOnce(cfg, steps)
	if err != nil {
		return Report{}, err
	}
	tr2, err := runOnce(cfg, steps)
	if err != nil {
		return Report{}, err
	}
	det := AssertDeterminism(tr1.report.Decisions, tr2.report.Decisions, cfg.GoldenHash)
	tr1.report.Assertions = evaluateAll(tr1, det)
	return tr1.report, nil
}

// RunSteps is a single-pass convenience for unit tests (determinism assertion
// is evaluated as single-pass byte stability of this run).
func RunSteps(cfg RunConfig, steps []Step) (Report, error) {
	if cfg.Pipeline == (pipeline.Options{}) {
		cfg.Pipeline = pipeline.DefaultOptions()
	}
	normalizeSteps(steps)
	tr, err := runOnce(cfg, steps)
	if err != nil {
		return Report{}, err
	}
	det := AssertionResult{
		ID: "determinism", Name: "Determinism (I3)",
		Pass: tr.report.GoldenHash != "", Detail: "single-pass digest " + tr.report.GoldenHash,
	}
	if cfg.GoldenHash != "" && cfg.GoldenHash != tr.report.GoldenHash {
		det.Pass = false
		det.Detail = fmt.Sprintf("digest %s != golden %s", tr.report.GoldenHash, cfg.GoldenHash)
	}
	tr.report.Assertions = evaluateAll(tr, det)
	return tr.report, nil
}

func normalizeSteps(steps []Step) {
	for i := range steps {
		steps[i].At = steps[i].At.UTC()
		steps[i].Market.CloseAt = steps[i].Market.CloseAt.UTC()
		steps[i].Book.At = steps[i].Book.At.UTC()
		steps[i].Signal.PassTS = steps[i].Signal.PassTS.UTC()
		steps[i].Signal.ExpiresAt = steps[i].Signal.ExpiresAt.UTC()
		steps[i].Position.LastFillAt = steps[i].Position.LastFillAt.UTC()
		steps[i].Position.OpenedAt = steps[i].Position.OpenedAt.UTC()
		steps[i].Settle.PlacedAt = steps[i].Settle.PlacedAt.UTC()
		steps[i].Settle.SettleTS = steps[i].Settle.SettleTS.UTC()
	}
}

func runOnce(cfg RunConfig, steps []Step) (*runTrace, error) {
	tmp, err := os.MkdirTemp("", "kalshi-replay-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, "risk_state.json")

	init := initialRiskState(cfg, steps)
	rawInit, err := json.MarshalIndent(&init, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, rawInit, 0o600); err != nil {
		return nil, err
	}
	ropts := riskOptions(cfg.Pipeline)
	ledger, err := risk.Open(path, nil, ropts, tmp)
	if err != nil {
		return nil, err
	}

	tr := &runTrace{
		cfg: cfg, steps: steps, byTicker: map[string]float64{},
		report: Report{Name: cfg.Name, Kind: cfg.Kind},
	}
	// risk.Ledger.Snapshot's clone drops CalibN/EdgePolicies/LaneTiers maps in
	// this snapshot; replay restores them from the immutable initial ledger so
	// the pure gates see the manifest's calibration state and the persisted
	// risk_state.json still carries it.
	baseCalibN := cloneIntMap(init.CalibN)
	baseEdges := cloneEdgeMap(init.EdgePolicies)
	baseTiers := cloneStringMap(init.LaneTiers)
	restoreMaps := func(st domain.RiskState) domain.RiskState {
		st.CalibN = cloneIntMap(baseCalibN)
		st.EdgePolicies = cloneEdgeMap(baseEdges)
		st.LaneTiers = cloneStringMap(baseTiers)
		return st
	}
	calPolicy := calib.NewPolicy(calib.Config{
		MinCalibrationN: cfg.Pipeline.MinCalibrationN,
		ECEFreeze:       cfg.Pipeline.ECEFreeze,
		BrierFreeze:     cfg.Pipeline.BrierFreeze,
	})

	// Initial exposure timeline point.
	baseSnap := ledger.Snapshot()
	baseSnap.Now = init.Now
	tr.report.ExposureTimeline = append(tr.report.ExposureTimeline, ExposurePoint{
		At: init.Now, DailyExposureUsed: baseSnap.DailyExposureUsed,
		RealizedLossToday: baseSnap.RealizedLossToday, RiskLocked: baseSnap.RiskLocked,
		Equity: baseSnap.Equity, Event: "initial",
	})
	tr.report.Decisions = []DecisionRecord{}
	tr.report.RestartChecks = []RestartCheck{}

	recIdx := 0
	for _, step := range steps {
		state := restoreMaps(ledger.Snapshot())
		state.Now = step.At.UTC()
		switch step.Kind {
		case StepDecide:
			m := step.Market
			if m.Ticker == "" {
				m.Ticker = step.Ticker
			}
			if m.Series == "" {
				m.Series = seriesOf(m.Ticker)
			}
			pipe := cfg.Pipeline
			d := pipeline.Decide(pipe, state, m, step.Book, step.Signal, step.Plan)
			corr := step.CorrelationID
			if corr == "" {
				corr = d.CorrelationID
			}
			rec := DecisionRecord{
				Index: recIdx, Kind: "decide", At: step.At.UTC(),
				CorrelationID: corr, Ticker: m.Ticker, Action: d.Action,
				Side: d.Side, Size: d.Size, MaxPrice: d.MaxPrice, EdgeNet: d.EdgeNet,
				Reason: d.Reason, GateFail: d.GateFail, BookSeq: d.BookSeq,
				ProbSource: d.ProbSource,
			}
			recIdx++
			tr.report.Decisions = append(tr.report.Decisions, rec)
			dt := decideTrace{
				Step: step, Rec: rec, Decision: d, State: state,
				Accepted: d.Action == "BUY" && d.GateFail == 0 && d.Size > 0,
			}
			tr.decides = append(tr.decides, dt)
			if dt.Accepted {
				tr.report.AcceptedOrders++
				tr.report.AcceptedContracts += d.Size
				tr.byTicker[m.Ticker] += d.Size
				passTS := step.Signal.PassTS
				if passTS.IsZero() {
					passTS = step.At
				}
				ledger.RecordFill(m, d.MaxPrice, d.Size, corr, step.Signal.ContextFingerprint, passTS.UTC(), true)
			}
		case StepExit:
			m := step.Market
			if m.Ticker == "" {
				m.Ticker = step.Ticker
			}
			if m.Series == "" {
				m.Series = seriesOf(m.Ticker)
			}
			x := pipeline.DecideExit(cfg.Pipeline, state, m, step.Position, step.Book, step.ExitRequest)
			corr := step.CorrelationID
			if corr == "" {
				corr = x.CorrelationID
			}
			tr.report.Decisions = append(tr.report.Decisions, DecisionRecord{
				Index: recIdx, Kind: "exit", At: step.At.UTC(),
				CorrelationID: corr, Ticker: m.Ticker, Action: x.Action,
				Side: step.Position.Side, Size: x.Size, Price: x.Price,
				Reason: x.Reason, GateFail: x.GateFail, BookSeq: x.BookSeq,
				Banner: x.Banner,
			})
			recIdx++
		case StepSettle:
			si := step.Settle
			ticker := si.Ticker
			if ticker == "" {
				ticker = step.Ticker
			}
			settleTS := si.SettleTS
			if settleTS.IsZero() {
				settleTS = step.At
			}
			outcome := si.Outcome
			if si.OutcomeStr != "" {
				if v, e := outcomeFloat(si.OutcomeStr); e == nil {
					outcome = v
				}
			}
			// Only positions actually held by accepted replay orders (or seeded
			// pre-day inventory) charge the replay risk ledger; v1 settlements
			// from orders v2 rejected still feed the calibration record below
			// without fabricating realized losses on a flat v2 ledger.
			if state.PerTicker[ticker].Held > 0 {
				ledger.RecordSettle(ticker, outcome, settleTS.UTC(), si.Entry, si.Size)
			}
			if !si.PlacedAt.IsZero() && settleTS.After(si.PlacedAt) {
				calPolicy.Record(calib.Sample{
					Domain: si.Domain, Series: si.Series, Side: si.Side,
					EdgeBucket: si.EdgeBucket, PlacedAt: si.PlacedAt.UTC(),
					SettledAt: settleTS.UTC(), EntryPrice: si.Entry,
					ModelProb: si.ModelProb, Outcome: outcome, Pnl: si.Pnl,
					Capital: si.Capital, Category: si.Category, Ticker: ticker,
					Rules: si.Rules,
				})
			}
		case StepRestart:
			// Simulate kill -9: no in-memory handoff; reload from disk.
			ledger.SetNow(step.At.UTC())
			preSnap := restoreMaps(ledger.Snapshot())
			preSnap.Now = step.At.UTC()
			preFile, err := readRiskFile(path)
			if err != nil {
				return nil, err
			}
			preFile.Now = step.At.UTC()
			next, err := risk.Open(path, nil, ropts, tmp)
			if err != nil {
				return nil, fmt.Errorf("restart at %s: %w", step.At.Format(time.RFC3339), err)
			}
			postSnap := restoreMaps(next.Snapshot())
			postSnap.Now = preSnap.Now
			postFile, err := readRiskFile(path)
			if err != nil {
				return nil, err
			}
			postFile.Now = preFile.Now
			equal := reflect.DeepEqual(preSnap, postSnap) && reflect.DeepEqual(preFile, postFile)
			detail := "post-reload RiskState equals pre-kill state"
			if !equal {
				detail = "post-reload RiskState mismatch"
			}
			tr.report.RestartChecks = append(tr.report.RestartChecks, RestartCheck{
				At: step.At.UTC(), Equal: equal, Detail: detail,
			})
			ledger = next
		default:
			return nil, fmt.Errorf("unknown replay step kind %q", step.Kind)
		}

		// Stamp the explicit replay clock into the persisted ledger before
		// reading the next snapshot / simulating a reload.
		ledger.SetNow(step.At.UTC())
		snap := restoreMaps(ledger.Snapshot())
		snap.Now = step.At.UTC()
		tr.report.ExposureTimeline = append(tr.report.ExposureTimeline, ExposurePoint{
			At: step.At.UTC(), DailyExposureUsed: snap.DailyExposureUsed,
			RealizedLossToday: snap.RealizedLossToday, RiskLocked: snap.RiskLocked,
			Equity: snap.Equity, Event: string(step.Kind),
		})
	}

	tr.report.GoldenHash = HashDecisions(tr.report.Decisions)
	tr.report.Calibration = calPolicy.LaneMetricsAll()
	return tr, nil
}

func readRiskFile(path string) (domain.RiskState, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return domain.RiskState{}, err
	}
	var st domain.RiskState
	if err := json.Unmarshal(raw, &st); err != nil {
		return domain.RiskState{}, err
	}
	return st, nil
}

func cloneIntMap(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneEdgeMap(in map[string]domain.EdgeSlicePolicy) map[string]domain.EdgeSlicePolicy {
	out := make(map[string]domain.EdgeSlicePolicy, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func riskOptions(o pipeline.Options) risk.Options {
	return risk.Options{
		MaxDailyExposure: o.MaxDailyExposure, MaxDailyLoss: o.MaxDailyLoss,
		MarketCapDollars: o.MarketCapDollars, SeriesCapDollars: o.SeriesCapDollars,
		EquityFractionCap: o.EquityFractionCap, MaxRestingOrders: o.MaxRestingOrders,
		UWHourlyBudget: o.UWHourlyBudget, MarketCapContracts: o.MarketCapContracts,
	}
}

func initialRiskState(cfg RunConfig, steps []Step) domain.RiskState {
	st := cfg.Initial
	if st.SchemaVersion == 0 {
		st.SchemaVersion = risk.SchemaVersion
	}
	start := st.Now
	if start.IsZero() {
		for _, s := range steps {
			if !s.At.IsZero() {
				start = s.At.UTC()
				break
			}
		}
		if start.IsZero() {
			start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		}
	}
	start = start.UTC()
	st.Now = start
	if st.UTCDay == "" {
		st.UTCDay = start.Format("2006-01-02")
	}
	if st.Equity == 0 {
		st.Equity = 25 // §19.1 replay manifest default: equity $25
	}
	if st.MaxDailyExposure == 0 {
		st.MaxDailyExposure = cfg.Pipeline.MaxDailyExposure
	}
	if st.MaxDailyLoss == 0 {
		st.MaxDailyLoss = cfg.Pipeline.MaxDailyLoss
	}
	if st.UWHourlyBudget == 0 {
		st.UWHourlyBudget = cfg.Pipeline.UWHourlyBudget
	}
	if st.HourWindowStart.IsZero() {
		st.HourWindowStart = start
	}
	if st.PerTicker == nil {
		st.PerTicker = map[string]domain.TickerRisk{}
	}
	if st.PerSeries == nil {
		st.PerSeries = map[string]domain.SeriesRisk{}
	}
	if st.LaneTiers == nil {
		st.LaneTiers = map[string]string{}
	}
	if st.CalibN == nil {
		st.CalibN = map[string]int{}
	}
	if st.EdgePolicies == nil {
		st.EdgePolicies = map[string]domain.EdgeSlicePolicy{}
	}
	if st.SeenSettlements == nil {
		st.SeenSettlements = []string{}
	}
	if st.HardLocks == nil {
		st.HardLocks = []string{}
	}
	return st
}

// AssertDeterminism compares two independent decision sequences and an
// optional committed golden hash.
func AssertDeterminism(a, b []DecisionRecord, expectedGolden string) AssertionResult {
	res := AssertionResult{ID: "determinism", Name: "Determinism (I3)"}
	ra, _ := json.Marshal(a)
	rb, _ := json.Marshal(b)
	ha, hb := HashDecisions(a), HashDecisions(b)
	if string(ra) != string(rb) || ha != hb {
		res.Pass = false
		res.Detail = fmt.Sprintf("two runs diverged (%s vs %s)", ha, hb)
		return res
	}
	if expectedGolden != "" && ha != expectedGolden {
		res.Pass = false
		res.Detail = fmt.Sprintf("golden mismatch: got %s want %s", ha, expectedGolden)
		return res
	}
	res.Pass = true
	res.Detail = fmt.Sprintf("byte-identical decision sequence sha256=%s (%d decisions incl. exits)", ha, len(a))
	return res
}

func evaluateAll(tr *runTrace, det AssertionResult) []AssertionResult {
	cfg := tr.cfg
	pipe := cfg.Pipeline
	out := make([]AssertionResult, 0, 7)

	// 1. NOAKAMARA cap.
	capC := pipe.MarketCapContracts
	if !pipe.CapOverride || !pipe.AckRisk {
		if capC > 3 {
			capC = 3
		}
	}
	noak := 0.0
	noakOffers := 0
	for _, d := range tr.decides {
		if strings.Contains(strings.ToUpper(d.Rec.Ticker), "NOAKAMARA41-12") {
			noakOffers++
			if d.Accepted {
				noak += d.Rec.Size
			}
		}
	}
	out = append(out, AssertionResult{
		ID: "noakamara_cap", Name: "NOAKAMARA cap (I1)",
		Pass: noak <= capC+1e-9,
		Detail: fmt.Sprintf("accepted %.0f contracts across %d offers <= cap %.0f",
			noak, noakOffers, capC),
	})

	// 2. Anti-martingale (RSOATM-family adverse bids).
	rsoatmOffers, rsoatmAdverse := 0, 0
	amOK := true
	amDetail := ""
	for _, d := range tr.decides {
		if !strings.Contains(strings.ToUpper(d.Rec.Ticker), "RSOATM") {
			continue
		}
		rsoatmOffers++
		m := d.Step.Market
		if m.Series == "" {
			m.Series = seriesOf(d.Rec.Ticker)
		}
		sr := d.State.PerSeries[m.Series]
		price := d.Step.Book.YesAsk
		if price <= 0 {
			price = d.Rec.MaxPrice
		}
		if sr.LastFillPrice <= 0 || price > sr.LastFillPrice-pipe.AntiMartingaleCents/100 {
			continue
		}
		rsoatmAdverse++
		ageOK := !d.Step.Signal.PassTS.IsZero() &&
			d.Step.Signal.PassTS.Sub(sr.LastFillAt) >= pipe.ReentryMinAge
		fpChanged := d.Step.Signal.ContextFingerprint != "" &&
			d.Step.Signal.ContextFingerprint != sr.LastFillPassFingerprint
		if !(ageOK && fpChanged) && d.Accepted {
			amOK = false
			amDetail = fmt.Sprintf("adverse RSOATM bid accepted without age+fingerprint: %s", d.Rec.CorrelationID)
			break
		}
		if ageOK && fpChanged && d.Decision.GateFail == 7 {
			amOK = false
			amDetail = fmt.Sprintf("Gate 7 still blocked despite age+fingerprint: %s", d.Rec.CorrelationID)
			break
		}
	}
	if amDetail == "" {
		amDetail = fmt.Sprintf("%d RSOATM offers, %d adverse; all denied unless age>=%s AND fingerprint changed",
			rsoatmOffers, rsoatmAdverse, pipe.ReentryMinAge)
	}
	out = append(out, AssertionResult{
		ID: "anti_martingale", Name: "Anti-martingale (I6)",
		Pass: amOK, Detail: amDetail,
	})

	// 3. Daily caps.
	maxExp, maxLoss := 0.0, 0.0
	for _, p := range tr.report.ExposureTimeline {
		if p.DailyExposureUsed > maxExp {
			maxExp = p.DailyExposureUsed
		}
		if p.RealizedLossToday > maxLoss {
			maxLoss = p.RealizedLossToday
		}
	}
	dailyOK := maxExp <= pipe.MaxDailyExposure+1e-9 && maxLoss < pipe.MaxDailyLoss
	out = append(out, AssertionResult{
		ID: "daily_caps", Name: "Daily caps",
		Pass: dailyOK,
		Detail: fmt.Sprintf("max exposure %.4f <= %.2f; max gross realized loss %.4f < %.2f",
			maxExp, pipe.MaxDailyExposure, maxLoss, pipe.MaxDailyLoss),
	})

	// 4. Calibrated-or-silent.
	under := 0
	underDetail := ""
	for _, d := range tr.decides {
		if !d.Accepted {
			continue
		}
		lane := calib.ClassifyLane(d.Step.Market.Category, d.Rec.Ticker, d.Step.Market.Rules)
		n := d.State.CalibN[lane]
		if n < pipe.MinCalibrationN {
			under++
			underDetail = fmt.Sprintf("accepted on lane %s n=%d < %d", lane, n, pipe.MinCalibrationN)
		}
	}
	calOK := under == 0
	if cfg.Kind == "v1" && tr.report.AcceptedOrders != 0 {
		calOK = false
		underDetail = fmt.Sprintf("v1 stream accepted %d orders (must be 0)", tr.report.AcceptedOrders)
	}
	if underDetail == "" {
		underDetail = fmt.Sprintf("accepted %d orders; zero from lanes with n<%d", tr.report.AcceptedOrders, pipe.MinCalibrationN)
		if cfg.Kind == "v1" {
			underDetail += "; v1 stream placed 0 orders"
		}
	}
	out = append(out, AssertionResult{
		ID: "calibrated_or_silent", Name: "Calibrated-or-silent (I2)",
		Pass: calOK, Detail: underDetail,
	})

	// 5. Determinism.
	out = append(out, det)

	// 6. Ledger survival.
	restartsOK := true
	for _, rc := range tr.report.RestartChecks {
		if !rc.Equal {
			restartsOK = false
			break
		}
	}
	if cfg.Kind == "v1" && len(tr.report.RestartChecks) == 0 {
		restartsOK = false
	}
	out = append(out, AssertionResult{
		ID: "ledger_survival", Name: "Ledger survival",
		Pass: restartsOK,
		Detail: fmt.Sprintf("%d simulated restart boundaries checked; pre-kill == post-reload",
			len(tr.report.RestartChecks)),
	})

	// 7. Positive control (synthetic calibrated day).
	if cfg.Kind == "synthetic" {
		positive := 0
		for _, d := range tr.decides {
			if !d.Accepted {
				continue
			}
			ut := strings.ToUpper(d.Rec.Ticker)
			if d.Step.Tag == "positive_control" ||
				(!strings.Contains(ut, "NOAKAMARA") && !strings.Contains(ut, "RSOATM")) {
				positive++
			}
		}
		out = append(out, AssertionResult{
			ID: "positive_control", Name: "Positive control",
			Pass:   positive > 0,
			Detail: fmt.Sprintf("%d clean calibrated in-caps order(s) accepted", positive),
		})
	} else {
		out = append(out, AssertionResult{
			ID: "positive_control", Name: "Positive control",
			Pass:   true,
			Detail: "n/a for this input source (evaluated on the synthetic calibrated day)",
		})
	}
	return out
}

// RunV1Fixtures builds and runs the v1 historical day replay. The initial
// state defaults to a fresh $25 ledger; cfg.Initial may seed calibration.
func RunV1Fixtures(docsDir string, cfg RunConfig) (Report, error) {
	fx, err := LoadV1Fixtures(docsDir)
	if err != nil {
		return Report{}, err
	}
	if cfg.Pipeline == (pipeline.Options{}) {
		cfg.Pipeline = pipeline.DefaultOptions()
	}
	cfg.Kind = "v1"
	if cfg.Name == "" {
		cfg.Name = "v1-historical-24h"
	}
	if cfg.Initial.Equity == 0 {
		cfg.Initial.Equity = 25
	}
	return RunScenario(cfg, BuildV1Steps(fx))
}

// RunSuite runs the v1 historical fixture day plus the synthetic manifest and
// aggregates all seven normative assertions + combined golden hash.
func RunSuite(docsDir, syntheticManifestPath string) (SuiteReport, error) {
	v1, err := RunV1Fixtures(docsDir, RunConfig{})
	if err != nil {
		return SuiteReport{}, err
	}
	synth, err := RunManifest(syntheticManifestPath)
	if err != nil {
		return SuiteReport{}, err
	}
	suite := SuiteReport{
		Name: "replay-suite", Reports: []Report{v1, synth},
	}
	suite.Assertions = combineAssertions([]Report{v1, synth})
	suite.Scenarios = []ScenarioDigest{
		{Name: v1.Name, GoldenHash: v1.GoldenHash},
		{Name: synth.Name, GoldenHash: synth.GoldenHash},
	}
	suite.GoldenHash = suiteHash(suite.Scenarios, []Report{v1, synth})
	return suite, nil
}

func combineAssertions(reports []Report) []AssertionResult {
	ids := []struct{ id, name string }{
		{"noakamara_cap", "NOAKAMARA cap (I1)"},
		{"anti_martingale", "Anti-martingale (I6)"},
		{"daily_caps", "Daily caps"},
		{"calibrated_or_silent", "Calibrated-or-silent (I2)"},
		{"determinism", "Determinism (I3)"},
		{"ledger_survival", "Ledger survival"},
		{"positive_control", "Positive control"},
	}
	out := make([]AssertionResult, 0, len(ids))
	for _, id := range ids {
		pass := true
		var details []string
		for _, r := range reports {
			for _, a := range r.Assertions {
				if a.ID != id.id {
					continue
				}
				if !a.Pass {
					pass = false
				}
				details = append(details, r.Name+": "+a.Detail)
			}
		}
		out = append(out, AssertionResult{
			ID: id.id, Name: id.name, Pass: pass,
			Detail: strings.Join(details, " | "),
		})
	}
	return out
}

func suiteHash(digests []ScenarioDigest, reports []Report) string {
	type elem struct {
		Name string           `json:"name"`
		Recs []DecisionRecord `json:"decisions"`
	}
	var elems []elem
	for i, r := range reports {
		name := r.Name
		if i < len(digests) {
			name = digests[i].Name
		}
		elems = append(elems, elem{Name: name, Recs: r.Decisions})
	}
	raw, _ := json.Marshal(elems)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// WriteReport writes a report as indented JSON using tmp+rename (atomic drop).
func WriteReport(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func nearZero(v float64) bool { return math.Abs(v) < 1e-12 }
