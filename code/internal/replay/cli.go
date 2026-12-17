package replay

// Standalone `kalshi replay` CLI entrypoint (§19.1). Kept in the replay package
// so cmd/kalshi/main.go can dispatch in 3 lines without coupling to harness
// internals. Default fixture is bundled here (and prefers docs/ when present).

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kalshi-v2/internal/calib"
)

// V1GoldenHash is the committed SHA-256 golden hash of the v1 historical
// replay decision sequence (both Decide and DecideExit).
const V1GoldenHash = "934739fe764b7db3f01bbf56ca3e980e0bd19aa480a3c0e9ec8a1ca8aaaf3548"

// StepCounts breaks down the replay input stream.
type StepCounts struct {
	Total   int `json:"total"`
	Decide  int `json:"decide"`
	Exit    int `json:"exit"`
	Settle  int `json:"settle"`
	Restart int `json:"restart"`
}

// CLIOutput is the structured JSON report emitted by `replay --json`.
type CLIOutput struct {
	Input          string              `json:"input"`
	Mode           string              `json:"mode"`
	StepCounts     StepCounts          `json:"step_counts"`
	StepsReplayed  int                 `json:"steps_replayed"`
	Orders         int                 `json:"orders"`
	Fills          int                 `json:"fills"`
	AcceptedOrders int                 `json:"accepted_orders"`
	AcceptedFills  int                 `json:"accepted_fills"`
	Settlements    int                 `json:"settlements"`
	NetPnL         float64             `json:"net_pnl"`
	PnL            float64             `json:"pnl"`
	Brier          float64             `json:"brier"`
	ROI            float64             `json:"roi"`
	GoldenHash     string              `json:"golden_hash"`
	GoldenExpected string              `json:"golden_expected"`
	GoldenMatch    bool                `json:"golden_match"`
	Verdict        string              `json:"verdict"`
	Assertions     []AssertionResult   `json:"assertions"`
	Calibration    []calib.LaneMetrics `json:"calibration,omitempty"`
	Report         Report              `json:"report"`
}

// RunCLI executes `kalshi replay` with args and returns a process exit code:
// 0 success/verified golden, 1 golden mismatch/assertion failure, 2 flag/IO.
func RunCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	csvPath := fs.String("csv", "", "path to v1 24h orders CSV (default: bundled v1 fixture)")
	jsonOut := fs.Bool("json", false, "emit structured JSON report")
	verifyGolden := fs.Bool("verify-golden", false, "exit 0 iff all 7 §19.1 assertions pass and golden SHA-256 matches")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "replay: unexpected argument(s): %s\n", strings.Join(fs.Args(), " "))
		return 2
	}

	fx, inputLabel, err := loadCLIFixtures(*csvPath)
	if err != nil {
		fmt.Fprintf(stderr, "replay: %v\n", err)
		return 2
	}
	steps := BuildV1Steps(fx)
	cfg := RunConfig{Name: "v1-historical-24h", Kind: "v1"}
	if *verifyGolden {
		cfg.GoldenHash = V1GoldenHash
	}
	rep, err := RunScenario(cfg, steps)
	if err != nil {
		fmt.Fprintf(stderr, "replay: %v\n", err)
		return 2
	}

	allPass := true
	for _, a := range rep.Assertions {
		if !a.Pass {
			allPass = false
			break
		}
	}
	goldenMatch := rep.GoldenHash == V1GoldenHash
	verdict := "PASS"
	if !allPass || (*verifyGolden && !goldenMatch) {
		verdict = "FAIL"
	}

	counts := StepCounts{}
	for _, s := range steps {
		counts.Total++
		switch s.Kind {
		case StepDecide:
			counts.Decide++
		case StepExit:
			counts.Exit++
		case StepSettle:
			counts.Settle++
		case StepRestart:
			counts.Restart++
		}
	}
	fixtureFills := 0
	for _, o := range fx.Orders {
		if o.FillCount > 0 {
			fixtureFills++
		}
	}
	netPnL := 0.0
	for _, s := range fx.Settlements {
		netPnL += s.PnlGross
	}
	brier, roi, _ := aggregateCalibration(rep.Calibration)
	out := CLIOutput{
		Input: inputLabel, Mode: "v1",
		StepCounts: counts, StepsReplayed: len(steps),
		Orders: len(fx.Orders), Fills: fixtureFills,
		AcceptedOrders: rep.AcceptedOrders, AcceptedFills: rep.AcceptedOrders,
		Settlements: counts.Settle,
		NetPnL:      netPnL, PnL: netPnL,
		Brier: brier, ROI: roi,
		GoldenHash: rep.GoldenHash, GoldenExpected: V1GoldenHash,
		GoldenMatch: goldenMatch, Verdict: verdict,
		Assertions: rep.Assertions, Calibration: rep.Calibration,
		Report: rep,
	}

	if *jsonOut {
		raw, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "replay: encode json: %v\n", err)
			return 2
		}
		fmt.Fprintln(stdout, string(raw))
	} else {
		writeHumanCLI(stdout, out)
	}

	if *verifyGolden {
		if !allPass || !goldenMatch {
			return 1
		}
		return 0
	}
	if !allPass {
		return 1
	}
	return 0
}

func writeHumanCLI(w io.Writer, out CLIOutput) {
	fmt.Fprintf(w, "KALSHI REPLAY · %s\n", out.Input)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "metric\tvalue")
	fmt.Fprintf(tw, "steps replayed\t%d\n", out.StepsReplayed)
	fmt.Fprintf(tw, "decisions\t%d\n", len(out.Report.Decisions))
	fmt.Fprintf(tw, "fills\t%d\n", out.Fills)
	fmt.Fprintf(tw, "accepted replay fills\t%d\n", out.AcceptedFills)
	fmt.Fprintf(tw, "settlements\t%d\n", out.Settlements)
	fmt.Fprintf(tw, "net PnL\t%.4f\n", out.NetPnL)
	fmt.Fprintf(tw, "Brier\t%.4f\n", out.Brier)
	fmt.Fprintf(tw, "ROI\t%.4f\n", out.ROI)
	fmt.Fprintf(tw, "golden SHA-256\t%s\n", out.GoldenHash)
	fmt.Fprintf(tw, "verdict\t%s\n", out.Verdict)
	_ = tw.Flush()
}

func aggregateCalibration(lanes []calib.LaneMetrics) (brier, roi float64, totalN int) {
	var brierSum, roiSum float64
	for _, lm := range lanes {
		n := lm.ForwardN
		if n <= 0 {
			continue
		}
		totalN += n
		brierSum += lm.Brier * float64(n)
		roiSum += lm.CapitalWeightedROI * float64(n)
	}
	if totalN == 0 {
		return 0, 0, 0
	}
	brier = brierSum / float64(totalN)
	roi = roiSum / float64(totalN)
	if math.IsNaN(brier) || math.IsInf(brier, 0) {
		brier = 0
	}
	if math.IsNaN(roi) || math.IsInf(roi, 0) {
		roi = 0
	}
	return brier, roi, totalN
}

func loadCLIFixtures(csvPath string) (*V1Fixtures, string, error) {
	if strings.TrimSpace(csvPath) == "" {
		if dir := findDocsDir(); dir != "" {
			if fx, err := LoadV1Fixtures(dir); err == nil {
				return fx, "bundled:v1-24h", nil
			}
		}
		fx, err := embeddedV1Fixtures()
		if err != nil {
			return nil, "", fmt.Errorf("bundled v1 fixture: %w", err)
		}
		return fx, "bundled:v1-24h", nil
	}
	info, err := os.Stat(csvPath)
	if err != nil {
		return nil, "", fmt.Errorf("--csv %s: %w", csvPath, err)
	}
	if info.IsDir() {
		fx, err := LoadV1Fixtures(csvPath)
		if err != nil {
			return nil, "", err
		}
		return fx, csvPath, nil
	}
	fx := &V1Fixtures{}
	if err := loadOrdersCSV(csvPath, &fx.Orders); err != nil {
		return nil, "", err
	}
	settlePath := filepath.Join(filepath.Dir(csvPath), "trade-settlements-24h.csv")
	if _, err := os.Stat(settlePath); err == nil {
		if err := loadSettlementsCSV(settlePath, &fx.Settlements); err != nil {
			return nil, "", err
		}
	} else {
		settles, err := parseSettlementCSV(strings.NewReader(bundledSettlementsCSV))
		if err != nil {
			return nil, "", err
		}
		fx.Settlements = settles
	}
	fx.RawOrders = len(fx.Orders)
	fx.RawSettlements = len(fx.Settlements)
	return fx, csvPath, nil
}

func findDocsDir() string {
	var cands []string
	for _, base := range []string{".", "..", "../..", "../../..", "../../../.."} {
		cands = append(cands, filepath.Join(base, "docs"))
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		dir := filepath.Dir(file)
		for i := 0; i < 8; i++ {
			cands = append(cands, filepath.Join(dir, "docs"))
			dir = filepath.Dir(dir)
		}
	}
	for _, c := range cands {
		if _, err := os.Stat(filepath.Join(c, "trade-orders-24h.csv")); err != nil {
			continue
		}
		if _, err := os.Stat(filepath.Join(c, "trade-settlements-24h.csv")); err == nil {
			return c
		}
	}
	return ""
}

func embeddedV1Fixtures() (*V1Fixtures, error) {
	orders, err := parseOrderCSV(strings.NewReader(bundledOrdersCSV))
	if err != nil {
		return nil, err
	}
	settles, err := parseSettlementCSV(strings.NewReader(bundledSettlementsCSV))
	if err != nil {
		return nil, err
	}
	return &V1Fixtures{
		Orders: orders, Settlements: settles,
		RawOrders: len(orders), RawSettlements: len(settles),
	}, nil
}

func parseOrderCSV(r io.Reader) ([]V1Order, error) {
	cr := csv.NewReader(r)
	hdr, err := cr.Read()
	if err != nil {
		return nil, err
	}
	col := map[string]int{}
	for i, h := range hdr {
		col[strings.TrimSpace(h)] = i
	}
	var out []V1Order
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		get := func(name string) string {
			if i, ok := col[name]; ok && i < len(rec) {
				return strings.TrimSpace(rec[i])
			}
			return ""
		}
		ts, err := time.Parse(time.RFC3339Nano, get("created_time"))
		if err != nil {
			return nil, fmt.Errorf("created_time %q: %w", get("created_time"), err)
		}
		px, err := strconv.ParseFloat(get("px"), 64)
		if err != nil {
			return nil, fmt.Errorf("px: %w", err)
		}
		initC, _ := strconv.ParseFloat(get("initial_count"), 64)
		fillC, _ := strconv.ParseFloat(get("fill_count"), 64)
		cost, _ := strconv.ParseFloat(get("fill_cost_usd"), 64)
		out = append(out, V1Order{
			CreatedTime: ts.UTC(), Ticker: get("ticker"), Side: get("side"),
			Price: px, OrderType: get("order_type"), InitialCount: initC,
			FillCount: fillC, FillCostUSD: cost, Status: get("status"),
		})
	}
	return out, nil
}

func parseSettlementCSV(r io.Reader) ([]V1Settlement, error) {
	cr := csv.NewReader(r)
	hdr, err := cr.Read()
	if err != nil {
		return nil, err
	}
	col := map[string]int{}
	for i, h := range hdr {
		col[strings.TrimSpace(h)] = i
	}
	var out []V1Settlement
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		get := func(name string) string {
			if i, ok := col[name]; ok && i < len(rec) {
				return strings.TrimSpace(rec[i])
			}
			return ""
		}
		ts, err := time.Parse(time.RFC3339Nano, get("settled_time"))
		if err != nil {
			return nil, fmt.Errorf("settled_time %q: %w", get("settled_time"), err)
		}
		pf := func(name string) float64 {
			v, _ := strconv.ParseFloat(get(name), 64)
			return v
		}
		out = append(out, V1Settlement{
			SettledTime: ts.UTC(), Event: get("event"), Ticker: get("ticker"),
			Result: get("result"), YesCount: pf("yes_count"), NoCount: pf("no_count"),
			CostUSD: pf("cost_usd"), RevenueUSD: pf("revenue_usd"),
			FeeUSD: pf("fee_usd"), PnlGross: pf("pnl_usd_gross"),
		})
	}
	return out, nil
}

const bundledOrdersCSV = `created_time,ticker,side,px,order_type,initial_count,fill_count,fill_cost_usd,status
2026-12-13T08:35:05.728673Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T08:35:06.147559Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T08:40:03.855344Z,KXNFLTOTAL-26DEC19CHIBUF-47,yes,0.6700,limit,1.00,1.00,0.67,executed
2026-12-13T08:40:04.245776Z,KXNFLTOTAL-26DEC19CHIBUF-47,yes,0.6700,limit,1.00,1.00,0.67,executed
2026-12-13T09:30:16.191225Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:30:16.51082Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:30:17.507855Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:39:01.858739Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:39:02.412301Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:39:03.41137Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:49:11.180938Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:49:11.469794Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T09:54:16.914214Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:02:59.614711Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:35:26.77098Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:35:59.405102Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:36:32.573069Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:37:05.654752Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:37:38.819587Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:38:11.600656Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:38:44.638655Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:39:17.682767Z,KXESOCCERGAME-26DEC130532MILLDEMI-MILL,yes,0.6900,limit,1.00,0.00,0.0,canceled
2026-12-13T10:39:29.198947Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:39:32.021084Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:39:35.333706Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:39:38.686409Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:39:42.405557Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T10:39:46.861152Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T11:11:22.452758Z,KXLIGAFTOTAL-26DEC13RSOATM-3,yes,0.5300,limit,1.00,1.00,0.53,executed
2026-12-13T11:11:24.608114Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T11:16:14.798055Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T11:17:49.234195Z,KXLIGAFTOTAL-26DEC13RSOATM-3,yes,0.4800,limit,1.00,1.00,0.48,executed
2026-12-13T11:17:53.437728Z,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,yes,0.5000,limit,1.00,1.00,0.5,executed
2026-12-13T11:19:55.676012Z,KXLIGAFTOTAL-26DEC13RSOATM-2,yes,0.7200,limit,1.00,1.00,0.72,executed
2026-12-13T11:22:06.099041Z,KXTHAIL1TOTAL-26DEC13BGKCHO-2,yes,0.7500,limit,1.00,0.00,0.0,canceled
2026-12-13T11:23:04.783462Z,KXUKRPLTOTAL-26DEC13VRIKHA-2,yes,0.6500,limit,1.00,1.00,0.64,executed
2026-12-13T11:25:17.545718Z,KXUKRPLTOTAL-26DEC13VRIKHA-2,yes,0.6400,limit,1.00,1.00,0.64,executed
2026-12-13T11:27:35.753897Z,KXTHAIL1TOTAL-26DEC13BGKCHO-2,yes,0.7500,limit,1.00,0.00,0.0,canceled
2026-12-13T11:37:54.015967Z,KXRAIN-26DEC13-WPB,yes,0.7700,limit,1.00,1.00,0.77,executed
2026-12-13T11:38:22.805548Z,KXEREDIVISIETOTAL-26DEC13PSVTEL-3,yes,0.7200,limit,1.00,1.00,0.72,executed
2026-12-13T11:39:24.319122Z,KXLIGAFTOTAL-26DEC13RSOATM-2,yes,0.5800,limit,1.00,1.00,0.58,executed
2026-12-13T11:42:43.73759Z,KXINDSLTOTAL-26DEC13MUMEB-2,yes,0.7200,limit,1.00,1.00,0.72,executed
2026-12-13T11:50:57.816251Z,KXEREDIVISIETOTAL-26DEC13PSVTEL-3,yes,0.7200,limit,1.00,0.00,0.0,canceled
2026-12-13T11:53:10.14421Z,KXLIGAFTOTAL-26DEC13RSOATM-3,yes,0.2300,limit,1.00,1.00,0.23,executed
2026-12-13T11:53:32.982764Z,KXRAIN-26DEC13-WPB,yes,0.7700,limit,1.00,1.00,0.77,executed
2026-12-13T12:03:31.879388Z,KXINDSLTOTAL-26DEC13MUMEB-6,yes,0.2000,limit,1.00,0.00,0.0,canceled
2026-12-13T12:08:29.116237Z,KXMLBSEASONGAMES-27-600,yes,0.7400,limit,1.00,1.00,0.74,executed
2026-12-13T12:14:13.903379Z,KXRAIN-26DEC13-WPB,yes,0.7500,limit,1.00,1.00,0.75,executed
2026-12-13T12:20:04.859929Z,KXLIGAFTOTAL-26DEC13RSOATM-2,yes,0.3700,limit,1.00,1.00,0.37,executed
2026-12-13T12:27:01.108811Z,KXIDNSLTOTAL-26DEC13SAMPER-1,yes,0.8600,limit,1.00,1.00,0.86,executed
2026-12-13T12:28:13.375738Z,KXHUNNB1TOTAL-26DEC13ZALHON-2,yes,0.7100,limit,1.00,1.00,0.71,executed
2026-12-13T12:29:29.778897Z,KXIDNSLTOTAL-26DEC13SAMPER-2,yes,0.5600,limit,1.00,1.00,0.56,executed
2026-12-13T12:33:18.531524Z,KXMLBSEASONGAMES-27-600,yes,0.7400,limit,1.00,1.00,0.74,executed
2026-12-13T12:37:36.494395Z,KXTHAIL1TOTAL-26DEC13BGKCHO-2,yes,0.4700,limit,1.00,1.00,0.47,executed
2026-12-13T18:35:08.151897Z,KXNFLSPREAD-26DEC13NOCAR-CAR6,yes,0.5300,limit,1.00,0.00,0.0,canceled
`
const bundledSettlementsCSV = `settled_time,event,ticker,result,yes_count,no_count,cost_usd,revenue_usd,fee_usd,pnl_usd_gross
2026-12-13T12:55:00.370893Z,KXTHAIL1TOTAL-26DEC13BGKCHO,KXTHAIL1TOTAL-26DEC13BGKCHO-2,yes,1.00,0.00,0.47,1.0000,0.000000,0.53
2026-12-13T12:59:00.325909Z,KXUKRPLTOTAL-26DEC13VRIKHA,KXUKRPLTOTAL-26DEC13VRIKHA-2,no,2.00,0.00,1.28,0.0000,0.032400,-1.28
2026-12-13T13:00:40.388008Z,KXLIGAFTOTAL-26DEC13RSOATM,KXLIGAFTOTAL-26DEC13RSOATM-2,no,3.00,0.00,1.67,0.0000,0.047700,-1.67
2026-12-13T13:00:40.389272Z,KXLIGAFTOTAL-26DEC13RSOATM,KXLIGAFTOTAL-26DEC13RSOATM-3,no,3.00,0.00,1.24,0.0000,0.029900,-1.24
2026-12-13T13:10:40.374838Z,KXEREDIVISIETOTAL-26DEC13PSVTEL,KXEREDIVISIETOTAL-26DEC13PSVTEL-3,yes,1.00,0.00,0.72,1.0000,0.000000,0.28
2026-12-13T13:30:50.380093Z,KXINDSLTOTAL-26DEC13MUMEB,KXINDSLTOTAL-26DEC13MUMEB-2,yes,1.00,0.00,0.72,1.0000,0.014200,0.28
2026-12-13T14:05:15.373444Z,KXIDNSLTOTAL-26DEC13SAMPER,KXIDNSLTOTAL-26DEC13SAMPER-2,no,1.00,0.00,0.56,0.0000,0.017300,-0.56
2026-12-13T14:05:15.376096Z,KXIDNSLTOTAL-26DEC13SAMPER,KXIDNSLTOTAL-26DEC13SAMPER-1,yes,1.00,0.00,0.86,1.0000,0.008500,0.14
2026-12-13T14:15:05.371559Z,KXHUNNB1TOTAL-26DEC13ZALHON,KXHUNNB1TOTAL-26DEC13ZALHON-2,yes,1.00,0.00,0.71,1.0000,0.014500,0.29
2026-12-13T21:25:30.327301Z,KXNFLRRYDS-26DEC13NOCAR,KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12,no,21.00,0.00,10.5,0.0000,0.367500,-10.5
`
