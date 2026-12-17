package risk

// M3-AUD-03: every mutation + persistLocked() lives in ONE l.mu critical
// section — two goroutines can never race l.st or the .tmp rename. This test
// hammers fills, placements, settles, kill-switch transitions, RollDay and the
// Run loop SIMULTANEOUSLY; run with -race -count=20 -cpu=1,2,4.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func TestConcurrentLedgerMutations(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(filepath.Join(dir, "risk_state.json"), nil, Options{
		MaxDailyExposure: 50, MaxDailyLoss: 30, UWHourlyBudget: 100,
	}, dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	l.SetNow(now)
	l.SetKillSwitchDirs(dir)
	killFile := filepath.Join(dir, KillSwitchFile)

	var wg sync.WaitGroup

	// 8 writers hammering distinct tickers.
	const writers = 8
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			base := time.Now()
			for i := 0; i < 60; i++ {
				tk := fmt.Sprintf("KXA-%d", w)
				m := domain.Market{Ticker: tk, Series: "KXS", Category: "Sports-NFL"}
				l.RecordFill(m, 0.5, 1, fmt.Sprintf("c-%d-%d", w, i), fmt.Sprintf("fp-%d", i),
					base.Add(time.Duration(i)*time.Millisecond), true)
				l.CommitPlacement(base.Add(time.Duration(i) * time.Millisecond))
				if i%7 == 0 {
					l.RecordSettle(tk, "KXS", 0, base.Add(time.Duration(i)*time.Millisecond), 0.5, 1)
				}
			}
		}(w)
	}

	// Kill-switch flapper: toggles the sentinel and polls.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			_ = os.WriteFile(killFile, []byte("stop"), 0o644)
			l.CheckKillSwitch(dir)
			_ = os.Remove(killFile)
			l.CheckKillSwitch(dir)
		}
	}()

	// Day-rollover churner: crosses the UTC boundary repeatedly.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			l.RollDay(now.Add(time.Duration(i) * time.Hour)) // crosses midnight at i>=12
			l.SetEquity(100 + float64(i))
		}
	}()

	// The Run daemon loop itself, alive for ~30ms alongside the writers.
	runCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		l.Run(runCtx)
	}()
	wg.Wait()

	// The ledger file must still be a valid risk_state.json with all tickers
	// present (every mutation persisted synchronously inside its critical
	// section — nothing was lost to a .tmp rename race).
	raw, err := os.ReadFile(filepath.Join(dir, "risk_state.json"))
	if err != nil {
		t.Fatal(err)
	}
	var st domain.RiskState
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("ledger file corrupt after concurrency: %v", err)
	}
	if len(st.PerTicker) != writers {
		t.Fatalf("per-ticker = %d, want %d (all writers' fills persisted)", len(st.PerTicker), writers)
	}
	if st.Now.IsZero() {
		t.Fatal("ledger clock lost")
	}
}
