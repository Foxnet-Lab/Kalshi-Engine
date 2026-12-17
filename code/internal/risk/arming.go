package risk

// §18.5.1: three-key live arming, file-based KILL_SWITCH, and the
// paper -> probation -> live graduation ladder. All state is engine-side and
// every transition is audited (append-only audit events).

import (
	"os"
	"path/filepath"

	"kalshi-v2/internal/domain"
)

// KillSwitchFile is the emergency stop sentinel (repo root or cwd).
const KillSwitchFile = "KILL_SWITCH"

// Armed implements the THREE-KEY gate at the single ExecutionGateway boundary:
//  1. KALSHI_LIVE=true (env)
//  2. execution.live: true (config)
//  3. dry_run == false (+ the existing --allow-real check)
//
// Missing ANY key forces dry-run/paper interception. Zero implicit bypasses.
func Armed(envLive, cfgLive, dryRun, allowReal bool) bool {
	if !envLive {
		return false
	}
	if !cfgLive {
		return false
	}
	if dryRun {
		return false
	}
	return allowReal
}

// IsKillSwitchPresent reports whether the KILL_SWITCH file exists in any of
// the searched directories (repo root / cwd).
func IsKillSwitchPresent(dirs ...string) bool {
	for _, d := range dirs {
		if d == "" {
			continue
		}
		if fi, err := os.Stat(filepath.Join(d, KillSwitchFile)); err == nil && !fi.IsDir() {
			return true
		}
	}
	return false
}

// CheckKillSwitch scans for KILL_SWITCH (every decision cycle + pre-dispatch):
// on transition it halts entries (KillSwitchActive), emits the durable
// system.kill_switch event once, and clears when the file is removed. Risk-
// reducing exits remain permitted (they are risk-reducing).
func (l *Ledger) CheckKillSwitch(dirs ...string) bool {
	found := IsKillSwitchPresent(dirs...)
	l.mu.Lock()
	prev := l.st.KillSwitchActive
	l.st.KillSwitchActive = found
	emit := found && !prev
	l.mu.Unlock()
	if emit && l.bus != nil {
		_ = l.bus.Publish(domain.Event{V: 1, Type: domain.EvKillSwitch, Agent: "risk",
			Payload: domain.BannerPayload{Text: "KILL_SWITCH present: new entries halted; risk-reducing exits permitted"}})
		if err := l.persist(); err != nil {
			_ = err
		}
	}
	if !found && prev {
		// cleared -> allow entries again (persist the cleared flag)
		_ = l.persist()
	}
	return found
}

// SetKillSwitchActive is the test/injection hook for the kill switch state.
func (l *Ledger) SetKillSwitchActive(active bool) {
	l.mu.Lock()
	l.st.KillSwitchActive = active
	l.mu.Unlock()
	_ = l.persist()
}

// Graduate promotes/derives a lane tier on the §18.5.1 ladder. Promotion takes
// forward-only proof (§8.1: lane n >= 10) + positive Brier skill vs entry;
// the audit row is append-only (EvGraduation; the ledger's LaneTiers snapshot
// is the durable projection). Returns the new tier.
func (l *Ledger) Graduate(lane, from string, laneN int, brierSkillOK bool) string {
	next := from
	switch from {
	case "paper":
		if laneN >= 10 && brierSkillOK {
			next = "probation"
		}
	case "probation":
		if laneN >= 10 && brierSkillOK {
			next = "live"
		}
	}
	if next != from {
		l.mu.Lock()
		cur := l.st.LaneTiers[lane]
		if cur == "" {
			cur = "paper"
		}
		l.st.LaneTiers[lane] = next
		l.mu.Unlock()
		_ = l.persist()
		if l.bus != nil {
			_ = l.bus.Publish(domain.Event{V: 1, Type: domain.EvGraduation, Agent: "risk",
				Payload: domain.GraduationPayload{Lane: lane, From: cur, To: next, Reason: "forward-settled floors + Brier skill"}})
		}
	}
	return next
}

// KillSwitchAllowed reports whether NEW entries are permitted (risk-reducing
// exits never consult this — they are always allowed).
func (l *Ledger) KillSwitchAllowed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.st.KillSwitchActive && len(l.st.HardLocks) == 0 && !l.st.RiskLocked
}
