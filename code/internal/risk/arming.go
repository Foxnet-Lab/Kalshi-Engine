package risk

// §18.5.1: three-key live arming, file-based KILL_SWITCH, and the
// paper -> probation -> live graduation ladder. All state is engine-side and
// every transition is audited (append-only audit events). Lock discipline:
// mutations + persistLocked live in ONE l.mu critical section (M3-AUD-03).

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
	if !envLive || !cfgLive {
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
// reducing exits remain permitted.
func (l *Ledger) CheckKillSwitch(dirs ...string) bool {
	found := IsKillSwitchPresent(dirs...)
	l.mu.Lock()
	prev := l.st.KillSwitchActive
	l.st.KillSwitchActive = found
	emit := found && !prev
	_ = l.persistLocked()
	l.mu.Unlock()
	if emit && l.bus != nil {
		_ = l.bus.Publish(domain.Event{V: 1, Type: domain.EvKillSwitch, Agent: "risk",
			Payload: domain.BannerPayload{Text: "KILL_SWITCH present: new entries halted; risk-reducing exits permitted"}})
	}
	return found
}

// SetKillSwitchActive is the test/injection hook for the kill switch state.
func (l *Ledger) SetKillSwitchActive(active bool) {
	l.mu.Lock()
	l.st.KillSwitchActive = active
	_ = l.persistLocked()
	l.mu.Unlock()
}

// Graduate promotes a lane tier on the §18.5.1 ladder from forward-only proof
// (§8.1: lane n >= 10) + Brier skill; the transition is audited (EvGraduation).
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
	if next == from {
		return from
	}
	var cur string
	l.mu.Lock()
	cur = l.st.LaneTiers[lane]
	if cur == "" {
		cur = "paper"
	}
	l.st.LaneTiers[lane] = next
	_ = l.persistLocked()
	l.mu.Unlock()
	if l.bus != nil {
		_ = l.bus.Publish(domain.Event{V: 1, Type: domain.EvGraduation, Agent: "risk",
			Payload: domain.GraduationPayload{Lane: lane, From: cur, To: next, Reason: "forward-settled floors + Brier skill"}})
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

// SetKillSwitchDirs registers the kill-switch search directories (tests).
func (l *Ledger) SetKillSwitchDirs(dirs ...string) {
	l.mu.Lock()
	l.dir = dirs
	l.mu.Unlock()
}
