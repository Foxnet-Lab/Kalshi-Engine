package tui

// SIM-B (v2.10): non-blocking sim playback transport controls for the Bubble
// Tea TUI. The controller is a thread-safe view/transport handle over a sim
// that runs elsewhere (replay harness / live-LLM / live-all modes are owned
// by internal/replay + cmd/kalshi — NEVER touched here): pause/resume, speed,
// and single-step with a cheap Snapshot the TUI renders every refresh tick.
// Every operation takes the mutex only for the mutation and returns; nothing
// here blocks or sleeps.

import (
	"context"
	"math"
	"sync"
	"time"
)

// Wait-seam speed bounds (SIM-MERGE §1: SetSpeed clamps to [0.5, 50]).
const (
	playbackWaitMinSpeed = 0.5
	playbackWaitMaxSpeed = 50.0
)

// Playback modes (display/transport labels).
const (
	PlaybackModeOffline = "offline"
	PlaybackModeLiveLLM = "live-llm"
	PlaybackModeLiveAll = "live-all"
)

// Playback speed bounds (multiplicative steps: Faster doubles, Slower halves).
const (
	playbackDefaultSpeed = 1.0
	playbackMinSpeed     = 0.25
	playbackMaxSpeed     = 16.0
)

// PlaybackState is one consistent snapshot of the sim playback transport.
type PlaybackState struct {
	Active  bool
	Paused  bool
	Speed   float64
	Current int
	Total   int
	Mode    string // "offline" | "live-llm" | "live-all"
}

// PlaybackController is the transport interface the TUI drives without ever
// blocking the sim loop. Implementations must be safe for concurrent use
// (the TUI goroutine + the sim goroutine both hold the handle).
type PlaybackController interface {
	// TogglePause flips the paused flag and returns the NEW paused state
	// (false when playback is inactive).
	TogglePause() bool
	// Faster doubles the playback speed (clamped), returning the new speed.
	Faster() float64
	// Slower halves the playback speed (clamped), returning the new speed.
	Slower() float64
	// StepOnce advances the transport by exactly one sim frame (clamped to
	// Total; no-op when inactive or already at the end).
	StepOnce()
	// Snapshot returns a consistent point-in-time copy of the transport.
	Snapshot() PlaybackState
}

// SimPlaybackController is the thread-safe default PlaybackController.
type SimPlaybackController struct {
	mu    sync.Mutex
	state PlaybackState

	// WaitStep seam channels (buffered 1; never block the signaler):
	//   stepCh  — StepOnce releases exactly ONE paused WaitStep.
	//   stateCh — TogglePause wakes WaitStep so it re-reads the paused flag.
	stepCh  chan struct{}
	stateCh chan struct{}
}

// NewPlaybackController builds a controller over total sim frames in the
// given mode. Active = total > 0; starts unpaused at 1.0x with Current 0.
// Unknown modes normalize to offline.
func NewPlaybackController(total int, mode string) *SimPlaybackController {
	if total < 0 {
		total = 0
	}
	switch mode {
	case PlaybackModeOffline, PlaybackModeLiveLLM, PlaybackModeLiveAll:
	default:
		mode = PlaybackModeOffline
	}
	return &SimPlaybackController{
		state: PlaybackState{
			Active: total > 0,
			Speed:  playbackDefaultSpeed,
			Total:  total,
			Mode:   mode,
		},
		stepCh:  make(chan struct{}, 1),
		stateCh: make(chan struct{}, 1),
	}
}

// signalLocked performs a non-blocking send (never blocks under the mutex).
func signalLocked(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// TogglePause flips pause; returns the new paused value (false when inactive).
func (p *SimPlaybackController) TogglePause() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.state.Active {
		p.state.Paused = false
		return false
	}
	p.state.Paused = !p.state.Paused
	signalLocked(p.stateCh) // wake a paused WaitStep to re-read the flag
	return p.state.Paused
}

// Faster doubles the speed (clamped to playbackMaxSpeed).
func (p *SimPlaybackController) Faster() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state.Speed = clampSpeed(round2(p.state.Speed) * 2)
	return round2(p.state.Speed)
}

// Slower halves the speed (clamped to playbackMinSpeed).
func (p *SimPlaybackController) Slower() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state.Speed = clampSpeed(round2(p.state.Speed) / 2)
	return round2(p.state.Speed)
}

// StepOnce advances by one frame, clamped to [0, Total]; no-op when inactive
// or already at the end. While paused it also releases exactly ONE paused
// WaitStep via stepCh (SIM-MERGE §1).
func (p *SimPlaybackController) StepOnce() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.state.Active || p.state.Current >= p.state.Total {
		return
	}
	p.state.Current++
	if p.state.Paused {
		signalLocked(p.stepCh)
	}
}

// SetSpeed sets the playback speed, clamped to [0.5, 50] (SIM-MERGE §1).
func (p *SimPlaybackController) SetSpeed(v float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if math.IsNaN(v) || v < playbackWaitMinSpeed {
		v = playbackWaitMinSpeed
	}
	if v > playbackWaitMaxSpeed {
		v = playbackWaitMaxSpeed
	}
	p.state.Speed = v
}

// SetProgress updates the displayed progress and active flag (SIM-MERGE §1):
// Current = current, Total = total, Active = total > 0.
func (p *SimPlaybackController) SetProgress(current, total int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if total < 0 {
		total = 0
	}
	if current < 0 {
		current = 0
	}
	if total > 0 && current > total {
		current = total
	}
	p.state.Current = current
	p.state.Total = total
	p.state.Active = total > 0
}

// WaitStep is the replay.SimConfig.WaitStep seam (SIM-MERGE §1):
//   - updates progress (SetProgress(idx, total));
//   - while PAUSED, blocks until unpaused, StepOnce() releases exactly ONE
//     step, or ctx is cancelled;
//   - while RUNNING, sleeps baseDelay/speed (ctx-cancellable) when baseDelay
//     and speed are positive.
func (p *SimPlaybackController) WaitStep(ctx context.Context, idx, total int, baseDelay time.Duration) error {
	p.SetProgress(idx, total)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		paused := p.state.Paused
		speed := p.state.Speed
		p.mu.Unlock()
		if !paused {
			if baseDelay > 0 && speed > 0 {
				d := time.Duration(float64(baseDelay) / speed)
				if d > 0 {
					tm := time.NewTimer(d)
					select {
					case <-ctx.Done():
						tm.Stop()
						return ctx.Err()
					case <-tm.C:
					}
				}
			}
			return nil
		}
		// Paused: wait for one step, an unpause signal, or cancellation.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.stepCh:
			return nil // exactly one step released
		case <-p.stateCh:
			// Re-read the paused flag (resumed -> proceed, still paused -> wait).
		}
	}
}

// Snapshot returns a consistent copy of the transport state.
func (p *SimPlaybackController) Snapshot() PlaybackState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// clampSpeed bounds a speed value to the playback range.
func clampSpeed(v float64) float64 {
	if v < playbackMinSpeed {
		return playbackMinSpeed
	}
	if v > playbackMaxSpeed {
		return playbackMaxSpeed
	}
	return v
}

// round2 rounds to 2 decimals (avoids binary float noise like 0.30000000000000004).
func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
