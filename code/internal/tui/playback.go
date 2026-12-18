package tui

// SIM-B (v2.10): non-blocking sim playback transport controls for the Bubble
// Tea TUI. The controller is a thread-safe view/transport handle over a sim
// that runs elsewhere (replay harness / live-LLM / live-all modes are owned
// by internal/replay + cmd/kalshi — NEVER touched here): pause/resume, speed,
// and single-step with a cheap Snapshot the TUI renders every refresh tick.
// Every operation takes the mutex only for the mutation and returns; nothing
// here blocks or sleeps.

import (
	"math"
	"sync"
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
// or already at the end.
func (p *SimPlaybackController) StepOnce() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.state.Active || p.state.Current >= p.state.Total {
		return
	}
	p.state.Current++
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
