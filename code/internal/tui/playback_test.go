package tui

// SIM-B (v2.10): playback transport controller unit tests — semantics,
// clamping, state isolation, and concurrency safety under -race.

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestNewPlaybackControllerDefaults(t *testing.T) {
	p := NewPlaybackController(300, PlaybackModeLiveLLM)
	s := p.Snapshot()
	if !s.Active || s.Paused || s.Total != 300 || s.Current != 0 {
		t.Fatalf("unexpected live-llm snapshot: %+v", s)
	}
	if s.Speed != 1.0 {
		t.Fatalf("default speed = %v, want 1", s.Speed)
	}
	if s.Mode != PlaybackModeLiveLLM {
		t.Fatalf("mode = %q, want live-llm", s.Mode)
	}

	// Zero frames -> inactive; unknown mode normalized to offline; negative
	// total clamped.
	if s := NewPlaybackController(0, PlaybackModeOffline).Snapshot(); s.Active {
		t.Fatal("total 0 must be inactive")
	}
	if s := NewPlaybackController(10, "bogus").Snapshot(); s.Mode != PlaybackModeOffline {
		t.Fatalf("unknown mode kept: %q", s.Mode)
	}
	if s := NewPlaybackController(-5, PlaybackModeLiveAll).Snapshot(); s.Total != 0 || s.Active {
		t.Fatalf("negative total not clamped: %+v", s)
	}
}

func TestTogglePause(t *testing.T) {
	p := NewPlaybackController(10, PlaybackModeOffline)
	if got := p.TogglePause(); !got {
		t.Fatal("first toggle should pause")
	}
	if s := p.Snapshot(); !s.Paused {
		t.Fatal("snapshot did not reflect pause")
	}
	if got := p.TogglePause(); got {
		t.Fatal("second toggle should resume")
	}
	if s := p.Snapshot(); s.Paused {
		t.Fatal("snapshot did not reflect resume")
	}

	// Inactive: toggle never pauses.
	in := NewPlaybackController(0, PlaybackModeOffline)
	if got := in.TogglePause(); got {
		t.Fatal("inactive toggle must return false")
	}
	if s := in.Snapshot(); s.Paused || s.Active {
		t.Fatalf("inactive snapshot mutated: %+v", s)
	}
}

func TestSpeedFasterSlower(t *testing.T) {
	p := NewPlaybackController(100, PlaybackModeOffline)
	if got := p.Faster(); got != 2 {
		t.Fatalf("faster = %v, want 2", got)
	}
	if got := p.Faster(); got != 4 {
		t.Fatalf("faster x2 = %v, want 4", got)
	}
	if got := p.Slower(); got != 2 {
		t.Fatalf("slower = %v, want 2", got)
	}
	if got := p.Slower(); got != 1 {
		t.Fatalf("slower x2 = %v, want 1", got)
	}

	// Clamping at the bounds.
	for i := 0; i < 20; i++ {
		p.Faster()
	}
	if s := p.Snapshot(); s.Speed != playbackMaxSpeed {
		t.Fatalf("faster clamp = %v, want %v", s.Speed, playbackMaxSpeed)
	}
	for i := 0; i < 40; i++ {
		p.Slower()
	}
	if s := p.Snapshot(); s.Speed != playbackMinSpeed {
		t.Fatalf("slower clamp = %v, want %v", s.Speed, playbackMinSpeed)
	}

	// Rounding stays clean at fractional steps.
	q := NewPlaybackController(10, PlaybackModeOffline)
	q.Slower() // 0.5
	if s := q.Snapshot(); s.Speed != 0.5 {
		t.Fatalf("speed = %v, want exactly 0.5 (no float noise)", s.Speed)
	}
}

func TestStepOnce(t *testing.T) {
	p := NewPlaybackController(3, PlaybackModeOffline)
	for i := 1; i <= 3; i++ {
		p.StepOnce()
		if s := p.Snapshot(); s.Current != i {
			t.Fatalf("after %d steps current = %d", i, s.Current)
		}
	}
	p.StepOnce() // clamped at Total
	if s := p.Snapshot(); s.Current != 3 {
		t.Fatalf("step past end = %d, want 3", s.Current)
	}

	// Inactive step is a no-op.
	in := NewPlaybackController(0, PlaybackModeOffline)
	in.StepOnce()
	if s := in.Snapshot(); s.Current != 0 {
		t.Fatalf("inactive step advanced to %d", s.Current)
	}
}

func TestSnapshotIsolate(t *testing.T) {
	p := NewPlaybackController(5, PlaybackModeOffline)
	before := p.Snapshot()
	p.TogglePause()
	p.Faster()
	p.StepOnce()
	if before.Paused || before.Current != 0 || before.Speed != 1 {
		t.Fatalf("snapshot mutated by later ops: %+v", before)
	}
}

// TestPlaybackConcurrentSafety hammers the controller from many goroutines
// (TUI + sim contending on the same handle) — -race validates the mutex.
func TestPlaybackConcurrentSafety(t *testing.T) {
	p := NewPlaybackController(1000, PlaybackModeLiveAll)
	var wg sync.WaitGroup
	var steps atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				switch id % 4 {
				case 0:
					p.TogglePause()
				case 1:
					p.Faster()
				case 2:
					p.Slower()
				case 3:
					p.StepOnce()
					steps.Add(1)
				}
				_ = p.Snapshot()
			}
		}(g)
	}
	wg.Wait()
	s := p.Snapshot()
	if s.Total != 1000 || s.Current < 0 || s.Current > s.Total {
		t.Fatalf("corrupted final state: %+v", s)
	}
	if s.Speed < playbackMinSpeed || s.Speed > playbackMaxSpeed {
		t.Fatalf("speed out of bounds: %v", s.Speed)
	}
	if steps.Load() == 0 {
		t.Fatal("no steps executed")
	}
}
