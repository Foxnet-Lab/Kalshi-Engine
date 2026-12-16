package tui

import (
	"strings"
	"testing"
)

func TestRenderStatus(t *testing.T) {
	s := Render(Status{
		RunID: "r-abc", WSState: "connected", Markets: 42, Hot: 7, Dirty: 1, Stale: 2,
		Drops: 3, Resnaps: 2, GapRepairs: 1, Choke: "ECONOMY", QPUFeed: "off",
	})
	for _, want := range []string{"KALSHI ENGINE · M1 CONSOLE", "r-abc", "connected", "books: 42 markets", "hot=7", "dirty=1", "stale=2", "drops=3", "ECONOMY", "qpu-feed: off"} {
		if !strings.Contains(s, want) {
			t.Errorf("render missing %q\n%s", want, s)
		}
	}
	if strings.Contains(s, "STARVED") {
		t.Error("normal status must not show the STARVED banner")
	}
}

func TestRenderStatusStarvedBanner(t *testing.T) {
	s := Render(Status{RunID: "r-1", WSState: "reconnecting", BackoffMS: 800,
		Choke: "STARVED", Starved: true, QPUFeed: "on"})
	if !strings.Contains(s, "STARVED (I11)") || !strings.Contains(s, "LOCKED") {
		t.Errorf("STARVED banner missing:\n%s", s)
	}
	if !strings.Contains(s, "backoff 800ms") {
		t.Errorf("reconnect backoff detail missing:\n%s", s)
	}
}
