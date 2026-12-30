package spec

import "testing"

func TestGateThresholdsAndHysteresis(t *testing.T) {
	g := NewGate(DefaultConfig())

	// Warmup starts conservatively enabled
	dec := g.Evaluate("s1", 0)
	if !dec.EnableSpec || dec.DraftK != 3 || dec.Reason != "warmup" {
		t.Fatalf("unexpected warmup decision: %+v", dec)
	}

	// High alpha (>= 0.70) promotes to MaxDraftK=6
	g.Record("s1", 8, 10)
	dec = g.Evaluate("s1", 0)
	if !dec.EnableSpec || dec.DraftK != 6 || dec.Reason != "high_alpha" {
		t.Fatalf("expected high_alpha DraftK=6, got %+v", dec)
	}

	// Low alpha (< 0.45) disables speculation
	for i := 0; i < 4; i++ {
		g.Record("s1", 2, 10)
	}
	dec = g.Evaluate("s1", 0)
	if dec.EnableSpec || dec.DraftK != 0 || dec.Reason != "low_alpha" {
		t.Fatalf("expected low_alpha bypass, got %+v", dec)
	}

	// Hysteresis: rolling alpha around 0.46 (< ReenableAlpha=0.50) stays disabled
	g.Record("s1", 9, 10)
	dec = g.Evaluate("s1", 0)
	if dec.EnableSpec {
		t.Fatalf("expected hysteresis to keep spec disabled until alpha >= 0.50, got %+v", dec)
	}

	// High queue depth always bypasses
	dec = g.Evaluate("fresh-session", 4)
	if dec.EnableSpec || dec.Reason != "high_queue" {
		t.Fatalf("expected high_queue bypass, got %+v", dec)
	}
}
