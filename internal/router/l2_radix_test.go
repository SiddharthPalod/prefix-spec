package router

import (
	"context"
	"testing"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func TestL2RadixPrefixAffinityAndQueueBalance(t *testing.T) {
	pool := stubWorkerProvider{workers: []string{"w1", "w2"}}
	reg := prometheus.NewRegistry()
	collector := metrics.NewCollector(reg, "l2")

	cfg := DefaultL2Config()
	cfg.BlockSize = 4
	cfg.Beta = 1.0
	cfg.Lambda = 0.8
	r := NewL2Radix(pool, cfg, collector)

	ctx := context.Background()
	shared := "system prompt with many shared tokens across turns one two three four"

	// Turn 1: picks initial worker and warms prefix
	d1, err := r.Select(ctx, "s1", shared+" turn1")
	if err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	firstWorker := d1.TargetWorker
	r.ReportOutcome("s1", firstWorker, 100, 10, d1.MatchedTokens)

	// Turn 2: same prefix should route back to firstWorker with MatchedTokens > 0
	d2, err := r.Select(ctx, "s1", shared+" turn2")
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if d2.TargetWorker != firstWorker {
		t.Fatalf("expected prefix affinity to %s, got %s", firstWorker, d2.TargetWorker)
	}
	if d2.MatchedTokens == 0 {
		t.Fatalf("expected MatchedTokens > 0 on turn 2")
	}

	// Simulate heavy queue on firstWorker (keep inflight without calling ReportOutcome)
	for i := 0; i < 6; i++ {
		_, _ = r.Select(ctx, "s1", shared+" burst")
	}
	// Eventually queue penalty (Lambda=0.8) must spill load onto the other worker
	spilled := false
	for i := 0; i < 4; i++ {
		d, err := r.Select(ctx, "s1", shared+" spill")
		if err != nil {
			t.Fatalf("spill select error: %v", err)
		}
		if d.TargetWorker != firstWorker {
			spilled = true
			break
		}
	}
	if !spilled {
		t.Fatalf("expected queue-depth penalty to spill requests away from hot worker %s", firstWorker)
	}
}
