package router

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

type stubBackend struct {
	staged   atomic.Int64
	offloads atomic.Int64
}

func (s *stubBackend) Name() string { return "stub" }

func (s *stubBackend) Stage(_ context.Context, _ string, _ string) (int64, time.Duration, error) {
	s.staged.Add(1)
	return 4096, 5 * time.Millisecond, nil
}

func (s *stubBackend) Offload(_ context.Context, _ string, _ string) (int64, error) {
	s.offloads.Add(1)
	return 4096, nil
}

func TestL3TieredHydrationOnWorkerRestart(t *testing.T) {
	pool := stubWorkerProvider{workers: []string{"w1", "w2"}}
	reg := prometheus.NewRegistry()
	collector := metrics.NewCollector(reg, "l3")
	backend := &stubBackend{}

	cfg := DefaultL3Config()
	cfg.BlockSize = 4
	r := NewL3Tiered(pool, cfg, backend, collector)

	ctx := context.Background()
	prompt := "system prompt with shared workspace profile one two three four"

	// Turn 1: warms prefix on chosen worker and offloads to Tier-2 CPU pool
	d1, err := r.Select(ctx, "s1", prompt)
	if err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	r.ReportOutcome("s1", d1.TargetWorker, 120, 15, d1.MatchedTokens)

	// Wait briefly for async offload to populate Tier-2 CPU entry
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && backend.offloads.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if backend.offloads.Load() == 0 {
		t.Fatal("expected async offload to run after ReportOutcome")
	}
	// Give index.Upsert a moment after Offload returns
	time.Sleep(20 * time.Millisecond)

	// Simulate restart/loss of first worker's hot GPU cache
	r.DemoteWorker(d1.TargetWorker)

	// Turn 2: Tier-1 misses, Tier-2 hits -> should hydrate via backend.Stage
	d2, err := r.Select(ctx, "s1", prompt)
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if d2.MatchedTokens == 0 {
		t.Fatalf("expected Tier-2 MatchedTokens > 0 after DemoteWorker")
	}
	if backend.staged.Load() == 0 {
		t.Fatal("expected Tier-2 hydration to call backend.Stage")
	}
	r.ReportOutcome("s1", d2.TargetWorker, 40, 15, d2.MatchedTokens)
}

func TestL3TieredEdgeCasesAndNilBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := NewL3Tiered(stubWorkerProvider{workers: []string{"w1"}}, DefaultL3Config(), nil, nil)
	if _, err := r.Select(ctx, "s1", "hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	rEmpty := NewL3Tiered(stubWorkerProvider{workers: nil}, DefaultL3Config(), nil, nil)
	if _, err := rEmpty.Select(context.Background(), "s1", "hello"); !errors.Is(err, ErrNoHealthyWorkers) {
		t.Fatalf("expected ErrNoHealthyWorkers, got %v", err)
	}

	// Nil backend fallback should still route and release inflight cleanly
	d, err := r.Select(context.Background(), "s1", "hello world foo bar")
	if err != nil || d.TargetWorker != "w1" {
		t.Fatalf("unexpected nil-backend decision: %+v err=%v", d, err)
	}
	r.ReportOutcome("s1", d.TargetWorker, 10, 5, d.MatchedTokens)
}

func TestL3TieredSlotEvictionTriggersCPUHydrationAndSkipsRedundantOffload(t *testing.T) {
	pool := stubWorkerProvider{workers: []string{"w1"}}
	backend := &stubBackend{}

	cfg := DefaultL3Config()
	cfg.BlockSize = 4
	cfg.WorkerSlots = 1
	r := NewL3Tiered(pool, cfg, backend, nil)

	ctx := context.Background()
	p1 := "alpha " + strings.Repeat("shared workspace context ", 20)
	p2 := "beta " + strings.Repeat("different codebase context ", 20)

	// Turn 1 (p1): cold miss -> offloads once
	d1, err := r.Select(ctx, "s1", p1)
	if err != nil {
		t.Fatalf("p1 turn 1 error: %v", err)
	}
	r.ReportOutcome("s1", d1.TargetWorker, 100, 10, d1.MatchedTokens)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && backend.offloads.Load() < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if backend.offloads.Load() != 1 {
		t.Fatalf("expected 1 offload after p1 turn 1, got %d", backend.offloads.Load())
	}
	time.Sleep(20 * time.Millisecond)

	// Turn 2 (p1 + short follow-up): >= 90% already offloaded -> skips redundant offload
	d1b, err := r.Select(ctx, "s1", p1+" ok")
	if err != nil {
		t.Fatalf("p1 turn 2 error: %v", err)
	}
	r.ReportOutcome("s1", d1b.TargetWorker, 20, 10, d1b.MatchedTokens)
	time.Sleep(50 * time.Millisecond)
	if backend.offloads.Load() != 1 {
		t.Fatalf("expected redundant offload to be skipped, got %d offloads", backend.offloads.Load())
	}

	// Distinct prefix p2 evicts p1 from the single GPU slot (WorkerSlots=1)
	d2, err := r.Select(ctx, "s2", p2)
	if err != nil {
		t.Fatalf("p2 turn 1 error: %v", err)
	}
	r.ReportOutcome("s2", d2.TargetWorker, 100, 10, d2.MatchedTokens)

	// Returning to p1 should now hit TierCPU and hydrate via backend.Stage
	d3, err := r.Select(ctx, "s1", p1)
	if err != nil {
		t.Fatalf("p1 reload error: %v", err)
	}
	if d3.MatchedTokens == 0 {
		t.Fatalf("expected TierCPU MatchedTokens > 0 after slot eviction")
	}
	if backend.staged.Load() == 0 {
		t.Fatalf("expected backend.Stage to hydrate evicted prefix from TierCPU")
	}
	r.ReportOutcome("s1", d3.TargetWorker, 30, 10, d3.MatchedTokens)
}
