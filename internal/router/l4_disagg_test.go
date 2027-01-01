package router

import (
	"context"
	"strings"
	"testing"
)

type staticPool struct {
	workers []string
}

func (p staticPool) HealthyWorkers() []string {
	return append([]string(nil), p.workers...)
}

func TestL4DisaggExplicitPoolPartition(t *testing.T) {
	pool := staticPool{workers: []string{"http://p1", "http://d1", "http://d2"}}
	cfg := DefaultL4Config()
	cfg.PrefillWorkers = []string{"http://p1"}
	cfg.DecodeWorkers = []string{"http://d1", "http://d2"}

	r := NewL4Disagg(pool, cfg, nil)

	dec1, err := r.Select(context.Background(), "s1", strings.Repeat("alpha ", 64))
	if err != nil {
		t.Fatalf("Select 1 failed: %v", err)
	}
	if dec1.TargetWorker != "http://p1" {
		t.Fatalf("expected prefill worker http://p1, got %s", dec1.TargetWorker)
	}
	if dec1.DecodeWorker != "http://d1" && dec1.DecodeWorker != "http://d2" {
		t.Fatalf("expected decode worker in {d1,d2}, got %s", dec1.DecodeWorker)
	}

	// Second concurrent request should pick the other idle decode worker.
	dec2, err := r.Select(context.Background(), "s2", strings.Repeat("beta ", 64))
	if err != nil {
		t.Fatalf("Select 2 failed: %v", err)
	}
	if dec2.DecodeWorker == dec1.DecodeWorker {
		t.Fatalf("expected decode load balancing across d1 and d2, both got %s", dec2.DecodeWorker)
	}

	r.ReportPrefillDone(dec1.TargetWorker)
	r.ReportOutcome("s1", dec1.DecodeWorker, 10, 5, 0)
	r.ReportPrefillDone(dec2.TargetWorker)
	r.ReportOutcome("s2", dec2.DecodeWorker, 10, 5, 0)
}

func TestL4DisaggAutoHalfSplit(t *testing.T) {
	pool := staticPool{workers: []string{"http://w1", "http://w2"}}
	r := NewL4Disagg(pool, DefaultL4Config(), nil)

	dec, err := r.Select(context.Background(), "s1", "hello world")
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.TargetWorker != "http://w1" || dec.DecodeWorker != "http://w2" {
		t.Fatalf("expected auto half-split w1->w2, got %s->%s", dec.TargetWorker, dec.DecodeWorker)
	}
}
