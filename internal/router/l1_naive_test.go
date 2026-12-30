package router

import (
	"context"
	"errors"
	"testing"
)

type stubWorkerProvider struct {
	workers []string
}

func (s stubWorkerProvider) HealthyWorkers() []string {
	return s.workers
}

func TestL1NaiveRoundRobin(t *testing.T) {
	r := NewL1Naive(stubWorkerProvider{workers: []string{"w1", "w2", "w3"}})
	ctx := context.Background()

	want := []string{"w1", "w2", "w3", "w1", "w2", "w3"}
	for i, w := range want {
		dec, err := r.Select(ctx, "sess-1", "hello")
		if err != nil {
			t.Fatalf("call %d: unexpected error: %v", i, err)
		}
		if dec.TargetWorker != w {
			t.Fatalf("call %d: got worker %q, want %q", i, dec.TargetWorker, w)
		}
		if dec.EnableSpec || dec.MatchedTokens != 0 || dec.DraftK != 0 {
			t.Fatalf("call %d: unexpected L1 decision fields: %+v", i, dec)
		}
	}
}

func TestL1NaiveNoHealthyWorkers(t *testing.T) {
	r := NewL1Naive(stubWorkerProvider{workers: nil})
	_, err := r.Select(context.Background(), "sess-1", "hello")
	if !errors.Is(err, ErrNoHealthyWorkers) {
		t.Fatalf("got err %v, want ErrNoHealthyWorkers", err)
	}
}

func TestL1NaiveCancelledContext(t *testing.T) {
	r := NewL1Naive(stubWorkerProvider{workers: []string{"w1"}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := r.Select(ctx, "sess-1", "hello")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got err %v, want context.Canceled", err)
	}
}
