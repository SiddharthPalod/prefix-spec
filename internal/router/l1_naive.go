package router

import (
	"context"
	"errors"
	"sync/atomic"
)

// ErrNoHealthyWorkers is returned when no backend workers are currently passing health checks.
var ErrNoHealthyWorkers = errors.New("no healthy workers available")

// WorkerProvider supplies the current list of healthy worker base URLs.
type WorkerProvider interface {
	HealthyWorkers() []string
}

// L1Naive implements stateless atomic round-robin routing across healthy workers.
type L1Naive struct {
	pool    WorkerProvider
	counter atomic.Uint64
}

// NewL1Naive creates a round-robin router backed by pool.
func NewL1Naive(pool WorkerProvider) *L1Naive {
	return &L1Naive{pool: pool}
}

// Select picks the next healthy worker in round-robin order.
func (r *L1Naive) Select(ctx context.Context, _ string, _ string) (RouteDecision, error) {
	if err := ctx.Err(); err != nil {
		return RouteDecision{}, err
	}
	workers := r.pool.HealthyWorkers()
	if len(workers) == 0 {
		return RouteDecision{}, ErrNoHealthyWorkers
	}
	idx := r.counter.Add(1) - 1
	target := workers[idx%uint64(len(workers))]
	return RouteDecision{
		TargetWorker: target,
	}, nil
}

// ReportOutcome is a no-op for the stateless L1 router.
func (r *L1Naive) ReportOutcome(_, _ string, _, _ float64, _ int) {}
