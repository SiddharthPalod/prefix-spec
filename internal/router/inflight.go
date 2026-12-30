package router

import (
	"math"
	"sync"
	"sync/atomic"
)

// inflightTracker provides thread-safe per-worker inflight counts and round-robin
// tie-breaking across scored routing candidates.
type inflightTracker struct {
	rrOffset   atomic.Uint64
	queueScale float64

	mu       sync.Mutex
	inflight map[string]int
}

func newInflightTracker(queueScale float64) *inflightTracker {
	if queueScale <= 0 {
		queueScale = 4.0
	}
	return &inflightTracker{
		queueScale: queueScale,
		inflight:   make(map[string]int),
	}
}

// pickBest evaluates scoreFn(worker, normQueue) across workers with round-robin tie-breaking,
// increments inflight for the winner, and returns (winner, preSelectQueueDepth).
func (t *inflightTracker) pickBest(workers []string, scoreFn func(worker string, normQueue float64) float64) (string, int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	start := int(t.rrOffset.Add(1)-1) % len(workers)
	bestWorker := workers[start]
	bestScore := math.Inf(-1)

	for i := 0; i < len(workers); i++ {
		w := workers[(start+i)%len(workers)]
		normQueue := math.Min(1.0, float64(t.inflight[w])/t.queueScale)
		score := scoreFn(w, normQueue)
		if score > bestScore {
			bestScore = score
			bestWorker = w
		}
	}

	depth := t.inflight[bestWorker]
	t.inflight[bestWorker] = depth + 1
	return bestWorker, depth
}

func (t *inflightTracker) release(workerID string) {
	if workerID == "" {
		return
	}
	t.mu.Lock()
	if t.inflight[workerID] > 0 {
		t.inflight[workerID]--
	}
	t.mu.Unlock()
}
