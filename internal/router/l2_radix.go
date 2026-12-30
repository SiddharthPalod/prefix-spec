package router

import (
	"context"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/radix"
	"github.com/SiddharthPalod/prefix-spec/internal/spec"
)

// L2Config tunes prefix-vs-queue scoring and radix block hashing for L2 routing.
type L2Config struct {
	Beta       float64
	Lambda     float64
	BlockSize  int
	MaxNodes   int
	PrefixTTL  time.Duration
	QueueScale float64
	Spec       spec.Config
}

// DefaultL2Config returns balanced Phase 2 routing defaults.
func DefaultL2Config() L2Config {
	return L2Config{
		Beta:       1.0,
		Lambda:     0.5,
		BlockSize:  radix.DefaultBlockSize,
		MaxNodes:   8192,
		PrefixTTL:  10 * time.Minute,
		QueueScale: 4.0,
		Spec:       spec.DefaultConfig(),
	}
}

// L2Radix implements prefix-aware routing using a compressed radix tree,
// queue-depth scoring, and an adaptive speculative decoding gate.
type L2Radix struct {
	pool     WorkerProvider
	tree     *radix.Tree
	gate     *spec.Gate
	metrics  *metrics.Collector
	cfg      L2Config
	tracker  *inflightTracker
}

// NewL2Radix constructs an L2Radix router. collector may be nil in unit tests.
func NewL2Radix(pool WorkerProvider, cfg L2Config, collector *metrics.Collector) *L2Radix {
	def := DefaultL2Config()
	if cfg.Beta < 0 {
		cfg.Beta = def.Beta
	}
	if cfg.Lambda < 0 {
		cfg.Lambda = def.Lambda
	}
	if cfg.BlockSize <= 0 {
		cfg.BlockSize = def.BlockSize
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = def.MaxNodes
	}
	if cfg.PrefixTTL <= 0 {
		cfg.PrefixTTL = def.PrefixTTL
	}
	if cfg.QueueScale <= 0 {
		cfg.QueueScale = def.QueueScale
	}

	return &L2Radix{
		pool:    pool,
		tree:    radix.NewTree(cfg.MaxNodes, cfg.PrefixTTL),
		gate:    spec.NewGate(cfg.Spec),
		metrics: collector,
		cfg:     cfg,
		tracker: newInflightTracker(cfg.QueueScale),
	}
}

// Select scores healthy workers by longest warm prefix match minus normalized queue depth,
// evaluates the speculative decoding gate, and records prefix affinity for the chosen worker.
func (r *L2Radix) Select(ctx context.Context, sessionID string, prompt string) (RouteDecision, error) {
	if err := ctx.Err(); err != nil {
		return RouteDecision{}, err
	}

	workers := r.pool.HealthyWorkers()
	if len(workers) == 0 {
		return RouteDecision{}, ErrNoHealthyWorkers
	}

	t0 := time.Now()
	hashes := radix.HashBlocks(prompt, r.cfg.BlockSize)
	totalBlocks := len(hashes)
	matchedByWorker := r.tree.Match(hashes)

	bestWorker, queueDepth := r.tracker.pickBest(workers, func(w string, normQueue float64) float64 {
		hitRatio := 0.0
		if totalBlocks > 0 {
			hitRatio = float64(matchedByWorker[w]) / float64(totalBlocks)
		}
		return r.cfg.Beta*hitRatio - r.cfg.Lambda*normQueue
	})
	bestMatched := matchedByWorker[bestWorker]

	r.tree.Insert(hashes, bestWorker)

	hitRatio := 0.0
	if totalBlocks > 0 {
		hitRatio = float64(bestMatched) / float64(totalBlocks)
	}
	specDec := r.gate.Evaluate(sessionID, queueDepth)

	if r.metrics != nil {
		r.metrics.ObserveL2Route(bestWorker, hitRatio, time.Since(t0).Seconds())
		r.metrics.ObserveSpecGate(sessionBucket(sessionID), specDec.Alpha, !specDec.EnableSpec, specDec.Reason)
	}

	return RouteDecision{
		TargetWorker:  bestWorker,
		MatchedTokens: bestMatched * r.cfg.BlockSize,
		EnableSpec:    specDec.EnableSpec,
		DraftK:        specDec.DraftK,
	}, nil
}

// ReportOutcome releases the inflight slot tracked for workerID.
func (r *L2Radix) ReportOutcome(_ string, workerID string, _ float64, _ float64, _ int) {
	r.tracker.release(workerID)
}

// RecordSpecOutcome feeds observed speculative draft acceptance into the adaptive gate.
func (r *L2Radix) RecordSpecOutcome(sessionID string, accepted, drafted int) {
	r.gate.Record(sessionID, accepted, drafted)
}

func sessionBucket(sessionID string) string {
	if sessionID == "" {
		return "anonymous"
	}
	return "session"
}
