package router

import (
	"context"
	"sync"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/radix"
	"github.com/SiddharthPalod/prefix-spec/internal/spec"
)

// L4Config tunes disaggregated prefill/decode pool selection and radix scoring.
type L4Config struct {
	Beta           float64
	Lambda         float64
	BlockSize      int
	MaxNodes       int
	PrefixTTL      time.Duration
	QueueScale     float64
	DecodeCapacity int
	PrefillWorkers []string
	DecodeWorkers  []string
	Spec           spec.Config
}

// DefaultL4Config returns Phase 4 disaggregated PD routing defaults.
func DefaultL4Config() L4Config {
	return L4Config{
		Beta:           1.0,
		Lambda:         0.5,
		BlockSize:      radix.DefaultBlockSize,
		MaxNodes:       8192,
		PrefixTTL:      10 * time.Minute,
		QueueScale:     4.0,
		DecodeCapacity: 2,
		Spec:           spec.DefaultConfig(),
	}
}

// L4Disagg selects a prefill worker (prefix affinity + prefill queue) and a
// separate decode worker (decode slot utilization) for two-hop PD execution.
type L4Disagg struct {
	pool           WorkerProvider
	tree           *radix.Tree
	gate           *spec.Gate
	metrics        *metrics.Collector
	cfg            L4Config
	prefillTracker *inflightTracker
	decodeTracker  *inflightTracker

	prefillSet map[string]bool
	decodeSet  map[string]bool

	mu           sync.Mutex
	decodeActive map[string]int
}

// NewL4Disagg constructs an L4Disagg router. collector may be nil in unit tests.
func NewL4Disagg(pool WorkerProvider, cfg L4Config, collector *metrics.Collector) *L4Disagg {
	def := DefaultL4Config()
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
	if cfg.DecodeCapacity <= 0 {
		cfg.DecodeCapacity = def.DecodeCapacity
	}

	return &L4Disagg{
		pool:           pool,
		tree:           radix.NewTree(cfg.MaxNodes, cfg.PrefixTTL),
		gate:           spec.NewGate(cfg.Spec),
		metrics:        collector,
		cfg:            cfg,
		prefillTracker: newInflightTracker(cfg.QueueScale),
		decodeTracker:  newInflightTracker(float64(cfg.DecodeCapacity)),
		prefillSet:     toWorkerSet(cfg.PrefillWorkers),
		decodeSet:      toWorkerSet(cfg.DecodeWorkers),
		decodeActive:   make(map[string]int),
	}
}

// Select chooses a prefill worker (TargetWorker) and a decode worker (DecodeWorker).
func (r *L4Disagg) Select(ctx context.Context, sessionID string, prompt string) (RouteDecision, error) {
	if err := ctx.Err(); err != nil {
		return RouteDecision{}, err
	}

	healthy := r.pool.HealthyWorkers()
	if len(healthy) == 0 {
		return RouteDecision{}, ErrNoHealthyWorkers
	}

	prefillCandidates, decodeCandidates := r.partitionPools(healthy)

	t0 := time.Now()
	hashes := radix.HashBlocks(prompt, r.cfg.BlockSize)
	totalBlocks := len(hashes)
	matchedByWorker := r.tree.Match(hashes)

	prefillWorker, _ := r.prefillTracker.pickBest(prefillCandidates, func(w string, normQueue float64) float64 {
		hitRatio := 0.0
		if totalBlocks > 0 {
			hitRatio = float64(matchedByWorker[w]) / float64(totalBlocks)
		}
		return r.cfg.Beta*hitRatio - r.cfg.Lambda*normQueue
	})
	bestMatched := matchedByWorker[prefillWorker]
	r.tree.Insert(hashes, prefillWorker)

	decodeWorker, decodeDepth := r.decodeTracker.pickBest(decodeCandidates, func(_ string, normQueue float64) float64 {
		return -normQueue
	})
	r.updateDecodeUtil(decodeWorker, +1)

	hitRatio := 0.0
	if totalBlocks > 0 {
		hitRatio = float64(bestMatched) / float64(totalBlocks)
	}
	specDec := r.gate.Evaluate(sessionID, decodeDepth)

	if r.metrics != nil {
		r.metrics.ObserveL2Route(prefillWorker, hitRatio, time.Since(t0).Seconds())
		r.metrics.ObserveSpecGate(sessionBucket(sessionID), specDec.Alpha, !specDec.EnableSpec, specDec.Reason)
	}

	return RouteDecision{
		TargetWorker:  prefillWorker,
		DecodeWorker:  decodeWorker,
		MatchedTokens: bestMatched * r.cfg.BlockSize,
		EnableSpec:    specDec.EnableSpec,
		DraftK:        specDec.DraftK,
	}, nil
}

// ReportPrefillDone releases the prefill worker's inflight slot as soon as Hop 1 finishes.
func (r *L4Disagg) ReportPrefillDone(prefillWorker string) {
	r.prefillTracker.release(prefillWorker)
}

// ReportOutcome releases the decode worker's inflight slot when the SSE stream finishes.
func (r *L4Disagg) ReportOutcome(_ string, workerID string, _ float64, _ float64, _ int) {
	r.decodeTracker.release(workerID)
	r.updateDecodeUtil(workerID, -1)
}

// RecordSpecOutcome forwards per-stream draft acceptance stats to the adaptive gate.
func (r *L4Disagg) RecordSpecOutcome(sessionID string, accepted, drafted int) {
	r.gate.Record(sessionID, accepted, drafted)
}

func (r *L4Disagg) partitionPools(healthy []string) (prefill []string, decode []string) {
	if len(r.prefillSet) > 0 {
		for _, w := range healthy {
			if r.prefillSet[w] {
				prefill = append(prefill, w)
			}
		}
	}
	if len(r.decodeSet) > 0 {
		for _, w := range healthy {
			if r.decodeSet[w] {
				decode = append(decode, w)
			}
		}
	}

	if len(prefill) == 0 && len(decode) == 0 {
		if len(healthy) == 1 {
			return healthy, healthy
		}
		mid := len(healthy) / 2
		return healthy[:mid], healthy[mid:]
	}
	if len(prefill) == 0 {
		prefill = healthy
	}
	if len(decode) == 0 {
		decode = healthy
	}
	return prefill, decode
}

func (r *L4Disagg) updateDecodeUtil(worker string, delta int) {
	if worker == "" || r.metrics == nil {
		return
	}
	r.mu.Lock()
	next := r.decodeActive[worker] + delta
	if next < 0 {
		next = 0
	}
	r.decodeActive[worker] = next
	r.mu.Unlock()

	util := float64(next) / float64(r.cfg.DecodeCapacity)
	if util > 1.0 {
		util = 1.0
	}
	r.metrics.SetDecodePoolUtilization(worker, util)
}

func toWorkerSet(urls []string) map[string]bool {
	if len(urls) == 0 {
		return nil
	}
	set := make(map[string]bool, len(urls))
	for _, u := range urls {
		set[u] = true
	}
	return set
}
