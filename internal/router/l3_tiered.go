package router

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/kvpool"
	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/radix"
	"github.com/SiddharthPalod/prefix-spec/internal/spec"
)

// L3Config tunes tiered KV-cache scoring, hydration penalty, and admission caps.
type L3Config struct {
	Beta1      float64
	Beta2      float64
	Lambda     float64
	Gamma      float64
	BlockSize  int
	MaxNodes   int
	PrefixTTL  time.Duration
	QueueScale float64
	Policy     kvpool.PolicyConfig
	Spec       spec.Config
}

// DefaultL3Config returns Phase 3 tiered-KV defaults.
func DefaultL3Config() L3Config {
	return L3Config{
		Beta1:      1.0,
		Beta2:      0.7,
		Lambda:     0.5,
		Gamma:      0.3,
		BlockSize:  radix.DefaultBlockSize,
		MaxNodes:   8192,
		PrefixTTL:  10 * time.Minute,
		QueueScale: 4.0,
		Policy:     kvpool.DefaultPolicyConfig(),
		Spec:       spec.DefaultConfig(),
	}
}

// L3Tiered implements tier-aware routing across Tier-1 hot GPU slots, Tier-2 CPU/shared
// KV storage, and cold recompute fallback with admission control.
type L3Tiered struct {
	pool      WorkerProvider
	tree      *radix.Tree
	index     *kvpool.Index
	admission *kvpool.AdmissionController
	backend   kvpool.Backend
	gate      *spec.Gate
	metrics   *metrics.Collector
	cfg       L3Config
	tracker   *inflightTracker

	mu          sync.Mutex
	lastSession map[string]uint64
}

// NewL3Tiered constructs an L3Tiered router. backend and collector may be nil in unit tests.
func NewL3Tiered(pool WorkerProvider, cfg L3Config, backend kvpool.Backend, collector *metrics.Collector) *L3Tiered {
	def := DefaultL3Config()
	if cfg.Beta1 < 0 {
		cfg.Beta1 = def.Beta1
	}
	if cfg.Beta2 < 0 {
		cfg.Beta2 = def.Beta2
	}
	if cfg.Lambda < 0 {
		cfg.Lambda = def.Lambda
	}
	if cfg.Gamma < 0 {
		cfg.Gamma = def.Gamma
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

	return &L3Tiered{
		pool:        pool,
		tree:        radix.NewTree(cfg.MaxNodes, cfg.PrefixTTL),
		index:       kvpool.NewIndex(cfg.MaxNodes, 30*time.Minute),
		admission:   kvpool.NewAdmissionController(cfg.Policy),
		backend:     backend,
		gate:        spec.NewGate(cfg.Spec),
		metrics:     collector,
		cfg:         cfg,
		tracker:     newInflightTracker(cfg.QueueScale),
		lastSession: make(map[string]uint64),
	}
}

// Select scores workers across Tier-1 (hot GPU/slot) and Tier-2 (CPU/shared pool),
// hydrating Tier-2 hits onto the chosen worker when admitted.
func (r *L3Tiered) Select(ctx context.Context, sessionID string, prompt string) (RouteDecision, error) {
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
	poolEntry, poolMatched := r.index.Lookup(hashes)

	tier2Ratio := 0.0
	if totalBlocks > 0 && poolMatched > 0 && poolEntry.Tier == kvpool.TierCPU {
		tier2Ratio = float64(poolMatched) / float64(totalBlocks)
	}

	bestWorker, queueDepth := r.tracker.pickBest(workers, func(w string, normQueue float64) float64 {
		hotRatio := 0.0
		if totalBlocks > 0 {
			hotRatio = float64(matchedByWorker[w]) / float64(totalBlocks)
		}
		hydratePenalty := 0.0
		if hotRatio == 0 && tier2Ratio > 0 {
			hydratePenalty = r.cfg.Gamma
		}
		return r.cfg.Beta1*hotRatio + r.cfg.Beta2*tier2Ratio - r.cfg.Lambda*normQueue - hydratePenalty
	})

	hotMatched := matchedByWorker[bestWorker]
	matchedBlocks := hotMatched
	tier := kvpool.TierMiss
	if hotMatched > 0 {
		tier = kvpool.TierHotGPU
	} else if poolMatched > 0 && poolEntry.Tier == kvpool.TierCPU {
		tier = kvpool.TierCPU
		matchedBlocks = poolMatched
		r.tryHydrate(ctx, bestWorker, poolEntry)
	}

	if totalBlocks > 0 {
		topHash := hashes[totalBlocks-1]
		r.tree.Insert(hashes, bestWorker)
		r.index.Upsert(topHash, kvpool.TierHotGPU, bestWorker, fmt.Sprintf("kv_%x.bin", topHash), 0, r.admission.Lease())
		if sessionID != "" {
			r.mu.Lock()
			r.lastSession[sessionID] = topHash
			r.mu.Unlock()
		}
	}

	hitRatio := 0.0
	if totalBlocks > 0 {
		hitRatio = float64(matchedBlocks) / float64(totalBlocks)
	}
	specDec := r.gate.Evaluate(sessionID, queueDepth)

	if r.metrics != nil {
		r.metrics.ObserveKVTierHit(string(tier))
		r.metrics.ObserveL2Route(bestWorker, hitRatio, time.Since(t0).Seconds())
		r.metrics.ObserveSpecGate(sessionBucket(sessionID), specDec.Alpha, !specDec.EnableSpec, specDec.Reason)
	}

	return RouteDecision{
		TargetWorker:  bestWorker,
		MatchedTokens: matchedBlocks * r.cfg.BlockSize,
		EnableSpec:    specDec.EnableSpec,
		DraftK:        specDec.DraftK,
	}, nil
}

func (r *L3Tiered) tryHydrate(ctx context.Context, workerURL string, entry kvpool.Entry) {
	if r.backend == nil {
		return
	}
	admitted, reason := r.admission.TryAcquireHydrate(entry.SizeBytes)
	if !admitted {
		if r.metrics != nil {
			r.metrics.ObserveKVAdmissionDrop(reason)
		}
		return
	}
	defer r.admission.ReleaseHydrate()

	hydratedBytes, dur, err := r.backend.Stage(ctx, workerURL, entry.ArtifactName)
	if err != nil {
		return
	}
	r.index.Upsert(entry.PrefixHash, kvpool.TierHotGPU, workerURL, entry.ArtifactName, hydratedBytes, r.admission.Lease())
	if r.metrics != nil {
		r.metrics.ObserveKVHydrate(string(kvpool.TierCPU), dur.Seconds())
	}
}

// ReportOutcome releases the inflight slot and triggers best-effort Tier-2 offload for the session prefix.
func (r *L3Tiered) ReportOutcome(sessionID string, workerID string, _ float64, _ float64, _ int) {
	r.tracker.release(workerID)
	if r.backend == nil || sessionID == "" || workerID == "" {
		return
	}

	r.mu.Lock()
	topHash, ok := r.lastSession[sessionID]
	r.mu.Unlock()
	if !ok || topHash == 0 {
		return
	}

	artifact := fmt.Sprintf("kv_%x.bin", topHash)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		savedBytes, err := r.backend.Offload(ctx, workerID, artifact)
		if err != nil || savedBytes <= 0 {
			return
		}
		if r.admission.TryReserveOffload(savedBytes) {
			r.index.Upsert(topHash, kvpool.TierCPU, "", artifact, savedBytes, r.admission.Lease())
			if r.metrics != nil {
				r.metrics.ObserveKVOffload(r.backend.Name(), savedBytes)
			}
		} else if r.metrics != nil {
			r.metrics.ObserveKVAdmissionDrop("budget")
		}
	}()
}

// DemoteWorker marks a failed/restarted worker's hot GPU prefixes as Tier-2 CPU-backed
// so subsequent turns can hydrate onto healthy workers.
func (r *L3Tiered) DemoteWorker(workerID string) {
	r.tree.RemoveWorker(workerID)
	r.index.DemoteWorker(workerID)
}
