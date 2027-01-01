package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Collector encapsulates all Prometheus metrics emitted by prefix-spec.
type Collector struct {
	mode string

	ttft         *prometheus.HistogramVec
	tpot         *prometheus.HistogramVec
	requests     *prometheus.CounterVec
	inflight     *prometheus.GaugeVec
	outputTokens *prometheus.CounterVec

	// Phase 2 metrics
	prefixHitRatio *prometheus.HistogramVec
	radixLookup    *prometheus.HistogramVec
	specAcceptance *prometheus.HistogramVec
	specGateBypass *prometheus.CounterVec

	// Phase 3 metrics
	kvTierHits       *prometheus.CounterVec
	kvHydrateSeconds *prometheus.HistogramVec
	kvOffloadBytes   *prometheus.CounterVec
	kvAdmissionDrops *prometheus.CounterVec

	// Phase 4 metrics
	pdHandoffSeconds       *prometheus.HistogramVec
	pdKVBytesTransferred   *prometheus.CounterVec
	pdFallbackTotal        *prometheus.CounterVec
	decodePoolUtilization  *prometheus.GaugeVec
}

// NewCollector registers prefix-spec metrics with reg and tags all observations with mode.
func NewCollector(reg prometheus.Registerer, mode string) *Collector {
	c := &Collector{
		mode: mode,
		ttft: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_ttft_seconds",
			Help:    "Time to first non-empty token chunk in seconds.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10},
		}, []string{"mode", "worker"}),
		tpot: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_tpot_seconds",
			Help:    "Time per output token in seconds.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.2, 0.5},
		}, []string{"mode", "worker"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_requests_total",
			Help: "Total proxied chat completion requests by status.",
		}, []string{"mode", "worker", "status"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prefixspec_inflight_requests",
			Help: "Currently active SSE streams per worker.",
		}, []string{"mode", "worker"}),
		outputTokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_output_tokens_total",
			Help: "Total generated output token chunks per worker.",
		}, []string{"mode", "worker"}),
		prefixHitRatio: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_prefix_hit_ratio",
			Help:    "Matched prefix tokens / total prompt tokens per routed request.",
			Buckets: []float64{0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0},
		}, []string{"mode", "worker"}),
		radixLookup: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_radix_lookup_seconds",
			Help:    "Time spent looking up prefix affinity and scoring workers.",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.05},
		}, []string{"mode"}),
		specAcceptance: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_spec_acceptance_ratio",
			Help:    "Rolling speculative decoding acceptance rate (alpha) observed by the gate.",
			Buckets: []float64{0.1, 0.25, 0.45, 0.55, 0.7, 0.85, 1.0},
		}, []string{"mode", "session_bucket"}),
		specGateBypass: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_spec_gate_bypass_total",
			Help: "Count of speculative decoding gate bypasses by reason.",
		}, []string{"mode", "reason"}),
		kvTierHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_kv_tier_hits_total",
			Help: "Prefix cache hits by tier (gpu_slot, cpu_pool, miss).",
		}, []string{"mode", "tier"}),
		kvHydrateSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_kv_hydrate_seconds",
			Help:    "Time spent hydrating Tier-2 KV blocks before first token.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0},
		}, []string{"mode", "tier"}),
		kvOffloadBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_kv_offload_bytes",
			Help: "Total KV-cache bytes offloaded to Tier-2 storage.",
		}, []string{"mode", "backend"}),
		kvAdmissionDrops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_kv_admission_drops_total",
			Help: "Tier-2 KV hydration drops by backpressure reason.",
		}, []string{"mode", "reason"}),
		pdHandoffSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prefixspec_pd_handoff_seconds",
			Help:    "Time between prefill completion and decode start in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		}, []string{"mode", "transport"}),
		pdKVBytesTransferred: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_pd_kv_bytes_transferred",
			Help: "Volume of KV state moved per request in bytes.",
		}, []string{"mode", "transport"}),
		pdFallbackTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prefixspec_pd_fallback_total",
			Help: "Recomputes triggered on decode worker when PD handoff fails.",
		}, []string{"mode", "reason"}),
		decodePoolUtilization: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prefixspec_decode_pool_utilization",
			Help: "Active decode slots vs. capacity per decode worker.",
		}, []string{"worker"}),
	}

	reg.MustRegister(
		c.ttft,
		c.tpot,
		c.requests,
		c.inflight,
		c.outputTokens,
		c.prefixHitRatio,
		c.radixLookup,
		c.specAcceptance,
		c.specGateBypass,
		c.kvTierHits,
		c.kvHydrateSeconds,
		c.kvOffloadBytes,
		c.kvAdmissionDrops,
		c.pdHandoffSeconds,
		c.pdKVBytesTransferred,
		c.pdFallbackTotal,
		c.decodePoolUtilization,
	)
	return c
}

// IncInflight increments the active stream count for worker.
func (c *Collector) IncInflight(worker string) {
	c.inflight.WithLabelValues(c.mode, worker).Inc()
}

// DecInflight decrements the active stream count for worker.
func (c *Collector) DecInflight(worker string) {
	c.inflight.WithLabelValues(c.mode, worker).Dec()
}

// ObserveStream records completion metrics for a finished or cancelled SSE stream.
func (c *Collector) ObserveStream(worker, status string, ttftSec, tpotSec float64, outputTokens int) {
	c.requests.WithLabelValues(c.mode, worker, status).Inc()
	if ttftSec > 0 {
		c.ttft.WithLabelValues(c.mode, worker).Observe(ttftSec)
	}
	if tpotSec > 0 {
		c.tpot.WithLabelValues(c.mode, worker).Observe(tpotSec)
	}
	if outputTokens > 0 {
		c.outputTokens.WithLabelValues(c.mode, worker).Add(float64(outputTokens))
	}
}

// ObserveL2Route records prefix hit ratio and radix lookup latency for an L2 routing decision.
func (c *Collector) ObserveL2Route(worker string, hitRatio float64, lookupSec float64) {
	if c == nil {
		return
	}
	c.prefixHitRatio.WithLabelValues(c.mode, worker).Observe(hitRatio)
	c.radixLookup.WithLabelValues(c.mode).Observe(lookupSec)
}

// ObserveSpecGate records the gate's rolling alpha and any bypass reason.
func (c *Collector) ObserveSpecGate(sessionBucket string, alpha float64, bypassed bool, reason string) {
	if c == nil {
		return
	}
	if sessionBucket == "" {
		sessionBucket = "default"
	}
	c.specAcceptance.WithLabelValues(c.mode, sessionBucket).Observe(alpha)
	if bypassed && reason != "" {
		c.specGateBypass.WithLabelValues(c.mode, reason).Inc()
	}
}

// ObserveKVTierHit increments the KV tier hit counter (gpu_slot, cpu_pool, miss).
func (c *Collector) ObserveKVTierHit(tier string) {
	if c == nil || tier == "" {
		return
	}
	c.kvTierHits.WithLabelValues(c.mode, tier).Inc()
}

// ObserveKVHydrate records Tier-2 KV hydration duration in seconds.
func (c *Collector) ObserveKVHydrate(tier string, seconds float64) {
	if c == nil || seconds < 0 {
		return
	}
	c.kvHydrateSeconds.WithLabelValues(c.mode, tier).Observe(seconds)
}

// ObserveKVOffload records bytes offloaded to a Tier-2 backend.
func (c *Collector) ObserveKVOffload(backend string, bytes int64) {
	if c == nil || bytes <= 0 {
		return
	}
	c.kvOffloadBytes.WithLabelValues(c.mode, backend).Add(float64(bytes))
}

// ObserveKVAdmissionDrop increments the backpressure drop counter ("pressure" / "budget").
func (c *Collector) ObserveKVAdmissionDrop(reason string) {
	if c == nil || reason == "" {
		return
	}
	c.kvAdmissionDrops.WithLabelValues(c.mode, reason).Inc()
}

// ObservePDHandoff records KV transfer duration and bytes for a Phase 4 handoff.
func (c *Collector) ObservePDHandoff(transport string, seconds float64, bytes int64) {
	if c == nil {
		return
	}
	if transport == "" {
		transport = "unknown"
	}
	if seconds >= 0 {
		c.pdHandoffSeconds.WithLabelValues(c.mode, transport).Observe(seconds)
	}
	if bytes > 0 {
		c.pdKVBytesTransferred.WithLabelValues(c.mode, transport).Add(float64(bytes))
	}
}

// ObservePDFallback increments the Phase 4 fallback counter ("timeout", "oom", "peer_err").
func (c *Collector) ObservePDFallback(reason string) {
	if c == nil || reason == "" {
		return
	}
	c.pdFallbackTotal.WithLabelValues(c.mode, reason).Inc()
}

// SetDecodePoolUtilization sets active decode slot utilization ratio [0..1] for worker.
func (c *Collector) SetDecodePoolUtilization(worker string, ratio float64) {
	if c == nil || worker == "" {
		return
	}
	c.decodePoolUtilization.WithLabelValues(worker).Set(ratio)
}
