package kvpool

import (
	"sync"
	"time"
)

// PolicyConfig tunes Tier-2 KV-cache admission control, memory budget, and lease duration.
type PolicyConfig struct {
	MaxCPUBudgetBytes     int64
	MaxConcurrentHydrates int
	DefaultLease          time.Duration
}

// DefaultPolicyConfig returns conservative Colab-safe defaults (4 GB CPU pool, 2 concurrent hydrates).
func DefaultPolicyConfig() PolicyConfig {
	return PolicyConfig{
		MaxCPUBudgetBytes:     4 << 30,
		MaxConcurrentHydrates: 2,
		DefaultLease:          30 * time.Second,
	}
}

// AdmissionController enforces concurrency and memory-budget backpressure on Tier-2 KV operations.
type AdmissionController struct {
	mu             sync.Mutex
	cfg            PolicyConfig
	activeHydrates int
	usedBytes      int64
}

// NewAdmissionController constructs an AdmissionController with cfg defaults applied.
func NewAdmissionController(cfg PolicyConfig) *AdmissionController {
	def := DefaultPolicyConfig()
	if cfg.MaxCPUBudgetBytes <= 0 {
		cfg.MaxCPUBudgetBytes = def.MaxCPUBudgetBytes
	}
	if cfg.MaxConcurrentHydrates <= 0 {
		cfg.MaxConcurrentHydrates = def.MaxConcurrentHydrates
	}
	if cfg.DefaultLease <= 0 {
		cfg.DefaultLease = def.DefaultLease
	}
	return &AdmissionController{cfg: cfg}
}

// TryAcquireHydrate checks whether a Tier-2 hydration can proceed or must be dropped ("pressure" / "budget").
func (a *AdmissionController) TryAcquireHydrate(estimatedBytes int64) (bool, string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.activeHydrates >= a.cfg.MaxConcurrentHydrates {
		return false, "pressure"
	}
	if estimatedBytes > 0 && a.usedBytes+estimatedBytes > a.cfg.MaxCPUBudgetBytes {
		return false, "budget"
	}
	a.activeHydrates++
	return true, ""
}

// ReleaseHydrate decrements the in-flight hydration counter.
func (a *AdmissionController) ReleaseHydrate() {
	a.mu.Lock()
	if a.activeHydrates > 0 {
		a.activeHydrates--
	}
	a.mu.Unlock()
}

// TryReserveOffload reserves bytes in the Tier-2 CPU budget; returns false if full.
func (a *AdmissionController) TryReserveOffload(bytes int64) bool {
	if bytes <= 0 {
		return true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.usedBytes+bytes > a.cfg.MaxCPUBudgetBytes {
		return false
	}
	a.usedBytes += bytes
	return true
}

// Lease returns the configured pin duration for active session prefixes.
func (a *AdmissionController) Lease() time.Duration {
	return a.cfg.DefaultLease
}
