package kvpool

import (
	"context"
	"time"
)

// Tier identifies where a cached KV prefix currently resides.
type Tier string

const (
	TierHotGPU Tier = "gpu_slot"
	TierCPU    Tier = "cpu_pool"
	TierMiss   Tier = "miss"
)

// Backend abstracts Tier-2 KV-cache staging and offloading (e.g. llama-server /slots or LMCache).
type Backend interface {
	Name() string
	Stage(ctx context.Context, workerURL string, artifact string) (hydratedBytes int64, duration time.Duration, err error)
	Offload(ctx context.Context, workerURL string, artifact string) (savedBytes int64, err error)
}
