package pd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/kvpool"
)

// ShmTransport hands off KV state between workers via a shared kvpool.Backend
// (such as llama-server /slots save/restore backed by /dev/shm/kv_slots).
type ShmTransport struct {
	backend kvpool.Backend
	shmDir  string
}

// NewShmTransport constructs a ShmTransport using backend and an optional shmDir for cleanup.
func NewShmTransport(backend kvpool.Backend, shmDir string) *ShmTransport {
	return &ShmTransport{
		backend: backend,
		shmDir:  shmDir,
	}
}

// Name identifies this transport in Prometheus metrics.
func (t *ShmTransport) Name() string {
	return "shm"
}

// TransferKV offloads the prompt's KV slot from srcWorker and stages it onto dstWorker.
func (t *ShmTransport) TransferKV(ctx context.Context, reqID, srcWorker, dstWorker string, meta KVMetadata) (TransferResult, error) {
	if t.backend == nil {
		return TransferResult{}, fmt.Errorf("shm transport: nil backend")
	}
	artifact := meta.Artifact
	if artifact == "" {
		artifact = fmt.Sprintf("pd_%s.bin", reqID)
	}

	t0 := time.Now()
	savedBytes, err := t.backend.Offload(ctx, srcWorker, artifact)
	if err != nil {
		return TransferResult{Artifact: artifact, Duration: time.Since(t0)}, fmt.Errorf("prefill offload: %w", err)
	}

	hydratedBytes, _, err := t.backend.Stage(ctx, dstWorker, artifact)
	if err != nil {
		t.CleanupArtifact(artifact)
		return TransferResult{Artifact: artifact, Duration: time.Since(t0)}, fmt.Errorf("decode stage: %w", err)
	}

	bytes := hydratedBytes
	if savedBytes > bytes {
		bytes = savedBytes
	}
	return TransferResult{
		Artifact: artifact,
		Bytes:    bytes,
		Duration: time.Since(t0),
	}, nil
}

// CleanupArtifact removes a transient staged KV file from shmDir when configured.
func (t *ShmTransport) CleanupArtifact(artifact string) {
	if t.shmDir == "" || artifact == "" {
		return
	}
	clean := filepath.Base(artifact)
	if clean == "." || clean == ".." {
		return
	}
	_ = os.Remove(filepath.Join(t.shmDir, clean))
}
