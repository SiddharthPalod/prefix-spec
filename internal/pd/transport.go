package pd

import (
	"context"
	"time"
)

// KVMetadata describes the KV state to hand off from a prefill worker to a decode worker.
type KVMetadata struct {
	PrefixHash uint64
	Artifact   string
	Prompt     string
}

// TransferResult reports the outcome of a KV handoff operation.
type TransferResult struct {
	Artifact string
	Bytes    int64
	Duration time.Duration
}

// Transport abstracts KV-cache handoff between disaggregated prefill and decode workers.
type Transport interface {
	Name() string
	TransferKV(ctx context.Context, reqID, srcWorker, dstWorker string, meta KVMetadata) (TransferResult, error)
}
