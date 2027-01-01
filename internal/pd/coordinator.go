package pd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
)

// CoordinatorConfig tunes two-hop prefill -> KV handoff -> decode execution.
type CoordinatorConfig struct {
	HandoffTimeout time.Duration
	LeaseTTL       time.Duration
}

// DefaultCoordinatorConfig returns conservative localhost/shm handoff defaults.
func DefaultCoordinatorConfig() CoordinatorConfig {
	return CoordinatorConfig{
		HandoffTimeout: 5 * time.Second,
		LeaseTTL:       30 * time.Second,
	}
}

// Coordinator orchestrates Hop 1 (Prefill max_tokens=1) -> KV Transfer -> Hop 2 (Decode SSE),
// failing over to direct recompute on the decode worker if prefill or KV transfer fails.
type Coordinator struct {
	client    *http.Client
	transport Transport
	leases    *LeaseManager
	metrics   *metrics.Collector
	cfg       CoordinatorConfig
	seq       atomic.Uint64
}

// NewCoordinator constructs a two-hop PD Coordinator.
func NewCoordinator(client *http.Client, transport Transport, leases *LeaseManager, collector *metrics.Collector, cfg CoordinatorConfig) *Coordinator {
	def := DefaultCoordinatorConfig()
	if cfg.HandoffTimeout <= 0 {
		cfg.HandoffTimeout = def.HandoffTimeout
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = def.LeaseTTL
	}
	if client == nil {
		client = &http.Client{Timeout: 120 * time.Second}
	}
	if leases == nil {
		leases = NewLeaseManager(nil)
	}
	return &Coordinator{
		client:    client,
		transport: transport,
		leases:    leases,
		metrics:   collector,
		cfg:       cfg,
	}
}

// Execute runs the two-hop PD pipeline and returns the open decode HTTP response along with
// a cleanup callback that releases the KV handoff lease after the stream completes.
func (c *Coordinator) Execute(
	ctx context.Context,
	prefillWorker string,
	decodeWorker string,
	rawBody []byte,
	authHeader string,
	onPrefillDone func(),
) (*http.Response, func(), error) {
	reqID := fmt.Sprintf("pd-%d-%d", time.Now().UnixNano(), c.seq.Add(1))
	noop := func() {}

	// Degenerate single-worker case: skip prefill/transfer and run directly on decodeWorker.
	if prefillWorker == "" || prefillWorker == decodeWorker || c.transport == nil {
		if onPrefillDone != nil {
			onPrefillDone()
		}
		resp, err := c.postCompletion(ctx, decodeWorker, rawBody, authHeader)
		return resp, noop, err
	}

	handoffSucceeded := false
	artifact := fmt.Sprintf("%s.bin", reqID)
	cleanup := noop

	// Hop 1: Prefill only (max_tokens=1, stream=false).
	prefillErr := c.runPrefillHop(ctx, prefillWorker, rawBody, authHeader)
	if onPrefillDone != nil {
		onPrefillDone()
	}

	if prefillErr != nil {
		c.recordFallback(classifyFallbackReason(ctx, prefillErr))
	} else {
		// Transfer / handoff step with hard timeout and lease protection.
		handoffCtx, cancel := context.WithTimeout(ctx, c.cfg.HandoffTimeout)
		c.leases.Acquire(reqID, artifact, decodeWorker, c.cfg.LeaseTTL)

		res, txErr := c.transport.TransferKV(handoffCtx, reqID, prefillWorker, decodeWorker, KVMetadata{
			Artifact: artifact,
		})
		cancel()

		if txErr != nil {
			c.recordFallback(classifyFallbackReason(handoffCtx, txErr))
			c.leases.Release(reqID)
		} else {
			handoffSucceeded = true
			if c.metrics != nil {
				c.metrics.ObservePDHandoff(c.transport.Name(), res.Duration.Seconds(), res.Bytes)
			}
			cleanup = func() {
				c.leases.Release(reqID)
			}
		}
	}

	// Sweep any expired leases opportunistically so orphaned artifacts don't accumulate.
	c.leases.SweepExpired(time.Now())

	// Hop 2: Decode (either with hydrated KV state or direct recompute fallback).
	resp, err := c.postCompletion(ctx, decodeWorker, rawBody, authHeader)
	if err != nil && handoffSucceeded {
		cleanup()
		cleanup = noop
	}
	return resp, cleanup, err
}

func (c *Coordinator) runPrefillHop(ctx context.Context, prefillWorker string, rawBody []byte, authHeader string) error {
	prefillBody, err := buildPrefillPayload(rawBody)
	if err != nil {
		return err
	}
	handoffCtx, cancel := context.WithTimeout(ctx, c.cfg.HandoffTimeout)
	defer cancel()

	resp, err := c.postCompletion(handoffCtx, prefillWorker, prefillBody, authHeader)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("prefill worker %s returned status %d", prefillWorker, resp.StatusCode)
	}
	return nil
}

func (c *Coordinator) postCompletion(ctx context.Context, workerURL string, body []byte, authHeader string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, workerURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	return c.client.Do(req)
}

func (c *Coordinator) recordFallback(reason string) {
	if c.metrics != nil {
		c.metrics.ObservePDFallback(reason)
	}
}

func buildPrefillPayload(rawBody []byte) ([]byte, error) {
	var obj map[string]any
	if err := json.Unmarshal(rawBody, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("invalid chat completion JSON")
	}
	obj["max_tokens"] = 1
	obj["stream"] = false
	delete(obj, "n_draft")
	return json.Marshal(obj)
}

func classifyFallbackReason(ctx context.Context, err error) string {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "oom") || strings.Contains(msg, "out of memory") || strings.Contains(msg, "memory") {
		return "oom"
	}
	return "peer_err"
}
