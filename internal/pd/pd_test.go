package pd

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type mockBackend struct {
	offloadBytes int64
	stageBytes   int64
	offloadErr   error
	stageErr     error
}

func (m *mockBackend) Name() string { return "mock" }

func (m *mockBackend) Offload(_ context.Context, _ string, _ string) (int64, error) {
	return m.offloadBytes, m.offloadErr
}

func (m *mockBackend) Stage(_ context.Context, _ string, _ string) (int64, time.Duration, error) {
	return m.stageBytes, 5 * time.Millisecond, m.stageErr
}

type mockTransport struct {
	delay time.Duration
	err   error
	calls atomic.Int32
}

func (m *mockTransport) Name() string { return "mock_tx" }

func (m *mockTransport) TransferKV(ctx context.Context, reqID, _, _ string, meta KVMetadata) (TransferResult, error) {
	m.calls.Add(1)
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return TransferResult{}, ctx.Err()
		}
	}
	if m.err != nil {
		return TransferResult{}, m.err
	}
	return TransferResult{
		Artifact: meta.Artifact,
		Bytes:    4096,
		Duration: 2 * time.Millisecond,
	}, nil
}

func TestLeaseManagerAcquireReleaseSweep(t *testing.T) {
	var cleaned []string
	lm := NewLeaseManager(func(artifact string) {
		cleaned = append(cleaned, artifact)
	})

	lm.Acquire("r1", "a1.bin", "d1", 100*time.Millisecond)
	lm.Acquire("r2", "a2.bin", "d1", 10*time.Millisecond)
	if lm.ActiveCount() != 2 {
		t.Fatalf("expected 2 active leases, got %d", lm.ActiveCount())
	}

	if _, ok := lm.Release("r1"); !ok {
		t.Fatalf("expected r1 release to succeed")
	}
	expired := lm.SweepExpired(time.Now().Add(20 * time.Millisecond))
	if len(expired) != 1 || expired[0].ReqID != "r2" {
		t.Fatalf("expected r2 to expire, got %+v", expired)
	}
	if lm.ActiveCount() != 0 {
		t.Fatalf("expected 0 active leases, got %d", lm.ActiveCount())
	}
	if len(cleaned) != 2 {
		t.Fatalf("expected 2 cleaned artifacts, got %v", cleaned)
	}
}

func TestShmTransportAndCleanup(t *testing.T) {
	dir := t.TempDir()
	artifact := "test_kv.bin"
	if err := os.WriteFile(filepath.Join(dir, artifact), []byte("kv"), 0o644); err != nil {
		t.Fatalf("write temp artifact: %v", err)
	}

	tx := NewShmTransport(&mockBackend{offloadBytes: 2048, stageBytes: 4096}, dir)
	res, err := tx.TransferKV(context.Background(), "req1", "http://p1", "http://d1", KVMetadata{Artifact: artifact})
	if err != nil {
		t.Fatalf("TransferKV failed: %v", err)
	}
	if res.Bytes != 4096 || res.Artifact != artifact {
		t.Fatalf("unexpected transfer result: %+v", res)
	}
	tx.CleanupArtifact(artifact)
	if _, err := os.Stat(filepath.Join(dir, artifact)); !os.IsNotExist(err) {
		t.Fatalf("expected artifact to be cleaned up")
	}
}

func TestCoordinatorTwoHopSuccess(t *testing.T) {
	var prefillMaxTokens float64
	var prefillStream bool
	prefillSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		prefillMaxTokens, _ = body["max_tokens"].(float64)
		prefillStream, _ = body["stream"].(bool)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"x"}}]}`))
	}))
	defer prefillSrv.Close()

	decodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	defer decodeSrv.Close()

	reg := prometheus.NewRegistry()
	col := metrics.NewCollector(reg, "l4")
	tx := &mockTransport{}
	coord := NewCoordinator(nil, tx, NewLeaseManager(nil), col, DefaultCoordinatorConfig())

	var prefillDoneCalled atomic.Bool
	rawBody := []byte(`{"model":"local","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hi"}]}`)
	resp, cleanup, err := coord.Execute(context.Background(), prefillSrv.URL, decodeSrv.URL, rawBody, "", func() {
		prefillDoneCalled.Store(true)
	})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	defer resp.Body.Close()
	defer cleanup()

	if prefillMaxTokens != 1 || prefillStream {
		t.Fatalf("expected prefill hop max_tokens=1 stream=false, got max_tokens=%v stream=%v", prefillMaxTokens, prefillStream)
	}
	if !prefillDoneCalled.Load() {
		t.Fatalf("expected onPrefillDone callback to be invoked")
	}
	if tx.calls.Load() != 1 {
		t.Fatalf("expected 1 KV transfer call, got %d", tx.calls.Load())
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	if len(bodyBytes) == 0 {
		t.Fatalf("expected decode response body")
	}
}

func TestCoordinatorTransferTimeoutFallback(t *testing.T) {
	prefillSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer prefillSrv.Close()

	decodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer decodeSrv.Close()

	reg := prometheus.NewRegistry()
	col := metrics.NewCollector(reg, "l4")
	tx := &mockTransport{delay: 100 * time.Millisecond}
	coord := NewCoordinator(nil, tx, NewLeaseManager(nil), col, CoordinatorConfig{
		HandoffTimeout: 20 * time.Millisecond,
		LeaseTTL:       time.Second,
	})

	rawBody := []byte(`{"model":"local","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`)
	resp, cleanup, err := coord.Execute(context.Background(), prefillSrv.URL, decodeSrv.URL, rawBody, "", nil)
	if err != nil {
		t.Fatalf("expected fallback to decode worker to succeed, got %v", err)
	}
	defer resp.Body.Close()
	defer cleanup()

	if count := readCounter(t, reg, "prefixspec_pd_fallback_total", "timeout"); count != 1 {
		t.Fatalf("expected timeout fallback count=1, got %v", count)
	}
}

func TestCoordinatorPrefillFailureFallback(t *testing.T) {
	prefillSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer prefillSrv.Close()

	decodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer decodeSrv.Close()

	reg := prometheus.NewRegistry()
	col := metrics.NewCollector(reg, "l4")
	tx := &mockTransport{}
	coord := NewCoordinator(nil, tx, NewLeaseManager(nil), col, DefaultCoordinatorConfig())

	rawBody := []byte(`{"model":"local","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`)
	resp, cleanup, err := coord.Execute(context.Background(), prefillSrv.URL, decodeSrv.URL, rawBody, "", nil)
	if err != nil {
		t.Fatalf("expected fallback on prefill failure to succeed, got %v", err)
	}
	defer resp.Body.Close()
	defer cleanup()

	if tx.calls.Load() != 0 {
		t.Fatalf("expected no KV transfer on prefill failure, got %d", tx.calls.Load())
	}
	if count := readCounter(t, reg, "prefixspec_pd_fallback_total", "peer_err"); count != 1 {
		t.Fatalf("expected peer_err fallback count=1, got %v", count)
	}
}

func readCounter(t *testing.T, reg *prometheus.Registry, name, reason string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "reason" && lp.GetValue() == reason {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

var _ = dto.MetricType_COUNTER
