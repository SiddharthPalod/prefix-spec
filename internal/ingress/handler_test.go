package ingress

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/router"
	"github.com/SiddharthPalod/prefix-spec/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func newMockSSEWorker(t *testing.T, id string, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		tokens := []string{"Hello", " from", " " + id}
		for _, tok := range tokens {
			time.Sleep(5 * time.Millisecond)
			_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", tok)
			flusher.Flush()
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
}

func TestHandlerStreamingAndMetrics(t *testing.T) {
	var hits1, hits2 atomic.Int64
	w1 := newMockSSEWorker(t, "w1", &hits1)
	defer w1.Close()
	w2 := newMockSSEWorker(t, "w2", &hits2)
	defer w2.Close()

	pool := worker.NewPool([]string{w1.URL, w2.URL}, time.Second)
	pool.CheckOnce(context.Background())

	reg := prometheus.NewRegistry()
	collector := metrics.NewCollector(reg, "l1")
	r := router.NewL1Naive(pool)
	h := NewHandler(r, pool, collector, 10*time.Second)

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	proxySrv := httptest.NewServer(mux)
	defer proxySrv.Close()

	payload := []byte(`{"model":"local","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	for i := 0; i < 4; i++ {
		resp, err := http.Post(proxySrv.URL+"/v1/chat/completions", "application/json", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("request %d failed: %v", i, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d status=%d body=%s", i, resp.StatusCode, string(body))
		}
		if !strings.Contains(string(body), "data: [DONE]") {
			t.Fatalf("request %d missing [DONE] marker: %s", i, string(body))
		}
	}

	if hits1.Load() != 2 || hits2.Load() != 2 {
		t.Fatalf("expected 2 hits each, got w1=%d w2=%d", hits1.Load(), hits2.Load())
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	assertMetricValue(t, mfs, "prefixspec_inflight_requests", 0)
	assertMetricSum(t, mfs, "prefixspec_output_tokens_total", 12)
}

func TestHandlerClientCancellationPropagates(t *testing.T) {
	upstreamCancelled := make(chan struct{}, 1)
	slowWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n"))
		flusher.Flush()

		select {
		case <-r.Context().Done():
			upstreamCancelled <- struct{}{}
		case <-time.After(2 * time.Second):
		}
	}))
	defer slowWorker.Close()

	pool := worker.NewPool([]string{slowWorker.URL}, time.Second)
	reg := prometheus.NewRegistry()
	collector := metrics.NewCollector(reg, "l1")
	h := NewHandler(router.NewL1Naive(pool), pool, collector, 10*time.Second)

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	proxySrv := httptest.NewServer(mux)
	defer proxySrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}

	buf := make([]byte, 256)
	_, _ = resp.Body.Read(buf)
	cancel()
	resp.Body.Close()

	select {
	case <-upstreamCancelled:
	case <-time.After(time.Second):
		t.Fatal("expected upstream worker request to be cancelled when client disconnected")
	}

	time.Sleep(30 * time.Millisecond)
	mfs, _ := reg.Gather()
	assertMetricValue(t, mfs, "prefixspec_inflight_requests", 0)
}

type trackingRouter struct {
	worker  string
	selects atomic.Int64
	reports atomic.Int64
}

func (tr *trackingRouter) Select(_ context.Context, _, _ string) (router.RouteDecision, error) {
	tr.selects.Add(1)
	return router.RouteDecision{TargetWorker: tr.worker}, nil
}

func (tr *trackingRouter) ReportOutcome(_, _ string, _, _ float64, _ int) {
	tr.reports.Add(1)
}

type specTrackingRouter struct {
	trackingRouter
	draftK   int
	accepted atomic.Int64
	drafted  atomic.Int64
}

func (sr *specTrackingRouter) Select(_ context.Context, _, _ string) (router.RouteDecision, error) {
	sr.selects.Add(1)
	return router.RouteDecision{TargetWorker: sr.worker, EnableSpec: true, DraftK: sr.draftK}, nil
}

func (sr *specTrackingRouter) RecordSpecOutcome(_ string, accepted, drafted int) {
	sr.accepted.Add(int64(accepted))
	sr.drafted.Add(int64(drafted))
}

func TestHandlerInjectsNDraftAndParsesLlamaTimings(t *testing.T) {
	var sawNDraft bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"n_draft":5`) {
			sawNDraft = true
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{}}],\"timings\":{\"draft_n\":10,\"draft_n_accepted\":8}}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()

	pool := worker.NewPool([]string{srv.URL}, time.Second)
	reg := prometheus.NewRegistry()
	sr := &specTrackingRouter{trackingRouter: trackingRouter{worker: srv.URL}, draftK: 5}
	h := NewHandler(sr, pool, metrics.NewCollector(reg, "l3"), 5*time.Second)

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	proxySrv := httptest.NewServer(mux)
	defer proxySrv.Close()

	resp, err := http.Post(proxySrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if !sawNDraft {
		t.Fatal("expected proxy to inject n_draft:5 for SpecReporter router")
	}
	if sr.accepted.Load() != 8 || sr.drafted.Load() != 10 {
		t.Fatalf("expected accepted=8 drafted=10, got %d/%d", sr.accepted.Load(), sr.drafted.Load())
	}
}

func TestHandlerNonSSEAndErrorsAlwaysReportOutcome(t *testing.T) {
	errWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.WriteHeader(http.StatusOK)
		case "/v1/chat/completions":
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "fail500") {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("boom"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
		}
	}))
	defer errWorker.Close()

	pool := worker.NewPool([]string{errWorker.URL}, time.Second)
	reg := prometheus.NewRegistry()
	collector := metrics.NewCollector(reg, "l2")
	tr := &trackingRouter{worker: errWorker.URL}
	h := NewHandler(tr, pool, collector, 5*time.Second)

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	proxySrv := httptest.NewServer(mux)
	defer proxySrv.Close()

	// 1. Non-SSE stream=false
	resp, err := http.Post(proxySrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("non-SSE request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for non-SSE, got %d", resp.StatusCode)
	}

	// 2. Upstream 500
	resp, err = http.Post(proxySrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true,"messages":[{"role":"user","content":"fail500"}]}`))
	if err != nil {
		t.Fatalf("500 request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", resp.StatusCode)
	}

	// 3. Healthz 503 when all workers down
	errWorker.Close()
	pool.CheckOnce(context.Background())
	hzResp, err := http.Get(proxySrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz failed: %v", err)
	}
	hzResp.Body.Close()
	if hzResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when 0 healthy workers, got %d", hzResp.StatusCode)
	}

	if tr.selects.Load() != 2 || tr.reports.Load() != 2 {
		t.Fatalf("expected selects==reports==2 (no leak), got selects=%d reports=%d", tr.selects.Load(), tr.reports.Load())
	}
}

func assertMetricValue(t *testing.T, mfs []*dto.MetricFamily, name string, want float64) {
	t.Helper()
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if m.GetGauge() != nil && m.GetGauge().GetValue() != want {
				t.Fatalf("metric %s gauge=%v, want %v", name, m.GetGauge().GetValue(), want)
			}
		}
		return
	}
	t.Fatalf("metric %s not found", name)
}

func assertMetricSum(t *testing.T, mfs []*dto.MetricFamily, name string, want float64) {
	t.Helper()
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		var sum float64
		for _, m := range mf.GetMetric() {
			if m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			}
		}
		if sum != want {
			t.Fatalf("metric %s counter sum=%v, want %v", name, sum, want)
		}
		return
	}
	t.Fatalf("metric %s not found", name)
}
