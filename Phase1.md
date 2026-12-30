Here is the complete, standalone engineering spec for **Phase 1: Baseline L7 Inference Proxy + Naive Round-Robin + Real-Time Observability (`--mode=l1`)**.

Treat Phase 1 as its own shippable v0.1 project: by the end, you have a working OpenAI-compatible streaming proxy in Go, multi-worker `llama-server` orchestration in Docker, live Prometheus/Grafana metrics, and a reproducible benchmark harness proving *quantitatively* how badly stateless round-robin breaks on multi-turn agent workloads.

---

### 1. Project Scope & Goals

* **Deliverable:** A single Go binary (`prefix-spec --mode=l1`) sitting in front of 2–3 `llama-server` workers, exposing `POST /v1/chat/completions` (SSE streaming) and `GET /metrics` (Prometheus).
* **Non-Goals in Phase 1:** No radix tree, no speculative decoding, no KV offload. Keep the data plane dead simple and rock solid so Phases 2–4 only swap the `Router` implementation.
* **Exit Criteria:** You can run one command (`go run ./bench/run_bench.go`) against 2 local workers and export a verified baseline CSV/Markdown table with **p50/p95 TTFT**, **p50/p95 TPOT**, **prompt-processing throughput**, and **per-worker slot saturation**.

---

### 2. Core Components & Exact Code Architecture

```text
prefix-spec/
├── cmd/proxy/main.go             # Flag parsing (--mode, --workers, --listen, --metrics-port)
├── internal/
│   ├── config/config.go          # Env/YAML config loader
│   ├── ingress/
│   │   ├── handler.go            # POST /v1/chat/completions, GET /healthz
│   │   └── sse.go                # Zero-copy SSE line scanner that captures TTFT & TPOT mid-stream
│   ├── worker/
│   │   ├── pool.go               # Worker registry + health polling (/health)
│   │   └── slot_scraper.go       # Optional poller for /slots?fail_on_no_slot=1
│   ├── router/
│   │   ├── router.go             # Interface shared across Phases 1–4
│   │   └── l1_naive.go           # Atomic round-robin selector
│   └── metrics/prometheus.go     # Histograms & gauges
├── deploy/
│   ├── docker-compose.yml        # 2x llama-server + proxy + Prometheus + Grafana
│   └── prometheus.yml
└── bench/
    ├── gen_traces.py             # Generates multi-turn agent JSONL traces
    └── run_bench.go              # Concurrent replay harness -> CSV + terminal summary

```

#### Critical Detail 1: Measuring TTFT & TPOT Without Buffering SSE

Do **not** use a naive `httputil.ReverseProxy` if you want clean per-token metrics. Use `http.Client.Do()` with a streaming `bufio.Scanner` (or `bufio.Reader`) that flushes every `data: ...` chunk straight to the client via `http.Flusher`:

1. **`t_start`** = immediately before forwarding the request to the worker.
2. **`t_first`** = timestamp of the **first SSE chunk** containing a non-empty `choices[0].delta.content` (or `reasoning_content`).
* `TTFT = t_first - t_start`


3. **`t_prev` / `t_curr`** = timestamps of each subsequent non-empty token chunk.
* `TPOT = (t_last - t_first) / max(output_tokens - 1, 1)`


4. Record `TTFT`, `TPOT`, `total_latency`, and `output_tokens` directly into Prometheus when the stream hits `data: [DONE]` or the client cancels `r.Context()`.

#### Critical Detail 2: The `Router` Contract

Lock this interface in Phase 1 so Phase 2 (`l2_radix.go`) drops in cleanly:

```go
package router

import "context"

type RouteDecision struct {
    TargetWorker  string
    DecodeWorker  string // Unused in L1-L3; reserved for L4
    MatchedTokens int    // Always 0 in L1
    EnableSpec    bool   // Always false in L1
    DraftK        int    // Always 0 in L1
}

type Router interface {
    Select(ctx context.Context, sessionID string, prompt string) (RouteDecision, error)
    ReportOutcome(sessionID, workerID string, ttftMs float64, tpotMs float64, hitTokens int)
}

```

`l1_naive.go` simply keeps an `atomic.Uint64` counter and returns `healthyWorkers[idx % uint64(len(healthyWorkers))]`.

---

### 3. Local $0 Infrastructure (`deploy/docker-compose.yml`)

Use the official `ghcr.io/ggml-org/llama.cpp:server` image (CPU-only, works cleanly on WSL2/Docker Desktop). **Watch out for 2026 `llama-server` defaults:**

* Default port switched to `9931` in late 2026, so pass `--port 8080` explicitly inside containers.
* `-fit` defaults to `on` and silently resizes context across machines—pass `-fit off` and explicit `-c` (`--ctx-size`) so benchmarks stay deterministic.
* Pass `--metrics` (exposes Prometheus metrics at `/metrics`) and `--slots` (exposes active slot state at `/slots`).
* Do **not** pass `--no-mmap` or `--mlock`—they were removed in 2026 and will crash startup with `error: invalid argument`.

```yaml
services:
  worker-1:
    image: ghcr.io/ggml-org/llama.cpp:server
    volumes:
      - ./models:/models:ro
    command: >
      -m /models/tiny-model.gguf
      --host 0.0.0.0 --port 8080
      --ctx-size 4096 --parallel 2
      -fit off --cont-batching --slots --metrics
    ports:
      - "8081:8080"

  worker-2:
    image: ghcr.io/ggml-org/llama.cpp:server
    volumes:
      - ./models:/models:ro
    command: >
      -m /models/tiny-model.gguf
      --host 0.0.0.0 --port 8080
      --ctx-size 4096 --parallel 2
      -fit off --cont-batching --slots --metrics
    ports:
      - "8082:8080"

  prometheus:
    image: prom/prometheus:latest
    volumes:
      - ./deploy/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - "9090:9090"

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"

```

*(Scrape `proxy:8000/metrics`, `worker-1:8080/metrics`, and `worker-2:8080/metrics` every 5s in `prometheus.yml`.)*

---

### 4. Prometheus Metrics Schema

Expose these exact names so your Grafana dashboard automatically splits data across future phases via the `mode` label:

| Metric Name | Type | Labels | Purpose |
| --- | --- | --- | --- |
| `prefixspec_ttft_seconds` | Histogram | `mode`, `worker` | Time-to-First-Token (buckets: `0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10`) |
| `prefixspec_tpot_seconds` | Histogram | `mode`, `worker` | Time-Per-Output-Token (buckets: `0.01, 0.025, 0.05, 0.1, 0.2, 0.5`) |
| `prefixspec_requests_total` | Counter | `mode`, `worker`, `status` | Request count & error rate |
| `prefixspec_inflight_requests` | Gauge | `mode`, `worker` | Active SSE streams per worker |
| `prefixspec_output_tokens_total` | Counter | `mode`, `worker` | Total generated tokens (use `rate()` for tok/s) |

And pull these **native `llama-server` metrics** straight from the workers:

* `llamacpp:requests_processing` — active requests on the worker
* `llamacpp:requests_deferred` — requests queued waiting for a free slot
* `llamacpp:predicted_tokens_seconds` — worker generation speed

---

### 5. Benchmark Harness (`bench/gen_traces.py` + `bench/run_bench.go`)

Make sure your baseline test actually **exposes** why round-robin fails:

* **Trace shape:** Generate 20 concurrent "agent sessions," each with **5 sequential turns**.
* **Shared prefix:** Every turn in a session starts with the **same 1,500–2,000 token system prompt + JSON tool definitions**, plus growing turn history.
* **What you'll see in Mode `l1`:** Turn 1 hits `worker-1`, Turn 2 hits `worker-2` (cold cache → full prefill spike), Turn 3 hits `worker-1` (maybe evicted under concurrency → full prefill spike again). Your Grafana chart will show a jagged **TTFT sawtooth wave**—the exact "before" screenshot for Phase 2.

---

### 6. Build Checklist (1–2 Days)

1. **Scaffold Go module** (`go mod init [github.com/SiddharthPalod/prefix-spec](https://github.com/SiddharthPalod/prefix-spec)`), add `prometheus/client_golang`.
2. **Stand up `docker-compose.yml`** with one tiny Q4 model (e.g., `Llama-3.2-1B-Instruct-Q4_K_M.gguf` or `Qwen2.5-0.5B/1.5B`) on your `D:` drive model mount, verify `curl [http://127.0.0.1:8081/health](http://127.0.0.1:8081/health)` returns `{"status":"ok"}`.
3. **Write `internal/ingress/sse.go`** + `l1_naive.go` + `internal/metrics/prometheus.go`.
4. **Verify streaming & cancellation:** Kill a `curl -N` mid-stream and confirm `prefixspec_inflight_requests` drops back to `0` and the upstream worker request cancels cleanly.
5. **Run `bench/run_bench.go`**, commit the baseline `bench/results_l1.csv` and Grafana screenshot, and tag `v0.1.0-l1-baseline`.