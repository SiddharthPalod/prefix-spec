# prefix-spec

Switchable L7 LLM inference proxy (`--mode=l1|l2|l3|l4`) written in Go with real-time Prometheus observability and a reproducible multi-turn agent benchmark harness.

## Phase 1 (`--mode=l1`)

- **OpenAI-compatible SSE streaming proxy** (`POST /v1/chat/completions`, `GET /healthz`, `GET /metrics`)
- **Stateless atomic round-robin router** (`internal/router/l1_naive.go`) behind a locked `Router` interface for Phases 2–4
- **Zero-buffer SSE scanner** (`internal/ingress/sse.go`) measuring TTFT, TPOT, output tokens, and client cancellation
- **Worker health & slot polling** (`internal/worker/`)
- **Benchmark harness** (`bench/gen_traces.py`, `bench/run_bench.go`)

## Quick Start (Local Verification)

```bash
go test ./...
go build -o prefix-spec ./cmd/proxy
python bench/gen_traces.py --sessions 20 --turns 5 --output bench/traces.jsonl
```

## Running in Google Colab (Free T4 GPU)

```bash
# 1. Start 2 llama-server workers bound to 127.0.0.1 (pass -fit off, -c 4096, --slots, --metrics)
# 2. Build & start proxy
go build -o prefix-spec ./cmd/proxy
./prefix-spec --mode=l1 --workers=http://127.0.0.1:8081,http://127.0.0.1:8082 --listen=:8000 &

# 3. Generate traces & run benchmark
python3 bench/gen_traces.py --sessions 20 --turns 5 --output bench/traces.jsonl
go run ./bench/run_bench.go --proxy http://127.0.0.1:8000 --traces bench/traces.jsonl --mode l1 --out-csv bench/results_l1.csv
```
