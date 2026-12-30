# prefix-spec

Switchable L7 LLM inference proxy (`--mode=l1|l2|l3|l4`) written in Go with real-time Prometheus observability and a reproducible multi-turn agent benchmark harness.

## Phase Tracker

| Phase | Mode | Description | Status | Summary |
| --- | --- | --- | --- | --- |
| Phase 1 | `l1` | Shared OpenAI HTTP/SSE proxy, atomic round-robin router, Prometheus metrics, & benchmark harness | Complete | [bench/p1_summary.md](bench/p1_summary.md) ([CPU vs GPU](bench/cpu_vs_gpu_summary.md), [CPU Exp](bench/p1_cpu_experiment.md)) |
| Phase 2 | `l2` | Compressed radix-tree prefix routing + load-aware scoring + adaptive speculative decoding gate ($\alpha$ threshold) | Complete | [bench/p2_summary.md](bench/p2_summary.md) |
| Phase 3 | `l3` | Tiered KV-cache global block-hash index + CPU/shared-pool offload (`vLLM + LMCache` / `llama.cpp` slots) | Planned | — |
| Phase 4 | `l4` | Disaggregated Prefill/Decode (`P -> KV handoff -> D`) with `kv_transfer_ms` profiling | Planned | — |

## Quick Start (Local Verification)

```bash
go test ./...
go build -o prefix-spec ./cmd/proxy
python bench/gen_traces.py --sessions 8 --turns 5 --output bench/out/traces.jsonl
```

## Running in Google Colab

```bash
# 1. Build proxy
go build -o prefix-spec ./cmd/proxy

# 2. Start proxy (use --health-path=/ for Ollama or default /health for llama-server)
nohup ./prefix-spec \
  --mode=l1 \
  --workers=http://127.0.0.1:11434,http://127.0.0.1:11435 \
  --health-path=/ \
  --request-timeout=5m \
  --listen=:8000 > /content/proxy.log 2>&1 &

# 3. Generate traces & run benchmark
python3 bench/gen_traces.py --sessions 8 --turns 5 --prefix-words 1300 --max-tokens 32 --output bench/out/traces.jsonl
go run ./bench/run_bench.go \
  --proxy http://127.0.0.1:8000 \
  --traces bench/out/traces.jsonl \
  --mode l1 \
  --model qwen2.5:0.5b-instruct \
  --concurrency 2 \
  --timeout 5m \
  --out-csv bench/out/results_l1.csv \
  --out-md bench/out/results_l1.md
```
