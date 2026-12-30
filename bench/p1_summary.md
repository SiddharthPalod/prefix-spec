# Phase 1 Baseline Summary (`--mode=l1`)

## Environment & Workload
- **Proxy Mode:** `l1` (stateless atomic round-robin)
- **Workers:** 2x Ollama (`127.0.0.1:11434`, `127.0.0.1:11435`) running on Colab CPU
- **Model:** `qwen2.5:0.5b-instruct`
- **Trace:** 8 concurrent agent sessions × 5 sequential turns (40 requests total), ~1,700-token shared system/tool prefix (`--prefix-words 1300`), `--max-tokens 32`, `--concurrency 2`

## Results

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| l1 | 40 / 0 | 4750.94 | 68602.35 | 193.68 | 529.42 | 2.75 | 404.03 |

## Key Observation
- Stateless round-robin achieves a 100% completion rate (`40 / 40`) across both workers, but bouncing multi-turn sessions between workers triggers cold-prefill and queue contention spikes (`p95 TTFT = 68.6 s` vs `p50 TTFT = 4.75 s`).
- This establishes the baseline for **Phase 2 (`--mode=l2`)** radix-tree prefix-aware routing.
