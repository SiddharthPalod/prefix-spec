# Phase 1 CPU Experiment (`p0` vs `l1`)

> [!NOTE]
> This document preserves the initial **Colab CPU** experiment. From Phase 2 onward, the official project baseline and benchmarks run on **Colab T4 GPU** ([bench/p1_summary.md](p1_summary.md)). See [bench/cpu_vs_gpu_summary.md](cpu_vs_gpu_summary.md) for the CPU vs GPU comparison.

## Environment & Workload
- **Model:** `qwen2.5:0.5b-instruct` (Ollama on Colab 2-vCPU runtime, pre-warmed with `keep_alive: 30m`)
- **Trace:** 8 concurrent agent sessions × 5 sequential turns (40 requests total), ~1,700-token shared system/tool prefix (`--prefix-words 1300`), `--max-tokens 32`, `--concurrency 2`

## Results (`p0` -> `l1` on CPU)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 40 / 0 | 2504.31 | 4328.43 | 248.72 | 339.68 | 5.77 | 195.63 |
| `l1` (round-robin 2 workers) | 40 / 0 | 4692.84 | 75351.21 | 203.36 | 520.18 | 2.50 | 470.45 |
| **Delta (`p0 -> l1`)** | **40/40 OK** | **+87.4% (1.87x slower)** | **+1641% (17.4x slower)** | **-18.2% (faster)** | **+53.1% (slower)** | **-56.7%** | **2.40x longer** |

![CPU Phase 0 vs Phase 1 Comparison](plots/p0_vs_l1_comparison.png)

### CPU `p0` — Direct Single Worker
![CPU Phase 0 TTFT](plots/p0_ttft_baseline.png)

### CPU `l1` — Round-Robin (2 Workers)
![CPU Phase 1 TTFT Sawtooth](plots/p1_ttft_sawtooth.png)

## Key Observations
- **What improved:** `p50 TPOT` dropped **18.2%** (`248.72 ms -> 203.36 ms`).
- **Why TTFT & throughput regressed:** Stateless round-robin (`l1`) broke KV-cache prefix locality (`p50 TTFT: 2.50s -> 4.69s`, `p95 TTFT: 4.33s -> 75.35s`) while two `ollama serve` processes contended for Colab's 2 vCPUs.
