# Phase 1 Official Baseline Summary (`p0` vs `l1` on T4 GPU)

> [!NOTE]
> This is the official **T4 GPU baseline** for `prefix-spec`. See [bench/cpu_vs_gpu_summary.md](cpu_vs_gpu_summary.md) for why T4 GPU is used over CPU, and [bench/p1_cpu_experiment.md](p1_cpu_experiment.md) for the earlier CPU experiment.

## Environment & Workload
- **Hardware:** Google Colab T4 GPU (16 GB VRAM)
- **Model:** `qwen2.5:0.5b-instruct` (Ollama, both workers pre-warmed with `keep_alive: 30m`)
- **Trace:** 8 concurrent agent sessions × 5 sequential turns (40 requests total), ~1,700-token shared system/tool prefix (`--prefix-words 1300`), `--max-tokens 32`, `--concurrency 2`
- **Modes:**
  - `p0`: Direct single worker (`127.0.0.1:11434`), no proxy
  - `l1`: `prefix-spec --mode=l1` (stateless atomic round-robin) across 2 workers (`127.0.0.1:11434`, `127.0.0.1:11435`)

## Results (`p0` -> `l1` on T4 GPU)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` GPU (direct 1 worker) | 40 / 0 | 148.44 | 195.02 | 5.97 | 6.72 | 174.94 | 6.68 |
| `l1` GPU (round-robin 2 workers) | 40 / 0 | 125.82 | 172.73 | 7.40 | 8.74 | 174.06 | 6.70 |
| **Delta (`p0 -> l1`)** | **40/40 OK** | **-15.2% (faster)** | **-11.4% (faster)** | **+24.0% (slower)** | **+30.1% (slower)** | **-0.5%** | **+0.3%** |

### `p0` vs `l1` GPU Comparison
![Phase 0 vs Phase 1 GPU Comparison](plots/p0_vs_l1_gpu_comparison.png)

### `p0` GPU — Direct Single Worker
![Phase 0 GPU TTFT](plots/p0_gpu_ttft.png)

### `l1` GPU — Round-Robin (2 Workers)
![Phase 1 L1 GPU TTFT Sawtooth](plots/p1_gpu_ttft_sawtooth.png)

## Key Takeaways (`p0 -> l1`)
- **Clean warm baseline established:** With both workers pre-warmed, `l1` routes cleanly across both workers (`40 / 40` OK, `6.70s` wall time, `174.06 tok/s`) and slightly lowers TTFT (`p50: 148.44 -> 125.82 ms`, `p95: 195.02 -> 172.73 ms`) because the two workers share the concurrency-2 load.
- **Why TPOT is slightly higher on `l1` (`5.97 -> 7.40 ms`):** Both Ollama workers share a single T4 GPU, and `qwen2.5:0.5b-instruct` at `--concurrency 2` is already fast enough on 1 worker that splitting across 2 GPU processes adds minor GPU context-switch/proxy overhead.
- **Next:** **Phase 2 (`--mode=l2`)** will introduce compressed radix-tree prefix routing (`internal/radix`) and adaptive speculative decoding (`internal/spec`) and benchmark larger workloads (`qwen2.5-coder:3b`, higher concurrency) where prefix-cache misses and decode throughput diverge sharply.
