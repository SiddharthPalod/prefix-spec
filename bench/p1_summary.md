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
- **Clean warm baseline established:** With both workers pre-warmed on `0.5B` at `--concurrency 2`, `l1` routes cleanly (`40 / 40` OK, `6.70s` wall time, `174.06 tok/s`) and slightly lowers TTFT (`p50: 148.44 -> 125.82 ms`, `p95: 195.02 -> 172.73 ms`).
- **Why `l1` didn't visibly break on this light trace:** On `qwen2.5:0.5b-instruct` at `--concurrency 2`, ~1,700-token prefills are too fast (`~70–150 ms`) to expose round-robin's cache-thrashing penalty. Under heavier load in [Phase 2's 3B stress test](p2_summary.md) (`qwen2.5-coder:3b`, ~2,600-token prefix, `--concurrency 8`), `l1` regresses sharply below `p0` (`p95 TTFT` **2.59× worse**, `p50 TPOT` **+67% slower**).
- **Next:** **Phase 2 (`--mode=l2`)** replaces stateless round-robin with compressed radix-tree prefix routing (`internal/radix`) and queue-depth scoring so multi-worker scaling preserves KV-cache hits instead of thrashing them.
