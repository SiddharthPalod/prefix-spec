# Phase 1 Official Baseline Summary (`p0` vs `l1` on T4 GPU)

> [!NOTE]
> This is the official **T4 GPU baseline** for `prefix-spec`. See [bench/cpu_vs_gpu_summary.md](cpu_vs_gpu_summary.md) for why T4 GPU is used over CPU, and [bench/p1_cpu_experiment.md](p1_cpu_experiment.md) for the earlier CPU experiment.

## Environment & Workload
- **Hardware:** Google Colab T4 GPU (16 GB VRAM)
- **Model:** `qwen2.5:0.5b-instruct` (Ollama, pre-warmed with `keep_alive: 30m`)
- **Trace:** 8 concurrent agent sessions × 5 sequential turns (40 requests total), ~1,700-token shared system/tool prefix (`--prefix-words 1300`), `--max-tokens 32`, `--concurrency 2`
- **Modes:**
  - `p0`: Direct single worker (`127.0.0.1:11434`), no proxy
  - `l1`: `prefix-spec --mode=l1` (stateless atomic round-robin) across 2 workers (`127.0.0.1:11434`, `127.0.0.1:11435`)

## Results (`p0` -> `l1` on T4 GPU)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` GPU (direct 1 worker) | 40 / 0 | 148.44 | 195.02 | 5.97 | 6.72 | 174.94 | 6.68 |
| `l1` GPU (round-robin 2 workers) | 40 / 0 | 78.41 | 1181.82 | 6.95 | 7.76 | 43.57 | 27.11 |
| **Delta (`p0 -> l1`)** | **40/40 OK** | **-47.2% (faster)** | **+506% (6.06x slower)** | **+16.4% (slower)** | **+15.5% (slower)** | **-75.1%** | **4.06x longer** |

### `p0` vs `l1` GPU Comparison
![Phase 0 vs Phase 1 GPU Comparison](plots/p0_vs_l1_gpu_comparison.png)

### `p0` GPU — Direct Single Worker
![Phase 0 GPU TTFT](plots/p0_gpu_ttft.png)

### `l1` GPU — Round-Robin (2 Workers)
![Phase 1 L1 GPU TTFT Sawtooth](plots/p1_gpu_ttft_sawtooth.png)

## Key Takeaways (`p0 -> l1`)
- **Lower median TTFT (`p50`), but severe tail spikes (`p95`):** `l1` cut `p50 TTFT` by **47.2%** (`148.44 ms -> 78.41 ms`) once both workers were warm, **but** `p95 TTFT` jumped **6.06x** (`195.02 ms -> 1,181.82 ms`) and overall throughput dropped **4.0x** (`174.94 -> 43.57 tok/s`, `6.68s -> 27.11s` wall time) due to cross-worker cold-prefill spikes on Turn 1 and round-robin cache bouncing.
- **Next:** **Phase 2 (`--mode=l2`)** will introduce compressed radix-tree prefix routing (`internal/radix`) and adaptive speculative decoding (`internal/spec`) to eliminate `l1`'s tail TTFT spikes while scaling across workers.
