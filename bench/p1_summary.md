# Phase 1 Baseline Summary (`p0` vs `l1`)

## Environment & Workload
- **Model:** `qwen2.5:0.5b-instruct` (Ollama on Colab CPU, pre-warmed with `keep_alive: 30m`)
- **Trace:** 8 concurrent agent sessions × 5 sequential turns (40 requests total), ~1,700-token shared system/tool prefix (`--prefix-words 1300`), `--max-tokens 32`, `--concurrency 2`
- **Modes:**
  - `p0`: Direct single Ollama worker (`127.0.0.1:11434`), no proxy
  - `l1`: `prefix-spec --mode=l1` (stateless atomic round-robin) across 2 Ollama workers (`127.0.0.1:11434`, `127.0.0.1:11435`)

## Results (`p0` -> `l1`)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 40 / 0 | 2504.31 | 4328.43 | 248.72 | 339.68 | 5.77 | 195.63 |
| `l1` (round-robin 2 workers) | 40 / 0 | 4692.84 | 75351.21 | 203.36 | 520.18 | 2.50 | 470.45 |
| **Delta (`p0 -> l1`)** | **40/40 OK** | **+87.4% (1.87x slower)** | **+1641% (17.4x slower)** | **-18.2% (faster)** | **+53.1% (slower)** | **-56.7%** | **2.40x longer** |

### `p0` vs `l1` Comparison
![Phase 0 vs Phase 1 Comparison](plots/p0_vs_l1_comparison.png)

### Phase 0 — Direct Single Worker
![Phase 0 Direct Single Worker TTFT](plots/p0_ttft_baseline.png)

### Phase 1 — `l1` Round-Robin (2 Workers)
![Phase 1 L1 TTFT Sawtooth and Percentiles](plots/p1_ttft_sawtooth.png)

## Key Takeaways (`p0 -> l1`)
- **What improved:** Median decode latency (`p50 TPOT`) improved by **18.2%** (`248.72 ms -> 203.36 ms`) because decoding could alternate across two worker processes.
- **Why TTFT and throughput regressed:** Stateless round-robin (`l1`) **cannot preserve prefix KV-cache affinity**. In `p0`, the 1,700-token shared system prompt stayed hot on a single worker (`0.33s–0.58s` cache hits on Turn 1 for later sessions); in `l1`, bouncing sessions between workers forced repeated cold prefills (`p50 TTFT: 2.50s -> 4.69s`, `p95 TTFT: 4.33s -> 75.35s`) and created CPU contention between the two workers sharing Colab's 2 vCPUs.
- **Next:** **Phase 2 (`--mode=l2`)** replaces round-robin with compressed radix-tree prefix routing + load-aware scoring so multi-worker scaling preserves KV-cache hits instead of thrashing them.
