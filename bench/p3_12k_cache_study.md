# Phase 3 Cache Study — 12k-Context Stress Test (`p0` vs `l1` vs `l2` vs `l3`)

> [!NOTE]
> This study isolates **12k-token prompt scaling** at low concurrency (`--concurrency 2`) across 2× `llama-server` workers (`-c 16384 --parallel 1`, `2` total 16k slots vs `4` distinct prefixes). See [bench/p3_summary.md](p3_summary.md) for the high-eviction `l3` overflow results.

## Results (12 Sessions × 4 Turns, 48 Requests, ~12k Tokens)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 48 / 0 | 1381.04 | 1798.03 | **16.23** | **17.27** | 32.88 | 43.91 |
| `l1` (2 workers round-robin) | 48 / 0 | **225.09** | 9257.84 | 32.90 | 34.89 | 27.60 | 50.59 |
| `l2` (2 workers radix) | 48 / 0 | 234.77 | **1407.33** | 29.16 | 33.37 | **46.13** | **30.94** |
| `l3` (2 workers tiered KV) | 48 / 0 | 263.41 | 1743.04 | 31.89 | 35.14 | 32.71 | 43.81 |

![Phase 3 12k-Context 4-Way Comparison](plots/p3_12k_comparison.png)

## Key Insights
- **`p0` breaks on TTFT & throughput at 12k:** `l2` (`234.77 ms` p50 TTFT, `46.13 tok/s`, `30.94s` wall) and `l3` (`263.41 ms` p50 TTFT, `43.81s` wall) are **5.2×–5.9× faster than `p0`** (`1,381.04 ms`) on median TTFT, and `l2` delivers **+40.3%** higher throughput than `p0`.
- **`l1` collapses:** `p95 TTFT` spikes to **`9,257.84 ms`** due to 12k-token cold-prefill thrashing.
- **Why `l2` (`30.94s`, `46.13 tok/s`) beat `l3` (`43.81s`, `32.71 tok/s`) at 12k:**
  - At `--concurrency 2`, 2 workers (`1` slot each) mostly held the 2 active prefixes in VRAM, so `l2` got cache hits **without** paying `l3`'s `48` synchronous `/slots/0?action=save` calls to `/dev/shm`.
  - `l3` only beats `l2` in higher-eviction runs (`6-prefix` conc=4: `49.87s` vs `52.98s`; `10-prefix` conc=8: `48.88s` vs `57.20s`), and on `llama-server` `/slots` save+restore over HTTP has real overhead compared to `vLLM + LMCache` async DMA.
- **Why `p0` still wins TPOT (`16.23 ms` vs `29–32 ms`):**
  - `p0` has only `1` slot, so it never runs 2 requests concurrently on the T4 GPU.
  - In `l1`/`l2`/`l3`, both workers share the **same single T4 GPU**, so a prefill on Worker 1 shares GPU memory bandwidth with a decode on Worker 2—doubling `TPOT` (`16.2 ms → 32 ms`). This directly motivates **Phase 4 (`l4` Disaggregated Prefill/Decode)**.
