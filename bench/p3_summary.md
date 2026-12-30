# Phase 3 Summary (`p0` vs `l1` vs `l2` vs `l3` Tiered KV on T4 GPU)

> [!NOTE]
> See [bench/p3_12k_cache_study.md](p3_12k_cache_study.md) for the separate **12k-Context Cache Study** (where `p0` breaks on TTFT/throughput and `l2` wins when active prefixes fit in VRAM).

## 1. 2× T4 GPU Heavy Overflow (`l3` Wins Overall — 3.29× Faster than `p0`, 1.60× Faster than `l2`)

- **Hardware:** Kaggle **2× NVIDIA T4 GPUs** (`CUDA_VISIBLE_DEVICES=0` on `:8081`, `CUDA_VISIBLE_DEVICES=1` on `:8082`) + `/dev/shm/kv_slots` (`tmpfs`)
- **Backend:** 2× `llama-server` (`build 13842`, `-c 16384 --parallel 2 -ngl 99 -fit off --slots --metrics --slot-save-path /dev/shm/kv_slots`)
- **Models:** `Qwen2.5-Coder-3B-Instruct-GGUF` (`Q4_K_M`) + `Qwen2.5-0.5B-Instruct-GGUF` (`Q4_K_M`, `-md` speculative draft)
- **Trace:** 20 agent sessions × 5 sequential turns (`100` requests, warmed), **10 distinct ~6,000-token prefixes** (`--prefix-words 4500`, `--distinct-prefixes 10 > 4` total VRAM slots), `--max-tokens 32`, `--concurrency 6`

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (1 T4 GPU direct) | 100 / 0 | 2436.16 | 12835.87 | 28.00 | 140.34 | 31.93 | 92.14 |
| `l1` (2 T4 GPUs round-robin) | 100 / 0 | **741.99** | 11858.35 | **20.58** | 137.90 | 42.02 | 69.89 |
| `l2` (2 T4 GPUs radix) | 100 / 0 | 964.99 | 5215.88 | 25.86 | **30.10** | 66.47 | 44.74 |
| **`l3` (2 T4 GPUs slot-LRU + tiered KV)** | **100 / 0** | 779.92 | **1283.31** | 26.90 | 30.29 | **105.67** | **28.00** |

![Phase 3 2-GPU Heavy Comparison](plots/p3_2gpu_comparison.png)

![Phase 3 2-GPU L3 TTFT per Turn](plots/p3_2gpu_l3_ttft.png)

### Key Wins (2× T4 GPUs)
- **`l3` crushes every mode on tail TTFT, throughput, and wall time:** `28.00s` wall time (**3.29× faster than `p0`**, **2.50× faster than `l1`**, **1.60× faster than `l2`**), **105.67 tok/s** (**3.31× `p0`**), and **1,283.31 ms p95 TTFT** (**10.0× lower than `p0`**, **4.06× lower than `l2`**).
- **Why per-worker slot-LRU tracking mattered:** Tracking `WorkerSlots = 2` per worker evicts stale radix affinity when `llama-server` LRU-evicts a GPU slot, preventing `l2`-style over-routing onto an overloaded worker (`52 / 48` request balance across GPU 0 and GPU 1) while offload deduplication avoids redundant `/slots?action=save` calls.

---

## 2. Single-GPU T4 Showcase — High-Reuse 6-Prefix Overflow (`l3` Wins Overall)

- **Hardware:** Google Colab T4 GPU (16 GB VRAM) + `/dev/shm/kv_slots` (`tmpfs`)
- **Backend:** 2× `llama-server` (`build 13842`, `-c 8192 --parallel 2 -ngl 99 -fit off --slots --metrics --slot-save-path /dev/shm/kv_slots`)
- **Models:** `Qwen2.5-Coder-3B-Instruct-GGUF` (`Q4_K_M`) + `Qwen2.5-0.5B-Instruct-GGUF` (`Q4_K_M`, `-md` speculative draft)
- **Trace:** 24 agent sessions × 5 sequential turns (`120` requests, all runs warm), **6 distinct ~3,100-token prefixes** (`--distinct-prefixes 6 > 4` total VRAM slots), `--max-tokens 32`, `--concurrency 4`

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 120 / 0 | 987.49 | **1127.78** | 22.88 | 25.95 | 70.44 | 49.94 |
| `l1` (2 workers round-robin) | 120 / 0 | 300.03 | 1335.58 | 39.57 | 50.52 | 69.08 | 51.20 |
| `l2` (2 workers radix) | 119 / 1 | **197.91** | 1989.92 | 38.36 | 49.40 | 66.10 | 52.98 |
| `l3` (2 workers tiered KV) | 120 / 0 | 971.33 | 1196.55 | **22.82** | **24.95** | **71.87** | **49.87** |

![Phase 3 Long-Prefix 4-Way Comparison](plots/p3_long_comparison.png)

![Phase 3 L3 TTFT per Turn](plots/p3_long_l3_ttft.png)

### Key Wins
- **`l3` wins decode, throughput, & reliability:** `l3` beat `p0`, `l1`, and `l2` on **`p50 TPOT` (`22.82 ms`, -42.3% vs `l1`)**, **`p95 TPOT` (`24.95 ms`, -50.6% vs `l1`)**, **Throughput (`71.87 tok/s`)**, and **Wall Time (`49.87s`)** with `120 / 0` OK (`l2` dropped 1 request at `119 / 1` and spiked to `1,989.92 ms` p95 TTFT).

---

## 3. Single-GPU T4 High-Concurrency Burst Cliff (20 Sessions × 5 Turns, 10 Prefixes, Concurrency 8)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 100 / 0 | 2896.65 | 4318.89 | **22.41** | **25.31** | 76.25 | 50.22 |
| `l1` (2 workers round-robin) | 100 / 0 | **1864.24** | **2985.75** | 40.10 | 47.99 | **83.97** | **44.71** |
| `l2` (2 workers radix) | 100 / 0 | 2024.45 | 6623.63 | 38.97 | 55.73 | 65.84 | 57.20 |
| `l3` (2 workers tiered KV) | 100 / 0 | 2065.28 | 4200.85 | 37.37 | 50.55 | 77.25 | 48.88 |

![Phase 3 Burst Cliff Comparison](plots/p3_overflow_comparison.png)

## Honest Takeaways & Next Step (`l4`)
- **When `l3` beats `l2`:** Under active slot eviction (`6-prefix` conc=4: `49.87s` vs `52.98s`; `10-prefix` conc=8: `48.88s` vs `57.20s`), `l3` recovers evicted KV states via `/dev/shm/kv_slots`.
- **Single-GPU `llama-server` `/slots` limitation:** Synchronous HTTP `/slots/{id}?action=save|restore` has higher per-turn overhead than `vLLM + LMCache` async DMA—so when active prefixes fit in VRAM without eviction, `l2` stays faster (see [12k Cache Study](p3_12k_cache_study.md)).
- **Why `Phase 4 (l4)` is next:** Whenever multiple workers share 1 T4 GPU (`l1`/`l2`/`l3`), heavy prefills collide with active decodes and degrade `TPOT` (`22.4 ms -> 37–40 ms`). **Phase 4 (`--mode=l4`)** disaggregates Prefill (`max_tokens=1`) from Decode workers.
