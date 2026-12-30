# Phase 2 Summary (`p0` vs `l1` vs `l2` on T4 GPU)

## 1. Primary Stress Test — `qwen2.5-coder:3b` (20 Sessions × 5 Turns, Concurrency 8)

- **Hardware:** Google Colab T4 GPU (16 GB VRAM)
- **Model:** `qwen2.5-coder:3b` (Ollama, all workers pre-warmed with `keep_alive: 30m`)
- **Trace:** 20 concurrent agent sessions × 5 sequential turns (`100` requests total), ~2,600-token shared system/tool prefix (`--prefix-words 2000`), `--max-tokens 64`, `--concurrency 8`
- **L2 Config:** `--beta=1.0 --lambda=0.5 --block-size=16 --max-draft-k=6`

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` (direct 1 worker) | 100 / 0 | 2894.20 | 4262.83 | 22.07 | **25.76** | 75.93 | 49.44 |
| `l1` (2 workers round-robin) | 100 / 0 | **1821.17** | 11045.06 | 36.87 | 48.32 | 70.43 | 53.90 |
| `l2` (2 workers radix + queue) | 100 / 0 | 2963.31 | **3899.40** | **19.34** | 25.90 | **77.05** | **49.04** |

![Phase 2 3B GPU Comparison](plots/p2_3b_gpu_comparison.png)

![Phase 2 3B GPU L2 TTFT per Turn](plots/p2_3b_gpu_ttft.png)

### Key Takeaways (`p0` → `l1` → `l2` → why `l3` is next)
- **`l1` regression fixed:** Naive round-robin (`l1`) performed **worse** than a single worker (`p0`): `p95 TTFT` jumped **2.59×** (`4,262.83 ms -> 11,045.06 ms`), `p50 TPOT` degraded **+67%** (`22.07 -> 36.87 ms`), and throughput dropped from `75.93` to `70.43 tok/s`.
- **`l2` beats both `p0` and `l1`:** Radix-tree prefix routing + queue-depth scoring cut `p95 TTFT` to **`3,899.40 ms`** (**-8.5% vs `p0`**, **-64.7% vs `l1`**), lowered `p50 TPOT` to **`19.34 ms`** (**-12.4% vs `p0`**, **-47.5% vs `l1`**), and achieved the highest throughput (**`77.05 tok/s`**) and lowest wall time (**`49.04s`**).
- **Why `p0` still stayed close to `l2` on 1 T4 GPU (Current Limitation):**
  1. Both `l2` workers share the **same single T4 GPU** (16 GB VRAM), so total compute/memory bandwidth is still bounded by 1 GPU.
  2. All 20 sessions in this trace shared **one** ~2,600-token system prompt, which fit comfortably inside `p0`'s 16 GB VRAM without KV-cache eviction.
- **Why `spec.Gate` wasn't exercised against Ollama:** `spec.Gate` (rolling $\alpha$ threshold + hysteresis + queue bypass) is implemented and unit-tested in `internal/spec`, **but** `ollama serve` does not expose per-request draft depth (`n_draft`) or `draft_n_accepted` telemetry over `/v1/chat/completions` SSE. Thus, these Ollama T4 GPU numbers isolate the **radix prefix routing + queue-scoring** gains of `l2` (full `spec.Gate` activation requires `llama-server` with `-md` / `--spec-type`).
- **Why this leads to Phase 3 (`l3`: Tiered KV + CPU RAM Offload):** To break `p0` even on a single T4 GPU—and show why VRAM capacity matters—the workload needs **multiple distinct long prefixes whose total KV working set exceeds 1 worker's VRAM** (forcing KV eviction and cold prefills). **Phase 3 (`--mode=l3`)** adds a global block-hash index with CPU RAM / shared-pool KV offload (`llama-server` `--slot-save-path` on `/dev/shm` or `vLLM + LMCache`) to restore warm KV blocks on Tier-1 VRAM misses.

---

## 2. Light Workload Check — `qwen2.5:0.5b-instruct` (8 Sessions × 5 Turns, Concurrency 2)

| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` GPU | 40 / 0 | 148.44 | 195.02 | **5.97** | **6.72** | 174.94 | 6.68 |
| `l1` GPU | 40 / 0 | **125.82** | 172.73 | 7.40 | 8.74 | 174.06 | 6.70 |
| `l2` GPU | 40 / 0 | 130.04 | **167.30** | 6.04 | 7.11 | **185.82** | **6.12** |
