# CPU vs T4 GPU Comparison (`p0` & `l1`)

## Why We Standardize on T4 GPU from Phase 2 Onward
Running the exact same 8-session × 5-turn workload (`qwen2.5:0.5b-instruct`, ~1,700-token shared prefix, 40 requests) on Colab CPU vs Colab T4 GPU demonstrates why GPU execution is required for clean multi-worker routing & speculative decoding benchmarks:

| Mode & Hardware | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | Throughput (tok/s) | Wall (s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `p0` CPU (1 worker) | 40 / 0 | 2504.31 | 4328.43 | 248.72 | 339.68 | 5.77 | 195.63 |
| `p0` T4 GPU (1 worker) | 40 / 0 | 148.44 | 195.02 | 5.97 | 6.72 | 174.94 | 6.68 |
| **`p0` Speedup (CPU → GPU)** | — | **16.9x faster** | **22.2x faster** | **41.7x faster** | **50.5x faster** | **30.3x higher** | **29.3x faster** |
| `l1` CPU (2 workers RR) | 40 / 0 | 4692.84 | 75351.21 | 203.36 | 520.18 | 2.50 | 470.45 |
| `l1` T4 GPU (2 workers RR) | 40 / 0 | 125.82 | 172.73 | 7.40 | 8.74 | 174.06 | 6.70 |
| **`l1` Speedup (CPU → GPU)** | — | **37.3x faster** | **436.2x faster** | **27.5x faster** | **59.5x faster** | **69.6x higher** | **70.2x faster** |

![CPU vs GPU Comparison](plots/cpu_vs_gpu_comparison.png)

## Takeaways
1. **Eliminates vCPU starvation noise:** On Colab CPU, two workers share 2 vCPUs (`470.45s` wall time for `l1` vs `6.70s` on T4 GPU), masking subtle cache-hit vs speculative-decoding effects.
2. **Enables Phase 2+ baselines:** T4 GPU delivers **30.3x** higher throughput on `p0` and **69.6x** higher throughput on `l1`, making `p0` / `l1` / `l2` / `l3` / `l4` comparisons fast and reproducible.
