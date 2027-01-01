# prefix-spec

Switchable L7 LLM inference proxy (`--mode=l1|l2|l3|l4`) written in Go with real-time Prometheus observability and a reproducible multi-turn agent benchmark harness.

## Phase Tracker

| Phase | Mode | Description | Status | Summary |
| --- | --- | --- | --- | --- |
| Phase 1 | `l1` | Shared OpenAI HTTP/SSE proxy, atomic round-robin router, Prometheus metrics, & benchmark harness | Complete | [bench/p1_summary.md](bench/p1_summary.md) ([CPU vs GPU](bench/cpu_vs_gpu_summary.md), [CPU Exp](bench/p1_cpu_experiment.md)) |
| Phase 2 | `l2` | Compressed radix-tree prefix routing + load-aware scoring + adaptive speculative decoding gate ($\alpha$ threshold) | Complete | [bench/p2_summary.md](bench/p2_summary.md) |
| Phase 3 | `l3` | Tiered KV-cache global block-hash index + CPU/shared-pool offload (`llama.cpp` `/dev/shm` slots / `LMCache`) | Complete | [bench/p3_summary.md](bench/p3_summary.md) ([12k Study](bench/p3_12k_cache_study.md)) |
| Phase 4 | `l4` | Disaggregated Prefill/Decode (`P -> KV handoff -> D`) with `kv_transfer_ms` profiling | Implemented | — |

> **Architectural Progression:** `p0` (1 worker) hits a scaling wall beyond 1 GPU and evicts KV caches when distinct prefixes exceed VRAM. `l1` (round-robin) adds multi-worker scaling but thrashes KV prefixes (`p95 TTFT` 2.59× worse on 3B). `l2` (radix + queue scoring) eliminates `l1`'s cache thrashing (`p95 TTFT` 2.83× faster than `l1`). `l3` (slot-LRU + tiered KV) beats `p0` by 3.29× (`28.0s` vs `92.1s`) and `l2` by 1.60× on 2× T4 GPUs under heavy 10-prefix overflow, and `l4` isolates long prefills from active decode streams.

## Quick Start (Local Verification)

```bash
go test ./...
go build -o prefix-spec ./cmd/proxy
python bench/gen_traces.py --sessions 8 --turns 5 --output bench/out/traces.jsonl
```

## Running in Google Colab

```bash
# 1. Build proxy
go build -o prefix-spec ./cmd/proxy

# 2. Start proxy (use --health-path=/ for Ollama or default /health for llama-server)
nohup ./prefix-spec \
  --mode=l1 \
  --workers=http://127.0.0.1:11434,http://127.0.0.1:11435 \
  --health-path=/ \
  --request-timeout=5m \
  --listen=:8000 > /content/proxy.log 2>&1 &

# 3. Generate traces & run benchmark
python3 bench/gen_traces.py --sessions 8 --turns 5 --prefix-words 1300 --max-tokens 32 --output bench/out/traces.jsonl
go run ./bench/run_bench.go \
  --proxy http://127.0.0.1:8000 \
  --traces bench/out/traces.jsonl \
  --mode l1 \
  --model qwen2.5:0.5b-instruct \
  --concurrency 2 \
  --timeout 5m \
  --out-csv bench/out/results_l1.csv \
  --out-md bench/out/results_l1.md
```

## Running in Kaggle (2× T4 GPU)

Kaggle provides free dual T4 GPUs (`GPU T4 x2`), letting `prefix-spec` pin each worker to its own physical GPU (`CUDA_VISIBLE_DEVICES=0` and `1`) without single-GPU memory-bandwidth contention.

1. **Install `llama-server` (CUDA 12.8) and `prefix-spec`:**
   ```bash
   mkdir -p /kaggle/working/llama_bin /kaggle/working/models /dev/shm/kv_slots
   curl -#fL "https://github.com/ggml-org/llama.cpp/releases/download/b13842/llama-b13842-bin-ubuntu-cuda-12.8-x64.tar.gz" -o /tmp/llama.tar.gz
   curl -#fL "https://github.com/ggml-org/llama.cpp/releases/download/b13842/cudart-llama-b13842-bin-ubuntu-cuda-12.8-x64.tar.gz" -o /tmp/cudart.tar.gz
   tar -xzf /tmp/llama.tar.gz -C /kaggle/working/llama_bin --strip-components=1
   tar -xzf /tmp/cudart.tar.gz -C /kaggle/working/llama_bin --strip-components=1
   ```

2. **Start one `llama-server` per T4 GPU** (invoke `/kaggle/working/llama_bin/llama-server` with `LD_LIBRARY_PATH` so CUDA backends load):
   ```python
   import os, subprocess, time, requests

   for gpu_id, port in (("0", 8081), ("1", 8082)):
       env = os.environ.copy()
       env["CUDA_VISIBLE_DEVICES"] = gpu_id
       env["LD_LIBRARY_PATH"] = "/kaggle/working/llama_bin:" + env.get("LD_LIBRARY_PATH", "")
       with open(f"/tmp/llama_{port}.log", "wb") as log:
           subprocess.Popen([
               "/kaggle/working/llama_bin/llama-server",
               "-m", "/kaggle/working/models/qwen2.5-coder-3b-instruct-q4_k_m.gguf",
               "-md", "/kaggle/working/models/qwen2.5-0.5b-instruct-q4_k_m.gguf", "-ngld", "99",
               "--host", "127.0.0.1", "--port", str(port),
               "-ngl", "99", "-c", "16384", "--parallel", "2",
               "-fit", "off", "--cont-batching", "--slots", "--metrics",
               "--slot-save-path", "/dev/shm/kv_slots",
           ], env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
   ```

3. **Generate the 6k-token overflow trace and run `p0`, `l1`, `l2`, and `l3`** via `subprocess.Popen` (Kaggle's IPython kernel blocks `!nohup ... &`):
   ```python
   import subprocess, time, requests

   subprocess.run([
       "python3", "bench/gen_traces.py",
       "--sessions", "20", "--turns", "5", "--prefix-words", "4500",
       "--max-tokens", "32", "--distinct-prefixes", "10",
       "--output", "bench/out/traces_2gpu_heavy.jsonl",
   ], check=True)

   # p0 (1 T4 GPU direct)
   subprocess.run([
       "go", "run", "./bench/run_bench.go",
       "--proxy", "http://127.0.0.1:8081", "--traces", "bench/out/traces_2gpu_heavy.jsonl",
       "--mode", "p0", "--concurrency", "6", "--timeout", "5m",
       "--out-csv", "bench/out/results_p0_2gpu_heavy.csv", "--out-md", "bench/out/results_p0_2gpu_heavy.md",
   ], check=True)

   def run_mode(mode, extra_flags):
       subprocess.run(["pkill", "-f", "prefix-spec"], check=False)
       time.sleep(1)
       subprocess.Popen([
           "./prefix-spec", f"--mode={mode}",
           "--workers=http://127.0.0.1:8081,http://127.0.0.1:8082",
           "--request-timeout=5m", "--listen=:8000", *extra_flags,
       ], start_new_session=True)
       time.sleep(2)
       subprocess.run([
           "go", "run", "./bench/run_bench.go",
           "--proxy", "http://127.0.0.1:8000", "--traces", "bench/out/traces_2gpu_heavy.jsonl",
           "--mode", mode, "--concurrency", "6", "--timeout", "5m",
           "--out-csv", f"bench/out/results_{mode}_2gpu_heavy.csv",
           "--out-md", f"bench/out/results_{mode}_2gpu_heavy.md",
       ], check=True)

   run_mode("l1", [])
   run_mode("l2", ["--beta=1.0", "--lambda=0.5"])
   run_mode("l3", ["--beta=1.0", "--beta2=0.7", "--lambda=0.5", "--gamma=0.3"])
   run_mode("l4", [
       "--prefill-workers=http://127.0.0.1:8081",
       "--decode-workers=http://127.0.0.1:8082",
       "--handoff-timeout=5s",
       "--kv-dir=/dev/shm/kv_slots",
   ])
   ```

4. **Mixed-Load Bottleneck Sweep (L3 vs L4 Crossover: steady short streams + long-context prefill bursts):**
   ```python
   subprocess.run([
       "python3", "bench/gen_traces.py",
       "--workload", "mixed-burst",
       "--sessions", "24", "--turns", "4",
       "--prefix-words", "4500", "--short-prefix-words", "150",
       "--max-tokens", "128", "--burst-max-tokens", "16",
       "--distinct-prefixes", "8", "--burst-ratio", "0.35",
       "--output", "bench/out/traces_mixed_burst.jsonl",
   ], check=True)
   ```
   Run `l3` and `l4` against `bench/out/traces_mixed_burst.jsonl` to compare `short_decode` `p99 TPOT (ms)` against `l4` KV handoff overhead.

## Benchmark Summaries

- **Phase 1 (`p0` vs `l1` Round-Robin):** [bench/p1_summary.md](bench/p1_summary.md) · [CPU vs GPU](bench/cpu_vs_gpu_summary.md) · [CPU Experiment](bench/p1_cpu_experiment.md)
- **Phase 2 (`p0` vs `l1` vs `l2` Radix + Spec Gate):** [bench/p2_summary.md](bench/p2_summary.md) — `l2` cuts `p95 TTFT` by 2.83× over `l1` on 3B (`3.90s` vs `11.05s`).
- **Phase 3 (`p0` vs `l1` vs `l2` vs `l3` Tiered KV):** [bench/p3_summary.md](bench/p3_summary.md) · [12k Cache Study](bench/p3_12k_cache_study.md) — on 2× T4 GPUs under 10-prefix 6k overflow, `l3` finishes in `28.00s` (`105.67 tok/s`, `1.28s` p95 TTFT): **3.29× faster than `p0`** (`92.14s`), **2.50× faster than `l1`** (`69.89s`), and **1.60× faster than `l2`** (`44.74s`).
