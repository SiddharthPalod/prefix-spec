### Project Name (placeholder): `prefix-spec` *(or `kvrouter` / `sid-infer`)*

**One-liner:** A $0-cost, OpenAI-compatible L7 inference proxy written in **Go or Rust** that puts **Radix-tree prefix-aware routing** and **adaptive speculative decoding telemetry** in front of multiple local `llama.cpp` (`llama-server`) workers.

---

### 1. Problem It Solves

Multi-turn agentic workloads repeatedly resend massive shared system prompts, tool definitions, and conversation histories.

* **Dumb load balancers (round-robin / least-connections)** scatter turns across replicas, forcing every worker to recompute KV caches from scratch and crushing **Time-To-First-Token (TTFT)**.
* **Static speculative decoding** wastes compute on low-acceptance-rate turns (creative/high-entropy output) where draft verification costs more than sequential decoding.

### 2. High-Level Architecture

1. **Ingress Proxy (Go / Rust):** Exposes `POST /v1/chat/completions` (OpenAI-compatible SSE streaming). Intercepts prompts, tokenizes/hashes prefix blocks, and routes requests.
2. **Radix-Tree Prefix Index (In-Memory):** Tracks which worker replica holds the longest warm KV prefix (mirroring SGLang’s RadixAttention pattern) with LRU eviction + replica load/queue-depth tie-breaking.
3. **Worker Pool (2–4x `llama-server` containers):**
* Runs a matched same-family pair (e.g., `Qwen3-8B` or `Llama-3.1-8B` target + `0.6B`/`1B` draft via `-md`, or `ngram-*` self-speculation if CPU-only).
* Note: Pass `-fit off` and explicit `-c` when benchmarking so `llama-server` doesn't silently shrink your context between runs.


4. **Adaptive Speculation Gate:** Reads per-request draft acceptance rate ($\alpha$ = `#acc tokens / #gen tokens`) from worker responses/metrics and dynamically toggles/adjusts speculation per session when $\alpha$ drops below threshold (~0.5).
5. **Observability Stack:** Prometheus + Grafana (reusing your `SidBpfKubers` setup) scraping TTFT, TPOT, prefix cache hit rate (%), draft acceptance rate ($\alpha$), and effective tokens/sec.

### 3. Suggested Repo Layout

```text
prefix-spec/
├── cmd/proxy/              # HTTP/SSE ingress + graceful shutdown
├── internal/
│   ├── radix/              # Compressed trie mapping token-prefix hashes -> worker IDs
│   ├── router/             # Longest-prefix match + queue-depth/prefill-decode scoring
│   ├── spec/               # Adaptive speculative decoding gate (rolling acceptance rate)
│   └── metrics/            # Prometheus exporters (TTFT, TPOT, KV hit %, alpha)
├── deploy/
│   ├── docker-compose.yml  # 2-4 llama-server workers + proxy + Prometheus + Grafana
│   └── grafana/            # Pre-built dashboard JSON
├── bench/                  # Reproducible load generator (multi-turn agent traces vs. round-robin)
└── README.md               # Architecture diagram + before/after benchmark plots

```

### 4. Exact Metrics to Benchmark (What Goes in the README)

Run the same synthetic multi-turn agent trace (shared 2k–4k system prompt + tool schemas, 5–10 turns) through **3 modes**:

1. **Baseline:** Round-robin across workers, speculation off.
2. **Prefix-Only:** Radix-tree routing on, speculation off.
3. **Full (`prefix-spec`):** Radix-tree routing + adaptive speculative decoding on.

Report:

* **TTFT (p50 / p95):** Should drop sharply in Mode 2 & 3 on turns 2+.
* **Prefix Cache Hit Rate (%):** Warm tokens skipped vs. total prompt tokens.
* **TPOT / Tokens per sec:** Compare CPU-only (n-gram vs. draft model) vs. GPU if you test on a local GPU—note honestly that CPU-only dual-model speculation can sit around 0.9–1.1x due to memory bandwidth contention.
* **Router Overhead:** Target `<2 ms` in Go/Rust for the radix lookup.

### 5. Build Sequence (Weekend-to-Flagship)

1. **Phase 1:** Docker Compose with 2 `llama-server` workers + dumb reverse proxy + Prometheus TTFT/TPOT tracking.
2. **Phase 2:** Implement the `internal/radix` tree and longest-prefix router with LRU eviction; benchmark Mode 1 vs. Mode 2.
3. **Phase 3:** Add speculative decoding (`-md` or `--spec-type ngram-simple`) and the adaptive $\alpha$ gate; benchmark Mode 3.
4. **Phase 4:** Cut a clean architecture diagram + 5-minute demo video showing the live Grafana TTFT drop.

For up-to-date guidance on configuring your local `llama-server` workers without tripping over removed flags like `--no-mmap` or `--mlock`, check out [llama.cpp Flags in 2026: What Old Tutorials Now Get Wrong](https://www.youtube.com/watch?v=DexA9YMCsQE), which walks through the current server defaults for GPU layers, context, KV cache, and multi-user serving.