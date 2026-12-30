Here is the standalone engineering spec for **Phase 2: Radix-Tree Prefix Routing + Adaptive Speculative Decoding Gate (`--mode=l2`)**.

Phase 2 is where `prefix-spec` stops being a stateless reverse proxy and becomes an actual inference control plane: it tracks *which* worker holds *which* warm KV prefix, scores cache affinity against queue depth, and dynamically gates speculative decoding based on acceptance rate ($\alpha$).

---

### 1. Project Scope & Goals

* **Deliverable:** `l2_radix.go` + `internal/radix` + `internal/spec`, wired into the existing `Router` interface without touching `internal/ingress`.
* **Non-Goals in Phase 2:** No cross-node KV offload/restore (`l3`) and no Prefill/Decode split (`l4`). Keep prefix tracking in-memory at the proxy layer.
* **Exit Criteria:** Replaying the same multi-turn agent trace from Phase 1 shows **higher prefix hit rate**, **lower p95 TTFT on turns 2+**, and **no throughput collapse on high-entropy/low-acceptance turns**.

---

### 2. Core Components & Code Layout

```text
internal/
├── radix/
│   ├── tree.go            # Compressed prefix trie: block hash chains -> worker affinity + LRU
│   └── block.go           # Fixed-size token/message block hashing (e.g., 16- or 32-token chunks)
├── router/
│   └── l2_radix.go        # Longest-prefix lookup + load-vs-cache scoring + stickiness
└── spec/
    └── gate.go            # Per-session rolling acceptance rate (alpha) & dynamic DraftK gate

```

#### Critical Detail 1: Prefix Block Hashing & Drift Guard

* **Chunking:** Hash canonicalized prompt prefixes in fixed blocks (e.g., 16 or 32 tokens; if you don't have a tokenizer hook on the proxy yet, normalize message roles/tool schemas and hash cumulative message turns as a v0.2 approximation, then swap to token-ID hashes).
* **Eviction sync:** Workers can evict KV blocks independently under memory pressure, so treat the radix tree as **hints, not ground truth**. Attach an LRU timestamp per `(node, workerID)` edge and decay stale entries when a worker reports cache misses or slot resets.
* **Watch out for explicit-slot bugs:** In `llama.cpp` server workflows, pinning explicit slot IDs can behave differently from automatic slot scheduling on prompt-cache restore paths—verify cache reuse via observed TTFT / prompt-eval token counts rather than assuming a pin worked.

#### Critical Detail 2: Cache-vs-Queue Scoring (`l2_radix.go`)

Pure cache affinity causes **hot replicas**; pure queue balancing causes **cache thrashing**. Score each healthy worker $w$ with:


$$\text{Score}(w) = \beta \cdot \frac{\text{MatchedPrefixBlocks}(w)}{\text{TotalBlocks}} - \lambda \cdot \text{NormalizedQueueDepth}(w)$$

* `NormalizedQueueDepth(w)` combines `inflight_requests` + `llamacpp:requests_deferred` (from Phase 1).
* Expose $\beta$ and $\lambda$ as CLI/config flags so you can sweep the TTFT-vs-queueing frontier in benchmarks.

#### Critical Detail 3: Adaptive Speculative Gate (`spec/gate.go`)

Speculative decoding accelerates generation when draft predictions match the target model, but pushing draft depth too far or running on poor fits can hurt net speed.

* Track a sliding window of acceptance rate $\alpha = \text{accepted\_tokens} / \text{drafted\_tokens}$ per `sessionID` (and global fallback).
* **Policy rules:**
* If $\alpha < 0.45$ over the last $N$ turns → set `EnableSpec = false`, `DraftK = 0` (bypass speculation).
* If $0.45 \le \alpha < 0.70$ → clamp `DraftK` to a small conservative window (e.g., `2–4`).
* If $\alpha \ge 0.70$ and worker queue is healthy → allow higher `DraftK` (bounded by server config).


* In `llama.cpp` (`llama-server`), `--spec-type` supports draft models as well as draftless/n-gram modes (e.g., `ngram-simple` / `ngram-cache` / `ngram-mod`)—use n-gram self-speculation for deterministic CPU runs and a matched draft model when GPU/VRAM headroom allows.

---

### 3. Prometheus Metrics Additions (Phase 2)

Keep all Phase 1 metrics with `mode="l2"`, and add:

| Metric Name | Type | Labels | Purpose |
| --- | --- | --- | --- |
| `prefixspec_prefix_hit_ratio` | Histogram | `mode`, `worker` | `matched_tokens / prompt_tokens` per request |
| `prefixspec_radix_lookup_seconds` | Histogram | `mode` | Proxy routing overhead (target `< 2 ms`) |
| `prefixspec_spec_acceptance_ratio` | Gauge/Histogram | `mode`, `session_bucket` | Rolling $\alpha$ observed by the gate |
| `prefixspec_spec_gate_bypass_total` | Counter | `mode`, `reason` | Low-alpha / high-queue speculation skips |

---

### 4. Benchmark Matrix (Prove L2 Beats L1—and Where It Doesn't)

Replay the **exact same** `bench/gen_traces.py` dataset from Phase 1 under `l1` vs. `l2`:

1. **Shared-prefix multi-turn agents** (20 sessions × 5 turns): Expect big p95 TTFT drop and higher cache hit ratio.
2. **High-concurrency burst** (skewed to 1 hot prefix): Verify $\lambda$ prevents one worker from turning into a 30s queue bottleneck.
3. **Mixed workload** (JSON/code tool calls + open-ended prose): Compare static speculation vs. `spec/gate.go` on TPOT and wasted draft work.

---

### 5. Build Checklist (2–3 Days)

1. Implement `internal/radix/block.go` and `tree.go` with unit tests for longest-prefix match, LRU eviction, and concurrent read/write safety.
2. Implement `l2_radix.go` using `ReportOutcome()` to update edge freshness and worker load signals.
3. Implement `spec/gate.go` with hysteresis (preventing rapid `on/off` flapping between consecutive turns).
4. Run the 3-scenario A/B sweep against `results_l1.csv`, commit `results_l2.csv` + Grafana diff, and tag `v0.2.0-l2-radix-spec`.