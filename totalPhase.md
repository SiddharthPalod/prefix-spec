Here is the exact **codebase blueprint** for `prefix-spec`—one Go repository, one shared OpenAI-compatible proxy shell, and **4 switchable router/engine modes (`--mode=l1|l2|l3|l4`)** so you never rewrite boilerplate between levels.

*(No `<FollowUp>` or `<ElicitationsGroup>` tags needed; jumping straight into the repo plan.)*

---

### 1. Repository Layout (Single Go Repo + Colab Notebooks)

```text
prefix-spec/
├── cmd/proxy/
│   └── main.go               # Parses --mode=l1|l2|l3|l4, starts HTTP/SSE server & Prometheus /metrics
├── internal/
│   ├── ingress/              # Shared OpenAI POST /v1/chat/completions handler + SSE stream parser
│   ├── worker/               # Health checks, active decode slots, pending prefill token counters
│   ├── router/
│   │   ├── router.go         # Common interface: SelectWorker(ctx, req) (Decision, error)
│   │   ├── l1_naive.go       # Stateless round-robin (baseline)
│   │   ├── l2_radix.go       # Compressed radix trie + load-vs-cache score + adaptive spec gate
│   │   ├── l3_tiered.go      # Shared KV pool metadata index + cache-miss offload/restore hook
│   │   └── l4_disagg.go      # Prefill worker -> KV handoff -> Decode worker pipeline
│   ├── radix/                # In-memory compressed trie (token-block hashes -> worker IDs + LRU)
│   ├── spec/                 # Rolling acceptance-rate (alpha) tracker + adaptive draft window gate
│   └── metrics/              # Prometheus collectors (TTFT, TPOT, hit %, alpha, queue depth)
├── deploy/
│   ├── docker-compose.yml    # Local $0 setup (2-4 llama-server containers + proxy + Prom + Grafana)
│   ├── prometheus.yml
│   └── grafana/              # Single dashboard JSON comparing mode="l1|l2|l3|l4"
├── colab/
│   ├── l2_l3_vllm_lmcache.ipynb  # Free T4: vLLM + LMCache CPU offload benchmarks
│   └── l4_pd_split.ipynb         # Free T4: 2-process Prefill/Decode split over /dev/shm or localhost
└── bench/
    ├── gen_traces.py         # Generates realistic multi-turn agent JSONL traces (shared system/tools)
    └── run_bench.go          # Replays identical traces against --mode=l1|l2|l3|l4, dumps CSV/Markdown

```

---

### 2. Core Interface (How All 4 Modes Plug Into One Proxy)

Every mode implements the exact same contract so `internal/ingress` and `internal/metrics` stay untouched:

```go
type Mode string // "l1" | "l2" | "l3" | "l4"

type RouteDecision struct {
    TargetWorker  string // For l1-l3: single worker. For l4: prefill worker first.
    DecodeWorker  string // Used only in l4 after prefill handoff
    MatchedTokens int    // Longest warm prefix hit found in radix/global index
    EnableSpec    bool   // Adaptive speculation gate output
    DraftK        int    // Dynamic lookahead window (0 if bypassed)
}

type Router interface {
    Select(ctx context.Context, promptHashes []uint64, sessionID string) (RouteDecision, error)
    ReportOutcome(sessionID string, workerID string, accepted, drafted int, hitTokens int)
}

```

---

### 3. Level-by-Level Implementation Plan

* **Phase 1 — Shared Shell + `l1_naive.go` (Local Docker, $0)**
* Wire `POST /v1/chat/completions` streaming pass-through to 2–3 local `llama-server` containers.
* Measure **TTFT** (time from request start to first SSE chunk) and **TPOT** (median gap between subsequent chunks).
* Build `bench/run_bench.go` to replay a fixed 10-turn agent trace (2k–4k shared system/tool prefix) and lock in your baseline numbers.


* **Phase 2 — `l2_radix.go` + `spec/` (Local Docker, $0)**
* Chunk incoming prompts into fixed blocks (e.g., 16 or 32 tokens) and hash each prefix block into `internal/radix`.
* Score candidate workers with a tunable trade-off:

$$\text{Score}(w) = \text{PrefixMatchTokens}(w) - \lambda \cdot \text{ActivePrefillQueue}(w)$$


* Add `internal/spec`: track a sliding window of acceptance rate $\alpha = \text{accepted} / \text{drafted}$ per session. If $\alpha < 0.5$ or active VRAM/concurrency crosses your cap, set `EnableSpec = false` (`DraftK = 0`) for the next turn.


* **Phase 3 — `l3_tiered.go` (Local `tmpfs` or Colab T4 + LMCache)**
* Add a global metadata index mapping prefix block hashes to **Tier 1 (Worker VRAM)** or **Tier 2 (Shared CPU RAM / disk pool)**.
* On a **Tier 1 miss / Tier 2 hit**: pull the warm KV state into the least-loaded worker (`--slot-save-path` on a shared Docker `tmpfs` volume locally, or `vLLM + LMCache` on Colab T4) instead of recomputing the prefill from scratch.
* Benchmark what happens when the total working set of concurrent agent sessions exceeds a single worker's KV capacity.


* **Phase 4 — `l4_disagg.go` (Colab T4, 2 Small Processes)**
* Split your worker pool into **Prefill workers** (`max_tokens=1`) and **Decode workers**.
* Intercept every request in two hops: `Select()` sends the prompt to a Prefill worker → exports/transfers the KV state over localhost/`/dev/shm` → hands off to a Decode worker to stream tokens.
* Log **`kv_transfer_ms`** as its own Prometheus histogram so you can directly plot the break-even point where transfer latency outweighs prefill/decode isolation.



---

### 4. Exact Execution Order

1. Finish **Phase 1 + Phase 2** locally on WSL2/Docker first (zero Colab dependency, immediately usable benchmark repo).
2. Run **Phase 3** in `colab/l2_l3_vllm_lmcache.ipynb` once the proxy interface and trace generator are frozen.
3. Run **Phase 4** in `colab/l4_pd_split.ipynb` and export all four Prometheus runs into one Grafana comparison JSON committed to `deploy/grafana/`.