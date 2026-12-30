Here is the standalone engineering spec for **Phase 3: Tiered / Distributed KV-Cache Offloading & Pool Routing (`--mode=l3`)**.

Phase 3 solves the exact failure mode that breaks **Phase 2 (`l2_radix.go`)**: when the working set of active multi-turn agent prefixes outgrows worker KV capacity (VRAM/slots), pure radix routing is forced to evict and recompute from scratch—or pile traffic onto one hot replica. In **L3**, cold KV state is offloaded to a **Tier 2/3 pool** (CPU RAM, shared `tmpfs`/SSD, or a standalone KV server) so *any* healthy worker can hydrate it without re-running full prefill.

---

### 1. Project Scope & Goals

* **Deliverable:** `l3_tiered.go` + `internal/kvpool/` (a global prefix-block metadata registry + lease/eviction tracker) + a dual-backend benchmark story:
1. **Local `$0` path (`llama.cpp` workers):** Shared `tmpfs`/NVMe slot-offload staging + proxy-managed restore/admission control (keeping in mind `llama.cpp` explicit-slot vs. automatic-slot restore caveats).
2. **GPU Colab T4 path (production-grade):** **vLLM v1 + LMCache** (in-process `LMCacheConnectorV1` CPU offload or multi-process `LMCacheMPConnector` / `kv_offloading_backend` pool).


* **Non-Goals in Phase 3:** No Prefill/Decode disaggregation (`l4`) and no RDMA/NIXL tensor streaming.
* **Exit Criteria:** Under **cache-thrash / capacity-exceeded** agent traces, `--mode=l3` maintains higher effective prefix reuse and lower p95 TTFT than `--mode=l2`—**and** survives worker restarts without losing warm Tier-2 state (the exact edge where process-local caches reset to cold).

---

### 2. Core Components & Code Layout

```text
internal/
├── kvpool/
│   ├── index.go           # Global block-hash -> (tier, worker_id, size_bytes, last_used, lease)
│   ├── policy.go          # Tier promotion/demotion, LRU + pin/lease retention, admission caps
│   └── backend.go         # Interface: Lookup(hashes), Stage(workerID, hashes), Offload(workerID)
├── router/
│   └── l3_tiered.go       # Multi-tier scorer (L1 hot GPU/slot > L2 shared CPU/MP > recompute)
└── ingress/               # Reused unchanged; adds kv_hydrate_ms hook around upstream call

```

#### Critical Detail 1: Tiered Scoring & Admission Control (`l3_tiered.go`)

Don't blindly hydrate *every* miss—loading gigabytes of KV blocks over PCIe/host memory can stall active decodes or saturate write buffers. Score candidate workers $w$ using **tier-aware cost**:

$$\text{Score}(w) = \underbrace{\beta_1 \cdot H_{\text{hot}}(w)}_{\text{in-worker cache}} + \underbrace{\beta_2 \cdot H_{\text{tier2}}(w)}_{\text{CPU/shared pool hit}} - \underbrace{\lambda \cdot Q(w)}_{\text{queue depth}} - \underbrace{\gamma \cdot T_{\text{load}}(w)}_{\text{hydrate penalty}}$$

* **Admission cap (`max_load_tokens` / budget):** Gate hydration when host/CPU write occupancy is saturated (mirroring vLLM's CPU cache usage/lease pressure guards) so background copies don't starve foreground TTFT.
* **Leases / pinning:** Pin active multi-turn session prefixes briefly while in-flight so concurrent turns don't evict a block mid-handoff.

#### Critical Detail 2: Two Concrete Backends (Zero Duplicate Proxy Code)

1. **Colab T4 (`vLLM v1 + LMCache`):**
* Configure chunked KV blocks (e.g., chunk size `256` or your workload's block size) with **CPU offloading** (`local_cpu` / `max_local_cpu_size`) or **multi-process (MP) mode** so the cache outlives a single worker process.
* Notice the architectural win you already know from **SidDB/SidKafka**: separating **storage ownership** from **compute workers** is the exact same durability/restart boundary as externalizing state out of a replica.


2. **Local Docker (`llama.cpp` + `tmpfs`):**
* Mount a shared `tmpfs` volume for `--slot-save-path` / artifact staging, and explicitly validate whether your build's slot-restore path actually reuses cached prefixes (since `llama.cpp` explicit-slot selection has historically had prompt-cache restore discrepancies vs. automatic slot scheduling). Always verify via prompt-eval timing, not logs alone.



---

### 3. Prometheus Metrics Additions (Phase 3)

Keep Phase 1–2 metrics with `mode="l3"`, and add:

| Metric Name | Type | Labels | Purpose |
| --- | --- | --- | --- |
| `prefixspec_kv_tier_hits_total` | Counter | `mode`, `tier` (`gpu_slot`, `cpu_pool`, `miss`) | Proves where warm prefixes were served from |
| `prefixspec_kv_hydrate_seconds` | Histogram | `mode`, `tier` | Time spent loading Tier-2 KV blocks before first token |
| `prefixspec_kv_offload_bytes` | Gauge/Counter | `mode`, `backend` | Resident/offloaded KV footprint & churn |
| `prefixspec_kv_admission_drops_total` | Counter | `mode`, `reason` (`pressure`, `budget`) | Tracks backpressure when offload/load queues saturate |

---

### 4. Benchmark Matrix (Prove L3 Beats L2—and Find the Cliff)

Replay the same agent trace suite with **two stress tests** that `l2` loses:

1. **Working-Set Overflow:** Total unique prefix tokens across concurrent sessions exceeds single-worker/GPU KV capacity. Compare `l2` (evict + recompute) vs. `l3` (CPU/shared pool reuse) on p95 TTFT and total job completion time.
2. **Restart / Failover Survival:** Restart one worker mid-sweep. Verify `l2` falls back to cold prefill spikes while `l3` (MP/external pool) recovers warm hits faster.
3. **Contention Cliff:** Push concurrent uncached + cached requests until hydration/copy queues saturate—plot the exact point where `T_load` erases the prefix win.

---

### 5. Build Checklist (3–4 Days)

1. Implement `internal/kvpool/index.go` and `policy.go` (thread-safe block registry, TTL/LRU eviction, lease pinning, unit tests).
2. Wire `l3_tiered.go` to query `kvpool` before falling back to `l2` radix heuristics.
3. Run `colab/l2_l3_vllm_lmcache.ipynb` on a free T4 (comparing GPU-only prefix cache vs. CPU offload vs. MP pool across overflow & restart tests).
4. Commit `bench/results_l3.csv` + Grafana tier-hit/TTFT panel, and tag `v0.3.0-l3-tiered-kv`.