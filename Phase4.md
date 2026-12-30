Here is the standalone engineering spec for **Phase 4: Disaggregated Prefill–Decode (PD) Routing & KV Handoff (`--mode=l4`)**.

Phase 4 is the capstone—and the most honest systems test in the series. In **L1–L3**, a single worker owns both **prefill** (compute-bound prompt ingestion) and **decode** (memory-bandwidth-bound token generation). In **L4**, you split those roles across separate worker pools and measure the exact **KV-transfer tax** that decides whether disaggregation actually wins or backfires.

---

### 1. Project Scope & Goals

* **Deliverable:** `l4_disagg.go` + `internal/pd/` (two-hop request coordinator, handoff lease/timeout handling, and pluggable KV transport abstraction) inside `colab/l4_pd_split.ipynb` (plus a mock/local transport harness for unit tests).
* **Non-Goals in Phase 4:** Real InfiniBand/RoCE RDMA hardware (not available at $0). Focus on **protocol correctness, tail-latency isolation, and break-even profiling** over localhost / shared memory (`/dev/shm`) or engine-native KV connectors.
* **Exit Criteria:** A reproducible 4-mode sweep (`l1`, `l2`, `l3`, `l4`) showing **where L4 isolates decode TPOT from heavy prefill spikes**—and **the exact prompt-length/concurrency threshold where transfer overhead makes L4 lose to L2/L3**.

---

### 2. Core Components & Code Layout

```text
internal/
├── pd/
│   ├── coordinator.go     # Orchestrates Hop 1 (Prefill) -> KV transfer -> Hop 2 (Decode)
│   ├── transport.go       # Interface: TransferKV(ctx, reqID, srcWorker, dstWorker, meta)
│   ├── shm_transport.go   # Local /dev/shm or staged-artifact handoff (benchmarks transfer cost)
│   └── lease.go           # Prevents orphaned KV blocks if decode worker dies or times out
├── router/
│   └── l4_disagg.go       # Separate pool selectors: prefill pool (queue/TTFT) & decode pool (ITL/slots)
└── ingress/               # Reused unchanged; records end-to-end vs. handoff timing

```

#### Critical Detail 1: Two-Hop Execution Semantics (`coordinator.go`)

1. **Prefill hop (`max_tokens=1` or prefill-only endpoint):** Route to the least-loaded prefill worker with best prefix match. Compute the prompt's KV blocks and obtain a KV handle/manifest.
2. **Transfer / handoff step:** Move KV state from prefill worker to decode worker (or stage via shared memory/connector). Enforce a hard `handoff_timeout`; if it expires, fail over to a direct recompute on the decode worker instead of hanging the client stream.
3. **Decode hop (SSE stream):** Attach the hydrated KV state to a decode worker with free generation slots and stream tokens back to `internal/ingress`.

#### Critical Detail 2: Why Your $0 Benchmark Will Expose the Real Tradeoff

* **Prefill interference disappears:** A massive 8k-token RAG/tool prompt hitting the prefill pool won't stall active token generation on the decode pool.
* **Serialization / wire tax shows up immediately:** On a single Colab T4 or Docker bridge, moving KV tensors across processes (instead of NVLink/RDMA/NIXL) adds **serialization + copy + PCIe/host bounce** latency. Short prompts will almost certainly **lose** to L2/L3; long-context, high-concurrency agent bursts are where you test for crossover.
* **Capacity asymmetry:** Decode workers need enough KV headroom for concurrent sequences; prefill workers need fast compute throughput without starving decode batching.

---

### 3. Prometheus Metrics Additions (Phase 4)

Keep Phase 1–3 metrics with `mode="l4"`, and add:

| Metric Name | Type | Labels | Purpose |
| --- | --- | --- | --- |
| `prefixspec_pd_handoff_seconds` | Histogram | `mode`, `transport` | Time between prefill completion and decode start |
| `prefixspec_pd_kv_bytes_transferred` | Counter | `mode`, `transport` | Volume of KV state moved per request |
| `prefixspec_pd_fallback_total` | Counter | `mode`, `reason` (`timeout`, `oom`, `peer_err`) | Recomputes triggered when handoff fails |
| `prefixspec_decode_pool_utilization` | Gauge | `worker` | Active decode slots vs. capacity |

---

### 4. Benchmark Matrix (The Final Comparison)

Run the **same trace generator** (`bench/gen_traces.py`) across `l1`, `l2`, `l3`, and `l4` on three regimes:

1. **Short-context chat / light tool calls:** Expect **L2/L3 > L4** (handoff overhead dominates).
2. **Long-context bursty prefills + steady streams:** Check whether **L4** stabilizes p99 TPOT/ITL while L1/L2 jitter.
3. **Memory-pressure sweep (context length × concurrency):** Plot the **crossover curve** of `TTFT`, `TPOT`, and `tokens/sec/worker` across all four modes.

---

### 5. Build Checklist (3–5 Days)

1. Implement `internal/pd/transport.go` and `lease.go` with tests covering prefill failure, transfer timeout, and decode cancellation.
2. Wire `l4_disagg.go` into `cmd/proxy/main.go` with explicit `--prefill-workers` and `--decode-workers` flags.
3. Run `colab/l4_pd_split.ipynb` on a free T4 using small models that fit cleanly in VRAM alongside two roles.
4. Export the unified `l1 | l2 | l3 | l4` Grafana JSON to `deploy/grafana/`, commit `bench/results_l4.csv` + crossover notes, and tag `v0.4.0-l4-disagg`.