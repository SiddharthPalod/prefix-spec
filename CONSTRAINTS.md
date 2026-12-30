# `prefix-spec` Workflow & Runtime Constraints

## Architecture Overview
`prefix-spec` is a single Go L7 inference proxy with four switchable modes (`--mode=l1|l2|l3|l4`):
- **l1 (Naive):** Stateless round-robin baseline.
- **l2 (Prefix-Spec):** Radix-tree prefix-aware routing + queue-depth scoring + adaptive speculative decoding gate ($\alpha$ threshold).
- **l3 (Tiered KV):** Global block-hash index + CPU/shared-pool KV offload (`vLLM + LMCache` on Colab T4, or `llama.cpp` slot staging).
- **l4 (Disaggregated PD):** Two-hop Prefill -> KV handoff -> Decode split over localhost / `/dev/shm` with transfer-latency profiling.

**Rule:** Do **not** rebuild KV-cache tensor storage or attention math in Go. Keep all proxy logic in the control plane (OpenAI-compatible HTTP/SSE + routing/gating/metrics).

## Execution Split (Strict $0 Budget)
1. **Local (Windows/WSL2) — Code Authoring & Git Only**
   - Develop, unit-test, and commit Go proxy (`cmd/proxy`, `internal/*`) and `bench/run_bench.go` locally.
   - Keep `deploy/docker-compose.yml` for reproducibility, but **do not assume Docker runs in Colab**.
2. **Google Colab (Free T4 GPU) — Model Execution & Benchmarks**
   - Clone repo, install Go in a notebook cell, and `go build` the proxy inside Colab.
   - Run `llama-server` (Phases 1–2) or `vLLM`/`LMCache` (Phases 3–4) directly as background processes (`nohup` / `subprocess`) bound to `127.0.0.1` ports—**never** invoke `docker compose` inside Colab.
   - Cache downloaded weights and write all benchmark CSVs/plots to Google Drive so ephemeral disconnects do not wipe runs.

## Default Models (Ungated, Same-Family)
- **Draft / Smoke-test:** `Qwen/Qwen2.5-0.5B-Instruct-GGUF` (`Q4_K_M`, ~400 MB)
- **Target worker:** `Qwen/Qwen2.5-Coder-3B-Instruct-GGUF` (`Q4_K_M`, ~2.0 GB)
- *Note:* Always pair same-family models when enabling speculative decoding (`-md`).

## Guardrails for Coding Agents
- **No paid cloud APIs** (no AWS/GCP/H100 rentals). Gemini API free tier is offline-only (prompt generation/grading), never a KV-cache worker.
- **`llama-server` flags:** Explicitly pass `--port`, `-fit off`, `-c 4096`, `--slots`, and `--metrics`. Do **not** pass removed flags (`--no-mmap`, `--mlock`).
- **VRAM discipline:** Free Colab T4 has ~16 GB VRAM. Keep worker replicas, context sizes, and concurrency caps conservative on L3/L4 to avoid OOMs.
- **Metrics:** Preserve the `mode` label (`l1|l2|l3|l4`) on all Prometheus metrics (`prefixspec_ttft_seconds`, `prefixspec_tpot_seconds`, etc.) across phases.