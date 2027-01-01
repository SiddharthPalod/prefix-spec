#!/usr/bin/env python3
"""Generate deterministic multi-turn agent JSONL traces with a shared system/tool prefix."""

import argparse
import json
from pathlib import Path

TOOL_SPEC = {
    "tools": [
        {
            "name": "read_file",
            "description": "Read file contents by path and optional line range.",
            "parameters": {"path": "string", "start_line": "integer", "end_line": "integer"},
        },
        {
            "name": "search_code",
            "description": "Search repository files using regex patterns.",
            "parameters": {"query": "string", "glob": "string"},
        },
        {
            "name": "run_tests",
            "description": "Execute unit tests for a target package.",
            "parameters": {"package": "string", "verbose": "boolean"},
        },
    ]
}

TURN_PROMPTS = [
    "Inspect the HTTP ingress handler and list how SSE chunks are flushed.",
    "Check the router interface and verify how round-robin selects healthy workers.",
    "Review the Prometheus metric names and labels for TTFT and TPOT.",
    "Explain how client disconnect cancellation propagates to the upstream worker.",
    "Summarize the bottleneck when multi-turn sessions bounce across workers.",
]


def build_shared_system_prompt(target_words: int, prefix_id: int = 0) -> str:
    header = (
        f"[Workspace Profile #{prefix_id + 1:02d}] "
        "You are a senior systems engineer reviewing an L7 LLM inference proxy.\n"
        "Follow these strict invariants, tool schemas, and architectural constraints.\n\n"
        f"Tool Definitions:\n{json.dumps(TOOL_SPEC, indent=2)}\n\n"
        "Repository Guidelines:\n"
    )
    rule_block = (
        "- Never buffer SSE responses in memory; flush each data line immediately.\n"
        "- Preserve mode labels (l1, l2, l3, l4) on all Prometheus metrics.\n"
        "- Propagate request context cancellation to upstream llama-server workers.\n"
        "- Keep router selection decoupled from HTTP transport details.\n"
    )
    parts = [header]
    word_count = len(header.split())
    idx = 0
    while word_count < target_words:
        line = f"[P{prefix_id + 1:02d}-Rule {idx + 1:03d}] {rule_block}"
        parts.append(line)
        word_count += len(line.split())
        idx += 1
    return "".join(parts)


def generate_traces(
    sessions: int,
    turns: int,
    prefix_words: int,
    max_tokens: int,
    distinct_prefixes: int = 1,
    workload: str = "uniform",
    short_prefix_words: int = 150,
    burst_max_tokens: int = 16,
    burst_ratio: float = 0.35,
) -> list[dict]:
    if workload == "mixed-burst":
        return _generate_mixed_burst(
            sessions=sessions,
            turns=turns,
            long_prefix_words=prefix_words,
            short_prefix_words=short_prefix_words,
            short_max_tokens=max_tokens,
            burst_max_tokens=burst_max_tokens,
            distinct_prefixes=distinct_prefixes,
            burst_ratio=burst_ratio,
        )

    prefixes = [build_shared_system_prompt(prefix_words, p) for p in range(max(1, distinct_prefixes))]
    records = []

    for s in range(sessions):
        session_id = f"agent-session-{s + 1:03d}"
        records.append(
            _build_session(session_id, prefixes[s % len(prefixes)], turns, max_tokens, workload="uniform")
        )

    return records


def _build_session(session_id: str, system_prompt: str, turns: int, max_tokens: int, workload: str) -> dict:
    history = [{"role": "system", "content": system_prompt}]
    session_turns = []

    for t in range(turns):
        user_msg = f"[Session {session_id} | Turn {t + 1}] {TURN_PROMPTS[t % len(TURN_PROMPTS)]}"
        history.append({"role": "user", "content": user_msg})
        session_turns.append(
            {
                "turn": t + 1,
                "max_tokens": max_tokens,
                "messages": [dict(m) for m in history],
            }
        )
        assistant_stub = (
            f"Acknowledged turn {t + 1} for {session_id}. "
            "Verified streaming SSE path, atomic round-robin selection, and Prometheus metric labels."
        )
        history.append({"role": "assistant", "content": assistant_stub})

    return {"session_id": session_id, "workload": workload, "turns": session_turns}


def _generate_mixed_burst(
    sessions: int,
    turns: int,
    long_prefix_words: int,
    short_prefix_words: int,
    short_max_tokens: int,
    burst_max_tokens: int,
    distinct_prefixes: int,
    burst_ratio: float,
) -> list[dict]:
    n_burst = max(1, int(round(sessions * max(0.05, min(0.95, burst_ratio)))))
    n_short = max(1, sessions - n_burst)

    long_prefixes = [build_shared_system_prompt(long_prefix_words, p) for p in range(max(1, distinct_prefixes))]
    short_prefix = build_shared_system_prompt(short_prefix_words, 0)

    short_recs = [
        _build_session(f"short-decode-{i + 1:03d}", short_prefix, turns, short_max_tokens, "short_decode")
        for i in range(n_short)
    ]
    burst_recs = [
        _build_session(
            f"long-prefill-{i + 1:03d}",
            long_prefixes[i % len(long_prefixes)],
            turns,
            burst_max_tokens,
            "long_prefill",
        )
        for i in range(n_burst)
    ]

    # Interleave steady short decode streams with sudden long-context prefill bursts.
    records = []
    si, bi = 0, 0
    while si < len(short_recs) or bi < len(burst_recs):
        for _ in range(2):
            if si < len(short_recs):
                records.append(short_recs[si])
                si += 1
        if bi < len(burst_recs):
            records.append(burst_recs[bi])
            bi += 1
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate multi-turn agent traces for prefix-spec.")
    parser.add_argument("--sessions", type=int, default=20, help="Number of concurrent agent sessions")
    parser.add_argument("--turns", type=int, default=5, help="Sequential turns per session")
    parser.add_argument("--prefix-words", type=int, default=1300, help="Approx words in shared system prompt (~1700 tokens)")
    parser.add_argument("--max-tokens", type=int, default=128, help="Max tokens per turn (or short stream max tokens in mixed-burst)")
    parser.add_argument("--distinct-prefixes", type=int, default=1, help="Number of distinct system prefixes (>1 triggers KV capacity overflow)")
    parser.add_argument("--workload", choices=["uniform", "mixed-burst"], default="uniform", help="Trace workload profile")
    parser.add_argument("--short-prefix-words", type=int, default=150, help="Short stream prompt words in mixed-burst mode")
    parser.add_argument("--burst-max-tokens", type=int, default=16, help="Long-prefill burst max tokens in mixed-burst mode")
    parser.add_argument("--burst-ratio", type=float, default=0.35, help="Fraction of sessions that are long-prefill bursts")
    parser.add_argument("--output", type=Path, default=Path("bench/out/traces.jsonl"), help="Output JSONL path")
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    records = generate_traces(
        args.sessions,
        args.turns,
        args.prefix_words,
        args.max_tokens,
        args.distinct_prefixes,
        workload=args.workload,
        short_prefix_words=args.short_prefix_words,
        burst_max_tokens=args.burst_max_tokens,
        burst_ratio=args.burst_ratio,
    )
    with args.output.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    print(f"Wrote {len(records)} sessions ({args.turns} turns each, workload={args.workload}) to {args.output}")


if __name__ == "__main__":
    main()
