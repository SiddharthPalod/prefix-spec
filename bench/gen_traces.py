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


def generate_traces(sessions: int, turns: int, prefix_words: int, max_tokens: int, distinct_prefixes: int = 1) -> list[dict]:
    prefixes = [build_shared_system_prompt(prefix_words, p) for p in range(max(1, distinct_prefixes))]
    records = []

    for s in range(sessions):
        session_id = f"agent-session-{s + 1:03d}"
        history = [{"role": "system", "content": prefixes[s % len(prefixes)]}]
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

        records.append({"session_id": session_id, "turns": session_turns})

    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate multi-turn agent traces for prefix-spec.")
    parser.add_argument("--sessions", type=int, default=20, help="Number of concurrent agent sessions")
    parser.add_argument("--turns", type=int, default=5, help="Sequential turns per session")
    parser.add_argument("--prefix-words", type=int, default=1300, help="Approx words in shared system prompt (~1700 tokens)")
    parser.add_argument("--max-tokens", type=int, default=128, help="Max tokens per turn")
    parser.add_argument("--distinct-prefixes", type=int, default=1, help="Number of distinct system prefixes (>1 triggers KV capacity overflow)")
    parser.add_argument("--output", type=Path, default=Path("bench/out/traces.jsonl"), help="Output JSONL path")
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    records = generate_traces(args.sessions, args.turns, args.prefix_words, args.max_tokens, args.distinct_prefixes)
    with args.output.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    print(f"Wrote {len(records)} sessions ({args.turns} turns each) to {args.output}")


if __name__ == "__main__":
    main()
