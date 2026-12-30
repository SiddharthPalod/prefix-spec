#!/usr/bin/env python3
"""Generate clean TTFT/TPOT plots from prefix-spec benchmark CSVs."""

import argparse
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt


def load_csv(path: Path) -> list[dict]:
    rows = []
    with path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            if row.get("status") != "ok":
                continue
            rows.append(
                {
                    "session_id": row["session_id"],
                    "turn": int(row["turn"]),
                    "ttft_ms": float(row["ttft_ms"]),
                    "tpot_ms": float(row["tpot_ms"]),
                    "total_ms": float(row["total_ms"]),
                    "output_tokens": int(row["output_tokens"]),
                }
            )
    return rows


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = (p / 100.0) * (len(s) - 1)
    lo = int(idx)
    hi = min(lo + 1, len(s) - 1)
    frac = idx - lo
    return s[lo] * (1.0 - frac) + s[hi] * frac


def plot_single(rows: list[dict], title: str, out_path: Path) -> None:
    by_session: dict[str, list[dict]] = defaultdict(list)
    by_turn: dict[int, list[float]] = defaultdict(list)

    for r in rows:
        by_session[r["session_id"]].append(r)
        by_turn[r["turn"]].append(r["ttft_ms"])

    fig, axes = plt.subplots(1, 2, figsize=(13, 4.8), dpi=150)

    # Panel 1: Per-session TTFT across turns
    for sid in sorted(by_session):
        pts = sorted(by_session[sid], key=lambda x: x["turn"])
        axes[0].plot(
            [p["turn"] for p in pts],
            [p["ttft_ms"] / 1000.0 for p in pts],
            marker="o",
            linewidth=1.5,
            alpha=0.8,
            label=sid.replace("agent-session-", "s"),
        )
    axes[0].set_title(f"{title} — TTFT per Turn")
    axes[0].set_xlabel("Turn")
    axes[0].set_ylabel("TTFT (seconds)")
    axes[0].set_xticks(sorted(by_turn))
    axes[0].grid(True, linestyle="--", alpha=0.35)
    axes[0].legend(ncol=2, fontsize=8, frameon=False)

    # Panel 2: p50 vs p95 TTFT per turn
    turns = sorted(by_turn)
    p50s = [percentile(by_turn[t], 50) / 1000.0 for t in turns]
    p95s = [percentile(by_turn[t], 95) / 1000.0 for t in turns]

    width = 0.35
    x = list(range(len(turns)))
    axes[1].bar([i - width / 2 for i in x], p50s, width=width, label="p50 TTFT (s)", color="#3b82f6")
    axes[1].bar([i + width / 2 for i in x], p95s, width=width, label="p95 TTFT (s)", color="#ef4444")
    axes[1].set_title(f"{title} — p50 vs p95 TTFT by Turn")
    axes[1].set_xlabel("Turn")
    axes[1].set_ylabel("TTFT (seconds)")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([str(t) for t in turns])
    axes[1].grid(True, axis="y", linestyle="--", alpha=0.35)
    axes[1].legend(frameon=False)

    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def plot_comparison(datasets: list[tuple[str, list[dict]]], out_path: Path) -> None:
    labels = [name for name, _ in datasets]
    p50_ttft = [percentile([r["ttft_ms"] for r in rows], 50) / 1000.0 for _, rows in datasets]
    p95_ttft = [percentile([r["ttft_ms"] for r in rows], 95) / 1000.0 for _, rows in datasets]
    p50_tpot = [percentile([r["tpot_ms"] for r in rows], 50) for _, rows in datasets]
    p95_tpot = [percentile([r["tpot_ms"] for r in rows], 95) for _, rows in datasets]

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), dpi=150)
    x = list(range(len(labels)))
    width = 0.35

    axes[0].bar([i - width / 2 for i in x], p50_ttft, width=width, label="p50 TTFT (s)", color="#3b82f6")
    axes[0].bar([i + width / 2 for i in x], p95_ttft, width=width, label="p95 TTFT (s)", color="#ef4444")
    axes[0].set_title("TTFT Comparison (p50 vs p95)")
    axes[0].set_ylabel("Seconds (log scale)")
    axes[0].set_yscale("log")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels)
    axes[0].grid(True, axis="y", linestyle="--", alpha=0.35)
    axes[0].legend(frameon=False)

    axes[1].bar([i - width / 2 for i in x], p50_tpot, width=width, label="p50 TPOT (ms)", color="#10b981")
    axes[1].bar([i + width / 2 for i in x], p95_tpot, width=width, label="p95 TPOT (ms)", color="#f59e0b")
    axes[1].set_title("TPOT Comparison (p50 vs p95)")
    axes[1].set_ylabel("Milliseconds")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(labels)
    axes[1].grid(True, axis="y", linestyle="--", alpha=0.35)
    axes[1].legend(frameon=False)

    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot prefix-spec benchmark CSV results.")
    parser.add_argument("--csv", type=Path, help="Path to single results CSV")
    parser.add_argument("--compare", nargs="+", help="List of label=path pairs for comparison bar chart")
    parser.add_argument("--out", type=Path, required=True, help="Output PNG path")
    parser.add_argument("--title", type=str, default="Phase 1 (L1 Round-Robin)", help="Plot title prefix")
    args = parser.parse_args()

    if args.compare:
        datasets = []
        for item in args.compare:
            label, raw_path = item.split("=", 1)
            rows = load_csv(Path(raw_path))
            if not rows:
                raise SystemExit(f"No successful rows found in {raw_path}")
            datasets.append((label, rows))
        plot_comparison(datasets, args.out)
        print(f"Saved comparison plot to {args.out}")
        return

    if not args.csv:
        raise SystemExit("Either --csv or --compare must be provided")

    rows = load_csv(args.csv)
    if not rows:
        raise SystemExit(f"No successful rows found in {args.csv}")

    plot_single(rows, args.title, args.out)
    print(f"Saved plot to {args.out}")


if __name__ == "__main__":
    main()
