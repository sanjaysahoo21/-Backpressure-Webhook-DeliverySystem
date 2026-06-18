import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path

os.environ.setdefault("MPLBACKEND", "Agg")
os.environ.setdefault("MPLCONFIGDIR", str(Path(".matplotlib-cache").resolve()))

import matplotlib.pyplot as plt


def load_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def plot_strategy(rows: list[dict[str, str]], strategy: str, output_dir: Path) -> Path:
    grouped: dict[str, list[tuple[int, int]]] = defaultdict(list)
    first_ts = min(int(row["ts"]) for row in rows)
    for row in rows:
        if row["strategy"] != strategy:
            continue
        grouped[row["subscriber_id"]].append((int(row["ts"]) - first_ts, int(row["queue_depth"])))

    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / f"{strategy}_queue_depth.png"
    plt.figure(figsize=(9, 4.8))
    for subscriber_id, points in sorted(grouped.items()):
        points.sort()
        xs = [point[0] for point in points]
        ys = [point[1] for point in points]
        plt.plot(xs, ys, marker="o", linewidth=1.8, label=subscriber_id)
    plt.title(f"Queue depth over time: {strategy}")
    plt.xlabel("Seconds since start")
    plt.ylabel("In-memory queue depth")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(output)
    plt.close()
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate queue-depth plots from dispatcher CSV logs.")
    parser.add_argument("--input", default="results/sample_queue_depths.csv")
    parser.add_argument("--output-dir", default="results")
    args = parser.parse_args()

    rows = load_rows(Path(args.input))
    strategies = sorted({row["strategy"] for row in rows})
    for strategy in strategies:
        output = plot_strategy(rows, strategy, Path(args.output_dir))
        print(output)


if __name__ == "__main__":
    main()
