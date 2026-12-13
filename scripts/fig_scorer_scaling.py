"""Figure for report chapter 13: throughput of the streaming scorer group against the number of scorers.

Reads the no-pacing rows (speed 0) of docs/validation_results/scorer_scaling_final.csv (job 38020: 60,000
games of 2026-10, 3,986,438 moves, 8 partitions, final baselines L10) and plots, per number of scorers:
  - the group's throughput, scorer_msg_s = moves consumed / (last move received - first);
  - the producer's own send rate, producer_msg_s, which caps the group's throughput.
The horizontal line is Lichess's real average load in October 2026: the month's moves (row 2026-10/all of
docs/validation_results/data_at_scale_by_month.csv) divided by the seconds in 31 days. The y axis is
logarithmic, so the real load and the measured rates fit on one chart.

    python scripts/fig_scorer_scaling.py --out docs/figures/13_scorer_scaling.png
"""

import argparse
import csv
import logging

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

log = logging.getLogger("fig_scorer_scaling")
SCALING_CSV = "docs/validation_results/scorer_scaling_final.csv"
MONTHS_CSV = "docs/validation_results/data_at_scale_by_month.csv"
MONTH, DAYS = "2026-10", 31
TEXT, GRID = "#191919", "#e6e6e6"
BLUE, GREY, RED = "#257de0", "#999999", "#d63031"


def real_load(path: str) -> float:
    """October's average moves per second: moves of the month / (31 x 86,400 s)."""
    for r in csv.DictReader(open(path, encoding="utf-8")):
        if r["source_month"] == MONTH and r["time_class"] == "all":
            return int(r["moves"]) / (DAYS * 86_400)
    raise SystemExit(f"no row {MONTH}/all in {path}")


def fmt_rate(v: float, _pos: int | None = None) -> str:
    if v >= 1_000_000:
        return f"{v / 1_000_000:,.0f}M"
    return f"{v / 1000:,.0f}k" if v >= 10_000 else f"{v:,.0f}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", default=SCALING_CSV)
    parser.add_argument("--months-csv", default=MONTHS_CSV)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    rows = [r for r in csv.DictReader(open(args.csv, encoding="utf-8")) if float(r["speed"]) == 0]
    rows.sort(key=lambda r: int(r["consumers"]))
    n = [int(r["consumers"]) for r in rows]
    scorer = [float(r["scorer_msg_s"]) for r in rows]
    producer = [float(r["producer_msg_s"]) for r in rows]
    load = real_load(args.months_csv)
    log.info("real load %.1f moves/s; scorers %s -> %s msg/s", load, n, scorer)

    plt.rcParams.update({"font.size": 11, "axes.edgecolor": "#666666", "axes.labelcolor": TEXT,
                         "xtick.color": TEXT, "ytick.color": TEXT, "axes.spines.top": False,
                         "axes.spines.right": False})
    fig, ax = plt.subplots(figsize=(8, 5), dpi=200)
    ax.plot(n, producer, color=GREY, ls="--", marker="o", mfc="white", ms=7, lw=1.2,
            label="producer send rate (caps the group)")
    ax.plot(n, scorer, color=BLUE, marker="o", ms=8, lw=2, label="scorer group throughput")
    for x, y in zip(n, scorer):
        ax.annotate(f"{fmt_rate(y)} moves/s\n{y / load:,.0f}× real load", (x, y), textcoords="offset points",
                    xytext=(0, -34), ha="center", fontsize=9, color=BLUE)
    ax.axhline(load, color=RED, lw=1.6)
    ax.annotate(f"Lichess average load, Oct 2026: {load:,.0f} moves/s", (n[0], load),
                textcoords="offset points", xytext=(-4, 6), fontsize=9.5, color=RED)

    ax.set_yscale("log")
    ax.set_ylim(1_000, 2_000_000)
    ax.yaxis.set_major_formatter(FuncFormatter(fmt_rate))
    ax.set_xticks(n, [str(v) for v in n])
    ax.set_xlim(0.6, max(n) + 0.6)
    ax.set_xlabel("scorers in one consumer group (8 partitions, one node, 16 CPUs)")
    ax.set_ylabel("moves per second (log scale)")
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.legend(frameon=False, loc="upper left", fontsize=9)
    ax.set_title("Scorer throughput without pacing: 60,000 games of 2026-10 (3.99M moves)",
                 fontweight="bold", fontsize=11.5)
    fig.tight_layout()
    fig.savefig(args.out, facecolor="white")
    log.info("written %s", args.out)


if __name__ == "__main__":
    main()
