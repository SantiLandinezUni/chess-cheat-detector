"""Figure for report chapter 9: strong scaling of the parser on one 20 GB chunk of 2026-10.

Speedup against the 16-CPU run, three ways:
  - read-and-parse phase only (16/32/64/128 CPUs), from the "end: read and parse" lines of the job logs
    (logs are git-ignored, so the four times are copied below with their job ids);
  - the whole parse step, read, parse and writes (parse_s in docs/validation_results/parse_scaling.csv);
  - the job's elapsed time, which adds chunk extraction and Spark start-up (elapsed_s in the CSV).
The 128-CPU point exists only for the read-and-parse phase: job 28808 parsed the chunk, then the moves
write stalled and the job hit its time limit (note column of the CSV). It is drawn hollow and labelled.

    python scripts/fig_parse_scaling.py --out docs/figures/10_parse_scaling.png
"""

import argparse
import csv
import logging

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

log = logging.getLogger("fig_parse_scaling")
CSV = "docs/validation_results/parse_scaling.csv"
# "end: read and parse (... s)" in logs/parse-scaling-<cpus>-<job id>.out
READ_AND_PARSE_S = {16: 1783.2,   # job 28561, fortran
                    32: 902.1,    # job 28562, fortran
                    64: 484.6,    # job 28563, haskell
                    128: 255.1}   # job 28808, fortran (failed later, in the moves write)
FAILED_CPUS = 128
TEXT, GRID = "#191919", "#e6e6e6"
BLUE, ORANGE, GREEN, RED, GREY = "#257de0", "#f47230", "#00b894", "#d63031", "#999999"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", default=CSV)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    done = [r for r in csv.DictReader(open(args.csv, encoding="utf-8")) if r["state"] == "COMPLETED"]
    done.sort(key=lambda r: int(r["cpus"]))
    cpus = [int(r["cpus"]) for r in done]
    nodes = {int(r["cpus"]): r["node"] for r in done}
    base = READ_AND_PARSE_S[min(READ_AND_PARSE_S)]
    phase_cpus = sorted(READ_AND_PARSE_S)
    phase_speedup = {n: base / READ_AND_PARSE_S[n] for n in phase_cpus}

    plt.rcParams.update({"font.size": 11, "axes.edgecolor": "#666666", "axes.labelcolor": TEXT,
                         "xtick.color": TEXT, "ytick.color": TEXT, "axes.spines.top": False,
                         "axes.spines.right": False})
    fig, ax = plt.subplots(figsize=(8, 5), dpi=200)
    ideal = [16, 32, 64, 128]
    ax.plot(ideal, [n / 16 for n in ideal], color=GREY, ls="--", lw=1.2, label="ideal (linear)")

    ok = [n for n in phase_cpus if n != FAILED_CPUS]
    ax.plot(ok, [phase_speedup[n] for n in ok], color=BLUE, lw=1.8, zorder=2)
    ax.plot([ok[-1], FAILED_CPUS], [phase_speedup[ok[-1]], phase_speedup[FAILED_CPUS]], color=BLUE, lw=1.4,
            ls=":", zorder=2)
    ax.scatter(ok, [phase_speedup[n] for n in ok], color=BLUE, s=40, zorder=3,
               label="read-and-parse phase (job logs)")
    ax.scatter([FAILED_CPUS], [phase_speedup[FAILED_CPUS]], facecolors="white", edgecolors=RED, s=80,
               linewidths=2, zorder=4, label="128 CPUs: parse only, job failed in the write")
    ax.plot(cpus, [float(r["speedup"]) for r in done], color=ORANGE, marker="s", lw=1.8, ms=6,
            label="whole parse step, with writes (CSV parse_s)")
    ax.plot(cpus, [float(r["speedup_elapsed"]) for r in done], color=GREEN, marker="^", lw=1.8, ms=6,
            label="job elapsed time (CSV elapsed_s)")

    for n in phase_cpus:
        ax.annotate(f"{phase_speedup[n]:.2f}×", (n, phase_speedup[n]), textcoords="offset points",
                    xytext=(-10, 8), ha="right", fontsize=9, color=BLUE)
    for r in done:
        n = int(r["cpus"])
        ax.annotate(f"{float(r['speedup']):.2f}×", (n, float(r["speedup"])), textcoords="offset points",
                    xytext=(8, -12), fontsize=9, color=ORANGE)
    ax.annotate("moves write stalled\n(0 busy cores for 50 min)", (FAILED_CPUS, phase_speedup[FAILED_CPUS]),
                textcoords="offset points", xytext=(0, -62), ha="center", fontsize=9, color=RED)
    for n in phase_cpus:
        node = nodes.get(n, "fortran")
        ax.annotate(node, (n, 0), xycoords=("data", "axes fraction"), textcoords="offset points",
                    xytext=(0, 6), ha="center", fontsize=8.5, color="#666666")

    ax.set_xscale("log", base=2)
    ax.set_xticks(ideal, [str(n) for n in ideal])
    ax.set_xlim(12, 165)
    ax.set_ylim(0, 8.6)
    ax.set_xlabel("CPUs (local[N] in one Slurm job; node below each point)")
    ax.set_ylabel("speedup vs 16 CPUs")
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.legend(frameon=False, loc="upper left", fontsize=9)
    ax.set_title("Strong scaling of the parser: one 20 GB chunk of 2026-10 (8.57M games)", fontweight="bold",
                 fontsize=11.5)
    fig.tight_layout()
    fig.savefig(args.out, facecolor="white")
    log.info("written %s", args.out)


if __name__ == "__main__":
    main()
