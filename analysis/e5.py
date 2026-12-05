"""E5: partitions (docs/RESEARCH.md §6, H2b; details in amendment A5).

In the simulator, M2 (unavailability), M6 (leader changes: the terms with a new leader
from the fault until 3 s after it heals, amendment A5.3), and M15-M17 are compared
two-sided in every scenario and cluster size, in one Holm family. Every such change is
unnecessary only in P3 and P5, where the leader keeps a majority; the mean of M6 is also
printed for those two. On the real cluster, M2 and M6 are compared in a Holm family of
their own.
"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from compare import algorithms, boxes, legend_handles, show  # noqa: E402
from results import describe, figure_path, latest, load  # noqa: E402

METRICS = [
    ("unavailability_ms", "M2 unavailability (ms)"),
    ("leader_changes", "M6 leader changes"),
    ("max_log_gaps", "M15 log gaps (max)"),
    ("entries_to_leaders", "M16 entries toward leaders"),
    ("discarded_entries", "M17 discarded entries"),
]


def plot(sim) -> str:
    """Box plots of unavailability and leader changes in the simulator, per scenario and
    cluster size, Raft and Multi-Paxos side by side."""
    labels = sorted(sim["label"].unique())
    figure, axes = plt.subplots(1, 2, figsize=(12, 3.8))
    for axis, (column, label) in zip(axes, METRICS[:2]):
        boxes(axis, sim, "label", column, labels)
        axis.set_ylabel(label, fontsize=8)
        axis.set_xlabel("scenario and servers", fontsize=8)
    axes[0].set_title("E5: unavailability after the fault", fontsize=9)
    axes[1].set_title("E5: leader changes, fault to 3 s after it heals", fontsize=9)
    figure.legend(handles=legend_handles(), loc="lower center", ncol=2, fontsize=8)
    figure.tight_layout(rect=(0, 0.07, 1, 1))
    path = figure_path("E5_partitions.png", report=True)
    figure.savefig(path, dpi=150)
    plt.close(figure)
    return str(path)


def main() -> int:
    folder = latest("E5")
    if folder is None:
        print("E5: no results yet (run `cargo xtask experiment E5`)")
        return 0
    print(f"E5 results: {describe(folder)}")
    sim = load(folder, "partition.csv")
    print(f"  simulator: {len(sim)} trials, {int((~sim['ready']).sum())} not ready, "
          f"{int(sim['violations'].sum())} violations")
    sim = sim[sim["ready"]].assign(scenario=lambda f: f["label"].str.split("-").str[0])
    show("Simulator: Multi-Paxos against Raft (Wilcoxon, paired by seed)",
         algorithms(sim, ["scenario", "servers"], METRICS, True))
    unnecessary = sim[sim["scenario"].isin(["P3", "P5"])]
    print("\nM6, unnecessary leader changes (P3 and P5): mean per trial")
    print(unnecessary.groupby(["scenario", "servers", "algorithm"])["leader_changes"].mean().to_string())
    print(f"Figure: {plot(sim)}")
    try:
        real = load(folder, "real-partition.csv")
    except FileNotFoundError:
        return 0
    real = real[real["ready"]].assign(scenario=lambda f: f["label"].str.split("-").str[1])
    show("Real cluster: Multi-Paxos against Raft (Mann-Whitney)",
         algorithms(real, ["scenario", "servers"], METRICS[:2], False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
