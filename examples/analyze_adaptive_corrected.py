import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def load(path):
    with Path(path).open(newline="") as handle:
        return list(csv.DictReader(handle))


def group(rows, keys):
    out = defaultdict(list)
    for row in rows:
        out[tuple(row[key] for key in keys)].append(row)
    return out


def avg(rows, key):
    return mean(float(row[key]) for row in rows)


def save(path, rows):
    path = Path(path)
    if not rows:
        return
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


root = Path(sys.argv[1] if len(sys.argv) > 1 else "results/adaptive-corrected-packing")
adaptive = load(root / "adaptive.csv")
builds = load(root / "builds.csv")
decisions = load(root / "decisions.csv")
old = load("docs/experiments/optimization/measured/adaptive_summary.csv")

assert all(row["correct"] == "True" for row in adaptive)
assert all(int(row["row_groups_read"]) + int(row["row_groups_skipped"]) == 100 for row in adaptive)
assert all(int(row["resident_bytes"]) <= int(row["budget_bytes"]) for row in adaptive)

casekeys = ["rows", "seed", "budget_bytes", "mode", "repetition", "policy"]
totals = []
blocks = []
for key, rows in group(adaptive, casekeys).items():
    meta = dict(zip(casekeys, key))
    related_builds = [row for row in builds if all(row[name] == meta[name] for name in casekeys)]
    related_decisions = [row for row in decisions if all(row[name] == meta[name] for name in casekeys)]

    block_values = {}
    for block_key, block_rows in group(rows, ["block"]).items():
        block = int(block_key[0])
        block_values[block] = avg(block_rows, "row_groups_skipped")
        blocks.append({**meta, "block": block, "end_query": block * 20,
                       "pruning_pct": block_values[block],
                       "wall_seconds": sum(float(row["wall_seconds"]) for row in block_rows)})

    baseline = mean(block_values[block] for block in range(6, 11) if block in block_values)
    recovery = None
    if baseline:
        for block in range(11, 20):
            if block in block_values and block + 1 in block_values:
                if block_values[block] >= .9 * baseline and block_values[block + 1] >= .9 * baseline:
                    recovery = block * 20 - 200
                    break

    refresh_builds = [row for row in related_builds if row["before_query"] != "0"]
    totals.append({**meta,
        "wall_seconds": sum(float(row["wall_seconds"]) for row in rows),
        "refresh_seconds": sum(float(row["refresh_seconds"]) for row in rows),
        "initial_build_seconds": sum(float(row["total_seconds"]) for row in related_builds if row["before_query"] == "0"),
        "refreshes": len(refresh_builds),
        "skipped_refreshes": sum(row["refreshed"] == "False" for row in related_decisions),
        "pairs_verified": sum(int(row["pairs_verified"]) for row in refresh_builds),
        "pairs_reused": sum(int(row["pairs_reused"]) for row in refresh_builds),
        "certificates_selected": sum(int(row["certificates_selected"]) for row in refresh_builds),
        "resident_peak": max(int(row["resident_bytes"]) for row in rows),
        "charged_peak": max(int(row["resident_bytes"]) for row in rows) + (512 if meta["policy"] in ("prepared", "cache_only", "lookup_only", "cache_lookup", "full") else 0),
        "post_shift_pruning_pct": avg(rows[200:], "row_groups_skipped") if len(rows) >= 400 else avg(rows, "row_groups_skipped"),
        "recovery_queries": "" if recovery is None else recovery,
    })

save(root / "adaptive_corrected_totals.csv", totals)
save(root / "adaptive_corrected_blocks.csv", blocks)

summary_keys = ["rows", "seed", "budget_bytes", "mode", "policy"]
summaries = []
for key, rows in group(totals, summary_keys).items():
    meta = dict(zip(summary_keys, key))
    wall = [row["wall_seconds"] for row in rows]
    summaries.append({**meta,
        "wall_seconds": mean(wall),
        "wall_sd": stdev(wall) if len(wall) > 1 else 0.0,
        "refresh_seconds": avg(rows, "refresh_seconds"),
        "initial_build_seconds": avg(rows, "initial_build_seconds"),
        "refreshes": avg(rows, "refreshes"),
        "skipped_refreshes": avg(rows, "skipped_refreshes"),
        "pairs_verified": avg(rows, "pairs_verified"),
        "pairs_reused": avg(rows, "pairs_reused"),
        "certificates_selected": avg(rows, "certificates_selected"),
        "post_shift_pruning_pct": avg(rows, "post_shift_pruning_pct"),
        "resident_peak": max(row["resident_peak"] for row in rows),
        "charged_peak": max(row["charged_peak"] for row in rows),
        "recovery_queries": ",".join(str(row["recovery_queries"] or "NA") for row in rows),
    })

save(root / "adaptive_corrected_summary.csv", summaries)

# Primary-cell before-versus-after table.
primary_key = {"rows": "1000000", "seed": "71", "budget_bytes": "98304", "mode": "correlated"}
primary_old = {row["policy"]: row for row in old if all(row[key] == value for key, value in primary_key.items())}
primary_new = {row["policy"]: row for row in summaries if all(str(row[key]) == value for key, value in primary_key.items())}
comparison = []
for policy in ("ordinary", "original_static", "original_periodic", "cache_lookup", "full"):
    before = primary_old.get(policy)
    after = primary_new.get(policy)
    comparison.append({
        "policy": policy,
        "before_wall_s": before["wall_seconds"] if before else "",
        "after_wall_s": after["wall_seconds"] if after else "",
        "before_post_shift_pruning_pct": before["post_shift_pruning_pct"] if before else "",
        "after_post_shift_pruning_pct": after["post_shift_pruning_pct"] if after else "",
        "before_refresh_s": before["refresh_seconds"] if before else "",
        "after_refresh_s": after["refresh_seconds"] if after else "",
        "before_recovery_queries": before["recovery_queries"] if before else "",
        "after_recovery_queries": after["recovery_queries"] if after else "",
        "before_resident_peak": before["resident_peak"] if before else "",
        "after_resident_peak": after["resident_peak"] if after else "",
    })
save(root / "adaptive_primary_before_after.csv", comparison)

# Graphs.
policies = ["ordinary", "original_static", "original_periodic", "cache_lookup", "full"]
primary_policies = [policy for policy in policies if policy in primary_new]
fig, axes = plt.subplots(1, 2, figsize=(13, 5), constrained_layout=True)
x = range(len(primary_policies))
axes[0].bar(x, [float(primary_new[policy]["wall_seconds"]) for policy in primary_policies], color=["#9aa4ae", "#7b8794", "#a56a68", "#2c7a7b", "#d85a47"][:len(primary_policies)])
axes[0].set_xticks(list(x), primary_policies, rotation=30)
axes[0].set_ylabel("400-query wall time (s)")
axes[0].set_title("Primary adaptive cell: total time")
axes[0].grid(axis="y", alpha=.2)
for policy in ("original_static", "original_periodic", "cache_lookup", "full"):
    rs = [row for row in blocks if all(str(row[key]) == value for key, value in primary_key.items()) and row["policy"] == policy]
    if rs:
        axes[1].plot([row["end_query"] for row in sorted(rs, key=lambda r: r["block"])],
                     [row["pruning_pct"] for row in sorted(rs, key=lambda r: r["block"])], "-o", label=policy)
axes[1].axvline(200, color="black", linestyle="--", linewidth=.8)
axes[1].set_xlabel("Completed queries")
axes[1].set_ylabel("Row-group pruning (%)")
axes[1].set_title("Primary adaptive cell: post-shift recovery")
axes[1].legend(fontsize=8)
axes[1].grid(alpha=.2)
fig.savefig(root / "adaptive_primary_before_after.png", dpi=160)
plt.close(fig)

report = [
    f"# CertSkip Adaptive Indexing: {root.name} Rerun",
    "",
    "The adaptive rerun used the existing 400-query sequences, seeds 71/103/211, 100,000/1,000,000-row datasets, 32,768/98,304-byte budgets, workload shift at query 200, and three repetitions. Previous artifacts were preserved; all rerun products are in `results/adaptive-corrected-packing`.",
    "",
    "## Primary-cell before versus after",
    "",
]
for policy in policies:
    before = primary_old.get(policy)
    after = primary_new.get(policy)
    if before or after:
        report.append(f"- `{policy}`: before {float(before['wall_seconds']):.3f} s/{float(before['post_shift_pruning_pct']):.2f}%/{before['recovery_queries']} queries; after {float(after['wall_seconds']):.3f} s/{float(after['post_shift_pruning_pct']):.2f}%/{after['recovery_queries']} queries" if before and after else f"- `{policy}`: {before or after}")

report += [
    "",
    "## Result",
    "",
    f"The rerun is complete and every adaptive row result was checked against native DuckDB. The primary `cache_lookup` result, refresh cost, pruning, recovery, and memory values are listed in `{root}/adaptive_primary_before_after.csv`; the complete repeated grid is in `{root}/adaptive_corrected_summary.csv`.",
    "",
]
(root / "ADAPTIVE_FINDINGS.md").write_text("\n".join(report) + "\n")
