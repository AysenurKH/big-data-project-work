"""Plot the compact output of analyze_motion.py with Matplotlib."""

import argparse
import json
from collections import Counter
from math import ceil
from pathlib import Path

import matplotlib.pyplot as plt


QUANTILES = (0, 0.05, 0.5, 0.95, 0.99, 1)


def quantiles(counts):
    counts = sorted((value, count) for value, count in counts.items() if count)
    total = sum(count for _, count in counts)
    result = []
    for percentile in QUANTILES:
        rank = max(1, ceil(total * percentile))
        cumulative = 0
        for value, count in counts:
            cumulative += count
            if cumulative >= rank:
                result.append(value)
                break
    return result


def summarize_and_plot(data, output):
    recordings = data["recordings"]
    rates = [row["sampling_hz"] for row in recordings if row["sampling_hz"] is not None]
    rates = Counter(rates)
    counts = {int(value): count for value, count in data["interior_sample_counts"].items()}
    histogram = data["magnitude_histogram"]
    width = data["magnitude_bin_width_g"]
    valid = [row for row in histogram if row["bin"] is not None]
    samples = sum(row["rows"] for row in valid)
    zeros = sum(row["rows"] for row in valid if row["zero_enmo"])
    magnitude = Counter()
    positive_enmo = Counter()
    for row in valid:
        midpoint = (row["bin"] + 0.5) * width
        magnitude[midpoint] += row["rows"]
        if not row["zero_enmo"]:
            positive_enmo[midpoint - 1] += row["rows"]

    print("Quantiles use minimum, P05, median, P95, P99, maximum.")
    print(f"Participants: {len({row['participant_id'] for row in recordings})}; recordings: {len(recordings)}")
    print(f"Sampling frequency (Hz): {quantiles(rates)}")
    print(f"Interior interval count: {sum(counts.values()):,}; empty: {counts.get(0, 0):,}")
    print(f"Samples per interval: {quantiles(counts)}")
    print(f"Missing cleaned measurements: {sum(row['missing_rows'] for row in histogram):,}")
    print(f"Rows without a usable magnitude: {sum(row['rows'] for row in histogram) - samples:,}")
    print(f"Repeated timestamps: {sum(row['repeated_timestamps'] for row in recordings):,}")
    for marker in ("gaps_gt_1s", "gaps_gt_30s"):
        print(f"{marker}: {sum(row[marker] for row in recordings):,} gaps across "
              f"{sum(row[marker] > 0 for row in recordings)} recordings")
    print("Largest gaps:")
    for row in sorted(recordings, key=lambda row: row["max_gap_s"] or 0, reverse=True)[:5]:
        print(row)
    print("Lowest effective rates:")
    for row in sorted(
        (row for row in recordings if row["sampling_hz"] is not None),
        key=lambda row: row["sampling_hz"],
    )[:5]:
        print(row)
    print(f"Magnitude min / max: {min(row['magnitude_min'] for row in valid):.6f} / "
          f"{max(row['magnitude_max'] for row in valid):.6f} g")
    print(f"Magnitude mean: {sum(row['magnitude_sum'] for row in valid) / samples:.6f} g")
    print(f"Magnitude approximate quantiles (g): {quantiles(magnitude)}")
    print(f"ENMO mean: {sum(row['enmo_sum'] for row in valid) / samples:.6f} g")
    print(f"ENMO approximate quantiles (g): {quantiles({0: zeros, **positive_enmo})}")
    print(f"ENMO exact zeros: {zeros:,} ({zeros / samples:.2%})")

    fig, axes = plt.subplots(2, 2, figsize=(11, 7), layout="constrained")
    fig.suptitle(f"BIDSleep motion exploration  |  {len(recordings)} recordings")
    ax = axes[0, 0]
    timed = [row for row in recordings if row["sampling_hz"] is not None]
    ax.scatter([row["span_s"] / 3600 for row in timed],
               [row["sampling_hz"] for row in timed], s=14, alpha=0.65, color="#255b87")
    ax.set(title="Sampling frequency across recordings", xlabel="Recording span (hours)",
           ylabel="Effective samples per second")

    ax = axes[0, 1]
    populated = Counter()
    for count, frequency in counts.items():
        if count:
            populated[(count - 1) // 25 * 25 + 1] += frequency
    ax.bar(populated.keys(), populated.values(), align="edge", width=25, color="#255b87")
    ax.scatter([0], [counts.get(0, 0)], color="#ae4a26", s=20, zorder=3, label="Empty intervals")
    ax.set(title="Samples per interior 30-second interval", xlabel="Samples per interval",
           ylabel="Intervals (log scale)", yscale="log")
    ax.legend(frameon=False, fontsize=8)

    ax = axes[1, 0]
    center = {value: count for value, count in magnitude.items() if 0.85 <= value <= 1.15}
    ax.bar(center.keys(), [count / samples for count in center.values()], width=width, color="#255b87")
    ax.axvline(1, color="#ae4a26", linewidth=1)
    ax.set(title=f"Vector magnitude near 1 g ({sum(center.values()) / samples:.1%} of samples)",
           xlabel="Magnitude (g)", ylabel="Fraction per 0.005 g bin")

    ax = axes[1, 1]
    center = {value: count for value, count in positive_enmo.items() if value <= 0.15}
    ax.bar(center.keys(), [count / samples for count in center.values()], width=width, color="#268071")
    ax.scatter([0], [zeros / samples], color="#ae4a26", s=24, zorder=3,
               label=f"Exact zero  {zeros / samples:.1%}")
    ax.set(title="Experimental ENMO near zero", xlabel="ENMO (g)",
           ylabel="Fraction of all samples (log scale)", yscale="log")
    ax.legend(frameon=False, fontsize=8)
    for ax in axes.flat:
        ax.grid(axis="y", alpha=0.2)
        ax.set_axisbelow(True)
    fig.savefig(output, dpi=170)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("figure", type=Path)
    args = parser.parse_args()
    summarize_and_plot(json.loads(args.summary.read_text(encoding="utf-8")), args.figure)


if __name__ == "__main__":
    main()
