"""Summarize cleaned BIDSleep recordings for exploratory analysis."""

import argparse
import json
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

from preprocess_motion import IDS


BIN_SECONDS = 30
HISTOGRAM_SCALE = 200  # 0.005 g per bin


def timing_summary(samples):
    # UTC-aligned bins are for coverage checks. Edge bins can be partial.
    timing = samples.where("timestamp IS NOT NULL").select(
        *IDS, F.col("timestamp").cast("decimal(30,18)").alias("time")
    ).withColumn("bin", F.expr(f"time DIV {BIN_SECONDS}"))
    within_bin = Window.partitionBy(*IDS, "bin").orderBy("time")
    bins = (
        timing.withColumn("gap", F.col("time") - F.lag("time").over(within_bin))
        .groupBy(*IDS, "bin")
        .agg(
            F.count("*").alias("samples"),
            F.min("time").alias("first_time"),
            F.max("time").alias("last_time"),
            F.max("gap").alias("max_gap"),
            F.count(F.when(F.col("gap") > 1, 1)).alias("gaps_gt_1s"),
            F.count(F.when(F.col("gap") > 30, 1)).alias("gaps_gt_30s"),
            F.count(F.when(F.col("gap") == 0, 1)).alias("repeated_timestamps"),
        )
        .persist(StorageLevel.DISK_ONLY)
    )
    try:
        ordered_bins = Window.partitionBy(*IDS).orderBy("bin")
        preceding_gap = F.col("first_time") - F.lag("last_time").over(ordered_bins)
        bridged = bins.withColumn("preceding_gap", preceding_gap)
        recordings = bridged.groupBy(*IDS).agg(
            F.sum("samples").alias("samples"),
            F.min("bin").alias("first_bin"),
            F.max("bin").alias("last_bin"),
            F.count("*").alias("populated_bins"),
            (F.max("last_time") - F.min("first_time")).cast("double").alias("span_s"),
            F.max(F.greatest("max_gap", "preceding_gap")).cast("double").alias("max_gap_s"),
            (F.sum("gaps_gt_1s") + F.count(F.when(F.col("preceding_gap") > 1, 1))).alias("gaps_gt_1s"),
            (F.sum("gaps_gt_30s") + F.count(F.when(F.col("preceding_gap") > 30, 1))).alias("gaps_gt_30s"),
            F.sum("repeated_timestamps").alias("repeated_timestamps"),
        ).withColumn(
            "sampling_hz", F.when(F.col("span_s") > 0, (F.col("samples") - 1) / F.col("span_s"))
        ).withColumn(
            "empty_interior_bins", F.col("last_bin") - F.col("first_bin") + 1 - F.col("populated_bins")
        )
        recording_rows = [row.asDict() for row in recordings.orderBy(*IDS).collect()]
        edges = samples.sparkSession.createDataFrame(
            [(row["participant_id"], row["night_id"], row["first_bin"], row["last_bin"])
             for row in recording_rows],
            "participant_id string, night_id string, first_bin long, last_bin long",
        )
        sample_counts = {
            row.samples: row["count"]
            for row in bins.join(F.broadcast(edges), list(IDS))
            .where("bin > first_bin AND bin < last_bin")
            .groupBy("samples").count().collect()
        }
        sample_counts[0] = sum(row["empty_interior_bins"] for row in recording_rows)
        return recording_rows, sample_counts
    finally:
        bins.unpersist()


def magnitude_summary(samples):
    valid = F.col("magnitude").between(0, float("inf")) & (F.col("magnitude") < float("inf"))
    magnitudes = samples.select(
        F.when(valid, F.col("magnitude")).alias("magnitude"),
        (
            F.col("timestamp").isNull() | F.col("x").isNull() |
            F.col("y").isNull() | F.col("z").isNull() | F.col("magnitude").isNull()
        ).alias("missing_measurement"),
    ).withColumn(
        "enmo", F.when(F.col("magnitude").isNotNull(), F.greatest(F.lit(0.0), F.col("magnitude") - 1))
    )
    # Keep a separate bin for exact ENMO zeros so the positive histogram is unambiguous.
    histogram = magnitudes.groupBy(
        F.floor(F.col("magnitude") * HISTOGRAM_SCALE).cast("int").alias("bin"),
        (F.col("enmo") == 0).alias("zero_enmo"),
    ).agg(
        F.count("*").alias("rows"),
        F.count(F.when(F.col("missing_measurement"), 1)).alias("missing_rows"),
        F.sum("magnitude").alias("magnitude_sum"),
        F.min("magnitude").alias("magnitude_min"),
        F.max("magnitude").alias("magnitude_max"),
        F.sum("enmo").alias("enmo_sum"),
    )
    return [row.asDict() for row in histogram.orderBy("bin", "zero_enmo").collect()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Cleaned motion Parquet in HDFS")
    parser.add_argument("--output", required=True, type=Path, help="JSON summary on the driver")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("ExploreCleanedBIDSleepMotion").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        samples = spark.read.parquet(args.input)
        recordings, counts = timing_summary(samples)
        print(f"Summarized timing for {len(recordings)} recordings", flush=True)
        histogram = magnitude_summary(samples)
        result = {
            "input": args.input,
            "bin_seconds": BIN_SECONDS,
            "magnitude_bin_width_g": 1 / HISTOGRAM_SCALE,
            "recordings": recordings,
            "interior_sample_counts": counts,
            "magnitude_histogram": histogram,
        }
        args.output.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
        print(f"Exploratory summary: {args.output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
