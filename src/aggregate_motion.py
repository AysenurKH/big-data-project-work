"""Aggregate cleaned motion using recording origins from label metadata."""

import argparse

from pyspark.sql import SparkSession, functions as F

from preprocess_motion import IDS


EPOCH_SECONDS = 30


def aggregate_motion(motion, metadata, min_samples):
    """Return epoch summaries and counts of excluded samples."""
    if min_samples < 1:
        raise ValueError("min_samples must be positive")

    origins = metadata.select(
        *IDS, F.col("rec_start_unix").cast("decimal(30,18)").alias("origin"), "label_count"
    )
    if origins.where("origin IS NULL OR label_count IS NULL OR label_count < 1").take(1):
        raise ValueError("Metadata must provide a recording origin and a positive label count")
    if origins.groupBy(*IDS).count().where("count > 1").take(1):
        raise ValueError("Expected one metadata row per participant and night")

    # Reserve decimal precision for subtraction before taking the integral quotient.
    indexed = (
        motion.join(origins, list(IDS), "left")
        .withColumn("elapsed", F.col("timestamp").cast("decimal(30,18)") - F.col("origin"))
        .withColumn("epoch_index", F.expr(f"elapsed DIV {EPOCH_SECONDS}") + 1)
    )
    audit = indexed.agg(
        F.count(F.when(F.col("origin").isNull(), 1)).alias("missing_metadata"),
        F.count(F.when(F.col("elapsed") < 0, 1)).alias("before_interval"),
        F.count(F.when(F.col("epoch_index") > F.col("label_count"), 1)).alias("after_interval"),
    ).first()
    if audit.missing_metadata:
        raise ValueError(f"{audit.missing_metadata:,} motion samples lack recording metadata")

    observed = indexed.where(
        (F.col("elapsed") >= 0) & (F.col("epoch_index") <= F.col("label_count"))
    ).groupBy(*IDS, "epoch_index").agg(
        F.avg("magnitude").alias("mean_movement"),
        F.max("magnitude").alias("max_movement"),
        F.stddev_samp("magnitude").alias("stddev_movement"),
        F.count("*").alias("sample_count"),
    )

    # Keep labeled epochs with no motion samples, including gaps and truncated recordings.
    expected = origins.select(
        *IDS, F.explode(F.sequence(F.lit(1), F.col("label_count"))).alias("epoch_index")
    )
    epochs = (
        expected.join(observed, [*IDS, "epoch_index"], "left")
        .fillna(0, subset=["sample_count"])
        .withColumn("is_incomplete", F.col("sample_count") < min_samples)
    )
    return epochs, audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--motion", required=True, help="Cleaned motion Parquet path")
    parser.add_argument("--metadata", required=True, help="Recording-origin Parquet path")
    parser.add_argument("--min-samples", type=int, required=True, help="Samples needed for a complete epoch")
    parser.add_argument("--output", required=True, help="New epoch Parquet output path")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("AggregateBIDSleepMotion").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        epochs, audit = aggregate_motion(
            spark.read.parquet(args.motion), spark.read.parquet(args.metadata), args.min_samples
        )
        epochs.write.mode("errorifexists").parquet(args.output)
        print(f"Excluded {audit.before_interval:,} samples before and {audit.after_interval:,} after the label interval")
        print(f"Epoch Parquet: {args.output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
