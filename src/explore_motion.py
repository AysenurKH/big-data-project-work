"""Explore one BIDSleep participant/night motion.csv without changing it."""

import argparse
import re

from pyspark.sql import SparkSession, functions as F


FIELDS = ("Timestamp", "x", "y", "z")


def explore(spark, input_path, participant, night):
    source = spark.read.option("header", True).csv(input_path)
    if set(source.columns) != set(FIELDS) or len(source.columns) != len(FIELDS):
        raise ValueError(f"Expected CSV fields {FIELDS}, got {source.columns}")

    fields = [F.col(name) for name in FIELDS]
    samples = source.select(
        F.lit(participant).alias("participant"),
        F.lit(night).alias("night"),
        F.struct(*fields).alias("raw"),
        *[F.expr(f"try_cast(`{name}` AS DOUBLE)").alias(name) for name in FIELDS],
    )

    # Keep raw values for duplicate and quality counts. Use finite numbers for statistics.
    quality_counts = []
    for name in FIELDS:
        raw_value = F.col(f"raw.{name}")
        missing = raw_value.isNull() | (F.trim(raw_value) == "")
        number = F.col(name)
        finite = number.isNotNull() & ~F.isnan(number) & (F.abs(number) < float("inf"))
        quality_counts.extend([
            F.count(F.when(missing, 1)).alias(f"{name}_missing"),
            F.count(F.when(~missing & ~finite, 1)).alias(f"{name}_invalid"),
        ])
        samples = samples.withColumn(name, F.when(finite, number))

    print(f"Input: {input_path}")
    print(f"Participant: {participant}, night: {night}")
    print("Source CSV schema:")
    source.printSchema()
    print("Parsed schema and first five sample rows:")
    parsed = samples.drop("raw")
    parsed.printSchema()
    parsed.show(5, truncate=False)

    counts = samples.agg(
        F.count("*").alias("rows"),
        F.countDistinct("raw").alias("unique_rows"),
        F.count("Timestamp").alias("valid_timestamps"),
        F.countDistinct("Timestamp").alias("unique_timestamps"),
        F.min("Timestamp").alias("first_timestamp"),
        F.max("Timestamp").alias("last_timestamp"),
        *quality_counts,
    ).first()

    print(f"Rows: {counts.rows:,}")
    print(f"Duplicate CSV rows beyond the first: {counts.rows - counts.unique_rows:,}")
    print(f"Repeated valid timestamps beyond the first: {counts.valid_timestamps - counts.unique_timestamps:,}")
    for name in FIELDS:
        print(f"{name}: {counts[f'{name}_missing']:,} missing, {counts[f'{name}_invalid']:,} invalid")

    print(f"Timestamp range (Unix seconds): {counts.first_timestamp} to {counts.last_timestamp}")
    if counts.valid_timestamps:
        duration = counts.last_timestamp - counts.first_timestamp
        print(f"Recording duration: {duration:.3f} s ({duration / 3600:.3f} h)")
        if duration > 0:
            rate = (counts.unique_timestamps - 1) / duration
            print(f"Estimated sampling frequency over the recording: {rate:.3f} Hz")
        else:
            print("Estimated sampling frequency: unavailable because the duration is zero")
    else:
        print("Recording duration and estimated sampling frequency: unavailable")

    print("Acceleration statistics (g), computed from finite values:")
    parsed.select(
        "x", "y", "z",
        F.hypot(F.hypot("x", "y"), "z").alias("magnitude"),
    ).summary("count", "mean", "stddev", "min", "max").show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="Path ending in BidslabXX/<night>/motion.csv")
    args = parser.parse_args()
    recording = re.search(r"(?:^|/)(Bidslab[0-9]+)/([0-9]+)/motion\.csv$", args.input)
    if recording is None:
        parser.error("input must identify a single BidslabXX/<night>/motion.csv file")

    spark = SparkSession.builder.appName("ExploreBIDSleepMotion").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        explore(spark, args.input, *recording.groups())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
