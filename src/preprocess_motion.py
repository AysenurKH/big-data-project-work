"""Clean BIDSleep motion CSV recordings and write Parquet."""

import argparse

from pyspark.sql import SparkSession, functions as F


IDS = ("participant_id", "night_id")
AXES = ("x", "y", "z")
RECORDING_PATH = r"/(Bidslab[0-9]+)/([0-9]+)/motion\.csv$"


def read_motion(spark, paths):
    source = (
        spark.read.schema("Timestamp STRING, x STRING, y STRING, z STRING")
        .option("header", True)
        .option("enforceSchema", False)
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "motion.csv")
        .csv(paths)
    )
    path = F.input_file_name()
    return source.select(
        F.regexp_extract(path, RECORDING_PATH, 1).alias("participant_id"),
        F.regexp_extract(path, RECORDING_PATH, 2).alias("night_id"),
        "Timestamp", *AXES,
    )


def parse_motion(source):
    # Keep epoch seconds as decimal. Reject excess fractional digits instead of rounding.
    timestamp = F.when(
        F.trim("Timestamp").rlike(r"^[+-]?[0-9]+(?:\.[0-9]{1,18})?$"),
        F.expr("try_cast(Timestamp AS DECIMAL(38,18))"),
    )
    return source.select(
        *IDS,
        timestamp.alias("timestamp"),
        *[F.expr(f"try_cast({axis} AS DOUBLE)").alias(axis) for axis in AXES],
    )


def valid_motion():
    valid = F.col("timestamp").isNotNull()
    for axis in AXES:
        value = F.col(axis)
        valid = valid & value.isNotNull() & ~F.isnan(value) & (F.abs(value) < float("inf"))
    return valid


def clean_motion(parsed):
    x, y, z = (F.col(axis) for axis in AXES)
    return parsed.filter(valid_motion()).dropDuplicates().withColumn(
        "magnitude", F.sqrt(x * x + y * y + z * z)
    )


def preprocess(spark, inputs, output):
    parsed = parse_motion(read_motion(spark, inputs))
    counts = parsed.groupBy(*IDS).agg(
        F.count("*").alias("before"),
        F.count(F.when(valid_motion(), 1)).alias("valid"),
    ).orderBy(*IDS).collect()
    if not counts:
        raise ValueError("No motion measurements found")
    if any(not row.participant_id or not row.night_id for row in counts):
        raise ValueError("Expected each file to end in BidslabXX/<night>/motion.csv")

    clean_motion(parsed).write.mode("errorifexists").parquet(output)
    written = {
        (row.participant_id, row.night_id): row
        for row in spark.read.parquet(output).groupBy(*IDS).agg(
            F.count("*").alias("after"),
            F.avg("magnitude").alias("mean_magnitude"),
        ).collect()
    }

    total_before = total_after = 0
    for row in counts:
        result = written.get((row.participant_id, row.night_id))
        after = result.after if result else 0
        magnitude = f"{result.mean_magnitude:.6f} g" if result else "n/a"
        print(
            f"{row.participant_id}/{row.night_id}: before={row.before:,}, after={after:,}, "
            f"missing/invalid={row.before - row.valid:,}, duplicates={row.valid - after:,}, "
            f"mean magnitude={magnitude}"
        )
        total_before += row.before
        total_after += after
    print(f"Total: before={total_before:,}, after={total_after:,}")
    print(f"Parquet: {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", nargs="+", required=True, help="HDFS files, directories or globs")
    parser.add_argument("--output", required=True, help="New HDFS Parquet output directory")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("PreprocessBIDSleepMotion").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        preprocess(spark, args.input, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
