"""Summarize BIDSleep heart rate in the same 30-second epochs as the sleep labels."""

import argparse

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="HDFS directory containing the heart rate files")
    parser.add_argument("--metadata", required=True, help="Recording metadata Parquet path")
    parser.add_argument("--output", required=True, help="New heart rate Parquet path")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("PreprocessBIDSleepHeartRate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw_heart_rate = spark.read.csv(
        args.input,
        schema="raw_timestamp STRING, raw_bpm STRING",
        header=False,
        recursiveFileLookup=True,
        pathGlobFilter="hr.csv",
    )
    path_parts = F.split(F.input_file_name(), "/")
    participant_id = F.element_at(path_parts, -3)
    night_id = F.element_at(path_parts, -2)
    heart_rate = raw_heart_rate.select(
        participant_id.alias("participant_id"),
        night_id.alias("night_id"),
        F.expr("try_cast(raw_timestamp AS DECIMAL(30,18))").alias("timestamp"),
        F.expr("try_cast(raw_bpm AS DOUBLE)").alias("bpm"),
    )
    missing_value = F.col("timestamp").isNull() | F.col("bpm").isNull()
    print(f"Skipped {heart_rate.filter(missing_value).count():,} rows without a readable timestamp or bpm")
    heart_rate = heart_rate.filter(~missing_value)

    metadata = spark.read.parquet(args.metadata)
    recording_keys = ["participant_id", "night_id"]
    epoch_keys = ["participant_id", "night_id", "epoch_index"]

    # timestamps relative to the recording start
    timed_readings = heart_rate.join(metadata, recording_keys).withColumn(
        "elapsed_seconds", F.col("timestamp") - F.col("rec_start_unix")
    )
    labelled_readings = timed_readings.filter(F.col("elapsed_seconds") >= 0)
    labelled_readings = labelled_readings.withColumn("epoch_index", F.expr("(elapsed_seconds DIV 30) + 1"))
    labelled_readings = labelled_readings.filter(F.col("epoch_index") <= F.col("label_count"))

    heart_rate_summary = labelled_readings.groupBy(epoch_keys).agg(
        F.avg("bpm").alias("mean_hr"),
        F.count("*").alias("hr_sample_count"),
    )

    # keep epochs with missing hr too
    epoch_numbers = F.sequence(F.lit(1), F.col("label_count"))
    labelled_epochs = metadata.select("participant_id", "night_id", F.explode(epoch_numbers).alias("epoch_index"))
    labelled_epochs = labelled_epochs.withColumn("epoch_index", F.col("epoch_index").cast("bigint"))
    heart_rate_epochs = labelled_epochs.join(heart_rate_summary, epoch_keys, "left")
    heart_rate_epochs = heart_rate_epochs.fillna(0, subset=["hr_sample_count"])
    heart_rate_epochs.write.mode("errorifexists").parquet(args.output)
    spark.stop()


if __name__ == "__main__":
    main()
