"""Find awakenings with five minutes of known sleep before them."""

import argparse

from pyspark.sql import SparkSession, Window, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Sleep labels Parquet path")
    parser.add_argument("--output", required=True, help="New awakening windows Parquet path")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("DetectBIDSleepAwakenings").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    sleep_labels = spark.read.parquet(args.input)
    night_window = Window.partitionBy("participant_id", "night_id")

    # TODO: confirm the awakening rules
    window_epochs = 10
    previous_epochs = night_window.orderBy("epoch_index").rowsBetween(-window_epochs, -1)

    is_sleep = F.col("sleep_stage").isin(1, 2, 3, 4)
    sleep_epoch = F.when(is_sleep, F.col("epoch_index"))

    # check if the person goes back to sleep
    last_sleep_epoch = F.max(sleep_epoch).over(night_window)
    previous_sleep_count = F.count(sleep_epoch).over(previous_epochs)
    sleep_labels = sleep_labels.withColumn("last_sleep_epoch", last_sleep_epoch)
    sleep_labels = sleep_labels.withColumn("previous_sleep_count", previous_sleep_count)

    awakenings = sleep_labels.filter(
        (F.col("sleep_stage") == 0)
        & (F.col("previous_sleep_count") == window_epochs)
        & (F.col("epoch_index") < F.col("last_sleep_epoch"))
    )

    # TODO: confirm the output columns and window endpoints
    awakening_windows = awakenings.select(
        "participant_id",
        "night_id",
        F.col("epoch_index").alias("awakening_epoch"),
        (F.col("epoch_index") - window_epochs).alias("start_epoch"),
        (F.col("epoch_index") - 1).alias("end_epoch"),
    )

    awakening_windows.write.mode("errorifexists").parquet(args.output)
    spark.stop()


if __name__ == "__main__":
    main()
