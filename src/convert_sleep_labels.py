"""Convert BIDSleep MATLAB labels and recording metadata to Parquet."""

import argparse
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from scipy.io import loadmat


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True, help="Local extracted dataset folder")
    parser.add_argument("--labels-output", required=True, help="New sleep labels Parquet path")
    parser.add_argument("--metadata-output", required=True, help="New recording metadata Parquet path")
    args = parser.parse_args()

    label_files = sorted(args.dataset.glob("Bidslab*/*/labels.mat"))
    if not label_files:
        parser.error(f"No labels.mat files found under {args.dataset}")

    eastern_time = ZoneInfo("America/New_York")
    sleep_label_rows = []
    recording_metadata_rows = []

    for label_file in label_files:
        night_folder = label_file.parent
        participant_id = night_folder.parent.name
        night_id = night_folder.name
        recording = loadmat(label_file, variable_names=["recStart", "expert_label"])

        start_text = recording["recStart"].item()
        local_start = datetime.strptime(start_text, "%Y-%m-%d %H:%M:%S")
        recording_start = local_start.replace(tzinfo=eastern_time)
        # A clock change can give the same local time two different offsets.
        first_offset = recording_start.utcoffset()
        second_offset = recording_start.replace(fold=1).utcoffset()
        if first_offset != second_offset:
            raise ValueError(f"{label_file}: {start_text} needs clarification because of a clock change")
        rec_start_unix = Decimal(int(recording_start.timestamp()))

        expert_labels = recording["expert_label"].ravel()
        label_count = len(expert_labels)
        recording_metadata_rows.append((participant_id, night_id, rec_start_unix, label_count))

        # Keep Unknown labels so the later epochs still line up.
        for epoch_index, sleep_stage in enumerate(expert_labels, start=1):
            sleep_label_rows.append((participant_id, night_id, epoch_index, int(sleep_stage)))

    spark = SparkSession.builder.appName("ConvertBIDSleepLabels").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sleep_labels = spark.createDataFrame(
        sleep_label_rows,
        "participant_id STRING, night_id STRING, epoch_index BIGINT, sleep_stage INT",
    )
    recording_metadata = spark.createDataFrame(
        recording_metadata_rows,
        "participant_id STRING, night_id STRING, rec_start_unix DECIMAL(30,18), label_count INT",
    )
    recording_metadata.write.mode("errorifexists").parquet(args.metadata_output)
    sleep_labels.write.mode("errorifexists").parquet(args.labels_output)
    spark.stop()


if __name__ == "__main__":
    main()
