import csv
from pathlib import Path

from pyspark.sql import SparkSession


spark = SparkSession.builder.appName("Export awakening data").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

hdfs_folder = "hdfs://namenode:9000/processed"
output_folder = Path("/opt/project/data/awakening_analysis")
output_folder.mkdir(parents=True, exist_ok=True)

for dataset in ["awakening_windows", "sleep_labels"]:
    table = spark.read.parquet(f"{hdfs_folder}/{dataset}")
    rows = table.collect()
    csv_path = output_folder / f"{dataset}.csv"

    with csv_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(table.columns)
        writer.writerows(rows)

    print(f"Exported {len(rows):,} rows to {csv_path.name}")

spark.stop()
