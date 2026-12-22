"""Compare uncached Spark SQL work on equivalent HDFS CSV and Parquet data."""

import argparse
import json
from statistics import median
from time import perf_counter
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions as F

from preprocess_motion import AXES, IDS, RECORDING_PATH


COLUMNS = (*IDS, "timestamp", *AXES)


def read_csv(spark, paths):
    source = (
        spark.read.schema("Timestamp DECIMAL(38,18), x DOUBLE, y DOUBLE, z DOUBLE")
        .option("header", True)
        .option("enforceSchema", False)
        .csv(paths)
    )
    path = F.input_file_name()
    return source.select(
        F.regexp_extract(path, RECORDING_PATH, 1).alias("participant_id"),
        F.regexp_extract(path, RECORDING_PATH, 2).alias("night_id"),
        F.col("Timestamp").alias("timestamp"),
        *AXES,
    )


def check_equivalent(csv, parquet):
    # Opposite weights compare the multiset, including duplicate multiplicity.
    weighted = csv.withColumn("weight", F.lit(1)).unionByName(
        parquet.withColumn("weight", F.lit(-1))
    )
    different = weighted.groupBy(*COLUMNS).agg(
        F.sum("weight").alias("balance")
    ).where("balance != 0").take(1)
    if different:
        raise ValueError("Inputs differ in measurements or recording IDs")


def input_size(spark, data):
    context = spark.sparkContext
    conf = context._jsc.hadoopConfiguration()
    files = data.inputFiles()
    size = 0
    for file in files:
        path = context._jvm.org.apache.hadoop.fs.Path(file)
        size += path.getFileSystem(conf).getFileStatus(path).getLen()
    return len(files), size


def analyze(data):
    x, y, z = (F.col(axis) for axis in AXES)
    return (
        data.withColumn("bin", F.expr("timestamp DIV 30"))
        .withColumn("magnitude", F.sqrt(x * x + y * y + z * z))
        .groupBy(*IDS, "bin")
        .agg(
            F.count("*").alias("sample_count"),
            F.avg("magnitude").alias("mean_magnitude"),
            F.max("magnitude").alias("max_magnitude"),
            F.stddev_samp("magnitude").alias("stddev_magnitude"),
        )
        .collect()
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", nargs="+", required=True, help="Matching HDFS motion.csv files")
    parser.add_argument("--parquet", required=True, help="Matching cleaned Parquet path")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--master-ui", default="http://spark-master:8080", help="Standalone master UI URL")
    args = parser.parse_args()
    if args.runs < 3:
        parser.error("--runs must be at least 3")

    spark = SparkSession.builder.appName("BenchmarkBIDSleepFormats").getOrCreate()
    try:
        context = spark.sparkContext
        context.setLogLevel("WARN")
        if not context.master.startswith("spark://"):
            raise ValueError("Submit this benchmark to the Spark standalone cluster")
        with urlopen(args.master_ui.rstrip("/") + "/json/", timeout=10) as response:
            workers = [worker for worker in json.load(response)["workers"] if worker["state"] == "ALIVE"]
        print(f"Spark {spark.version}, master={context.master}, application={context.applicationId}", flush=True)
        print(f"Workers: {[(w['cores'], w['memory']) for w in workers]} (cores, MiB)", flush=True)
        print(f"Executor memory={context.getConf().get('spark.executor.memory', '1g')}, "
              f"shuffle partitions={spark.conf.get('spark.sql.shuffle.partitions')}", flush=True)
        print("Spark data caching disabled for this benchmark. OS and storage caches are left as-is.", flush=True)

        readers = {
            "CSV": lambda: read_csv(spark, args.csv),
            "Parquet": lambda: spark.read.parquet(args.parquet).select(*COLUMNS),
        }
        check_equivalent(readers["CSV"](), readers["Parquet"]())
        print("Verified exact equivalence of the projected measurements.", flush=True)
        for name, read in readers.items():
            files, size = input_size(spark, read())
            print(f"{name}: {files} data files, {size:,} input bytes", flush=True)
            result = analyze(read())
            print(f"{name} warm-up: {sum(row.sample_count for row in result):,} measurements, "
                  f"{len(result):,} groups", flush=True)

        times = {name: [] for name in readers}
        for run in range(args.runs):
            order = ("CSV", "Parquet") if run % 2 == 0 else ("Parquet", "CSV")
            for name in order:
                start = perf_counter()
                analyze(readers[name]())
                elapsed = perf_counter() - start
                times[name].append(elapsed)
                print(f"Run {run + 1} {name}: {elapsed:.3f} s", flush=True)

        for name, values in times.items():
            print(f"{name} median: {median(values):.3f} s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
