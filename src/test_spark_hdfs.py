"""Check that a standalone Spark job can write and read a text file in HDFS."""

import argparse

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", help="Unused output path under hdfs://namenode:9000")
    args = parser.parse_args()
    if not args.output.startswith("hdfs://"):
        parser.error("output must be an hdfs:// URI")

    spark = SparkSession.builder.appName("SparkHdfsSmokeTest").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        master = spark.sparkContext.master
        if not master.startswith("spark://"):
            raise RuntimeError(f"Expected a standalone Spark master, got {master}")

        expected = "Spark HDFS round trip"
        spark.createDataFrame([(expected,)], ["value"]).coalesce(1).write.text(args.output)
        actual = [row.value for row in spark.read.text(args.output).collect()]
        if actual != [expected]:
            raise RuntimeError(f"HDFS round trip returned {actual!r}, expected {[expected]!r}")

        print(f"PASS: Spark {spark.version} on {master} wrote and read {args.output}")
        print(f"Read back: {actual[0]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
