
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Create a Spark session
spark = (
    SparkSession.builder
    .appName("AccelerometerTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Artificial accelerometer measurements
data = [
    (0, 0.02, 0.05, 0.98),
    (1, 0.03, 0.04, 0.99),
    (2, 0.12, 0.15, 1.03),
    (3, 0.28, 0.21, 1.12),
    (4, 0.01, 0.06, 0.97)
]

columns = ["timestamp", "x", "y", "z"]

# Create a Spark DataFrame
df = spark.createDataFrame(data, columns)

print("Original data:")
df.show()

# Display the data structure
print("Schema:")
df.printSchema()

# Calculate acceleration magnitude
df = df.withColumn(
    "magnitude",
    F.sqrt(
        F.col("x") ** 2
        + F.col("y") ** 2
        + F.col("z") ** 2
    )
)

print("Processed data:")
df.show()

# Calculate summary statistics
print("Summary statistics:")
df.select("magnitude").describe().show()

# Display environment information
print("Spark version:", spark.version)
print("Spark master:", spark.sparkContext.master)
print("Number of partitions:", df.rdd.getNumPartitions())

# Stop the Spark session
spark.stop()
