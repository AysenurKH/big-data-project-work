import unittest
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession

from aggregate_motion import aggregate_motion


def synthetic_recording(spark):
    local_start = datetime(2024, 7, 1, 22, tzinfo=ZoneInfo("America/New_York"))
    assert local_start.astimezone(timezone.utc) == datetime(2024, 7, 2, 2, tzinfo=timezone.utc)
    origin = Decimal(int(local_start.timestamp()))
    samples = [
        ("-0.000000000000000001", 100.0),
        ("0", 1.0),
        ("29.999999999999999999", 3.0),
        ("30", 5.0),
        ("119.999999999999999999", 7.0),
        ("120", 100.0),
    ]
    motion = spark.createDataFrame(
        [("Synthetic", "1", origin + Decimal(offset), magnitude) for offset, magnitude in samples],
        "participant_id STRING, night_id STRING, timestamp DECIMAL(38,18), magnitude DOUBLE",
    )
    metadata = spark.createDataFrame(
        [("Synthetic", "1", origin, 4)],
        "participant_id STRING, night_id STRING, rec_start_unix DECIMAL(30,18), label_count INT",
    )
    return motion, metadata


class MotionEpochTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]").appName("TestMotionEpochs")
            .config("spark.sql.shuffle.partitions", "2").getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_boundaries_statistics_and_incomplete_epochs(self):
        motion, metadata = synthetic_recording(self.spark)
        epochs, audit = aggregate_motion(motion, metadata, min_samples=2)
        self.assertEqual((audit.before_interval, audit.after_interval), (1, 1))
        rows = epochs.orderBy("epoch_index").collect()
        self.assertEqual([row.epoch_index for row in rows], [1, 2, 3, 4])
        self.assertEqual([row.sample_count for row in rows], [2, 1, 0, 1])
        self.assertEqual([row.is_incomplete for row in rows], [False, True, True, True])
        self.assertEqual([row.mean_movement for row in rows], [2.0, 5.0, None, 7.0])
        self.assertEqual([row.max_movement for row in rows], [3.0, 5.0, None, 7.0])
        self.assertAlmostEqual(rows[0].stddev_movement, 2 ** 0.5)
        self.assertTrue(all(row.stddev_movement is None for row in rows[1:]))

    def test_missing_and_duplicate_metadata(self):
        motion, metadata = synthetic_recording(self.spark)
        with self.assertRaisesRegex(ValueError, "lack recording metadata"):
            aggregate_motion(motion, metadata.limit(0), min_samples=2)
        with self.assertRaisesRegex(ValueError, "one metadata row"):
            aggregate_motion(motion, metadata.union(metadata), min_samples=2)


if __name__ == "__main__":
    unittest.main()
