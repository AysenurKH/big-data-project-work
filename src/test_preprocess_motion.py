import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from preprocess_motion import clean_motion, parse_motion, read_motion


class MotionPreprocessingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("TestMotionPreprocessing")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_numeric_cleaning_and_magnitude(self):
        timestamp = "1638504587.4713101"
        source = self.spark.createDataFrame(
            [
                (timestamp, "-3", "4", "12"),
                (timestamp, "-3", "4", "12"),
                (timestamp, "0", "0", "1"),
                ("1638504587.4713102", "0", "0", "1"),
                (timestamp, None, "4", "12"),
                (timestamp, "bad", "4", "12"),
                (timestamp, "-3", "NaN", "12"),
                (timestamp, "-3", "4", "Infinity"),
                ("", "-3", "4", "12"),
                ("1.1234567890123456789", "-3", "4", "12"),
            ],
            "Timestamp STRING, x STRING, y STRING, z STRING",
        ).selectExpr("'Bidslab00' AS participant_id", "'1' AS night_id", "*")

        rows = clean_motion(parse_motion(source)).collect()
        self.assertCountEqual(
            [(row.timestamp, row.magnitude) for row in rows],
            [
                (Decimal(timestamp), 13.0),
                (Decimal(timestamp), 1.0),
                (Decimal("1638504587.4713102"), 1.0),
            ],
        )

    def test_recording_ids_and_parquet_round_trip(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for participant, night in (("Bidslab00", "1"), ("Bidslab00", "2"), ("Bidslab01", "1")):
                recording = root / "raw" / participant / night
                recording.mkdir(parents=True)
                (recording / "motion.csv").write_text("Timestamp,x,y,z\n1638504587.4713101,0,0,0\n")
                (recording / "hr.csv").write_text("excluded\n")

            source = read_motion(self.spark, [str(root / "raw")])
            output = str(root / "parquet")
            clean_motion(parse_motion(source)).write.parquet(output)
            rows = self.spark.read.parquet(output).collect()

        self.assertCountEqual(
            [(row.participant_id, row.night_id) for row in rows],
            [("Bidslab00", "1"), ("Bidslab00", "2"), ("Bidslab01", "1")],
        )
        for row in rows:
            self.assertEqual(row.timestamp, Decimal("1638504587.4713101"))
            self.assertEqual(row.magnitude, 0)


if __name__ == "__main__":
    unittest.main()
