# Big Data Analytics Project Work: Sleep Fragmentation

## Run Spark with HDFS

From the repository root in PowerShell, start both Compose files together so
the Spark driver and worker can reach the NameNode and DataNode on the shared
Docker network. Compose builds the Hadoop image if it is missing.

```powershell
docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d
docker compose -f docker-compose.yml -f docker-compose.spark.yml ps
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T namenode hdfs dfsadmin -report
```

Look for one live DataNode in the HDFS report and an `ALIVE` worker in the Spark
master UI at <http://localhost:18080>. Spark jobs submitted from the master
container use `spark://spark-master:7077` and `hdfs://namenode:9000`.

### Verify a Spark write and read

Run these commands after the DataNode and Spark worker are ready. Each run
creates its own HDFS directory and gives the Spark container user ownership.

```powershell
$smokePath = "/spark-hdfs-smoke-$([guid]::NewGuid().ToString('N'))"
$sparkUser = docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master id -un
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T namenode hdfs dfs -mkdir $smokePath
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T namenode hdfs dfs -chown $sparkUser $smokePath
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.hadoop.dfs.replication=1 /opt/project/src/test_spark_hdfs.py "hdfs://namenode:9000$smokePath/output"
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T namenode hdfs dfs -cat "$smokePath/output/part-*"
```

The PySpark script checks that the read returns exactly the line it wrote.
The HDFS CLI should also print `Spark HDFS round trip`.

To stop all four services and retain the HDFS volumes, use
`docker compose -f docker-compose.yml -f docker-compose.spark.yml stop`.

## Data Ingestion

Download and extract the dataset locally.

You need to make sure the Hadoop containers are running before executing the ingestion script.

Run the following command:

```bash
python src/ingest_data.py --dataset /the_path_to_the_dataset
```
The script uploads the dataset to `/raw` in HDFS and skips existing files and folders.

## Sleep label conversion

We use `expert_label` since these labels were manually reviewed. Unknown labels are kept to avoid messing up the epoch numbering.



Start Hadoop and set the permissions if not already done.
```bash
docker compose exec -T namenode hdfs dfs -mkdir -p /processed
docker compose exec -T namenode hdfs dfs -chown spark /processed
```

Change the dataset path to your own:
```bash
dataset="/path/to/extracted/dataset"
docker compose -f docker-compose.yml -f docker-compose.spark.yml run --rm --no-deps \
  -v "$dataset:/opt/project/bidsleep:ro" spark-master bash
```

Run inside the container:
```javascript
python3 -m pip install --target /tmp/sleep-label-deps scipy
export PYTHONPATH="/tmp/sleep-label-deps${PYTHONPATH:+:$PYTHONPATH}"

/opt/spark/bin/spark-submit --master 'local[2]' /opt/project/src/convert_sleep_labels.py \
  --dataset /opt/project/bidsleep \
  --labels-output hdfs://namenode:9000/processed/sleep_labels \
  --metadata-output hdfs://namenode:9000/processed/recording_metadata
```

Install SciPy again for each new container and change the output paths if rerunning.



Tested on all 253 recordings from 47 participants, resulting in 218,277 sleep labels. The recording metadata is used for movement aggregation.

## Heart rate preprocessing

We group the heart rate readings into 30-second epochs using the recording start time. For each epoch we calculate the average heart rate and count the readings. Epochs without readings are also kept.



Run from the repo folder after converting the sleep labels, with Hadoop running.
```bash
docker compose -f docker-compose.yml -f docker-compose.spark.yml run --rm --no-deps \
  spark-master /opt/spark/bin/spark-submit --master 'local[2]' \
  --conf spark.sql.shuffle.partitions=8 \
  /opt/project/src/preprocess_heart_rate.py \
  --input hdfs://namenode:9000/raw \
  --metadata hdfs://namenode:9000/processed/recording_metadata \
  --output hdfs://namenode:9000/processed/heart_rate
```

Use a different output path if running again.



Tested on all 253 recordings. We got 218,277 epochs, of which 5,913 had no heart rate readings. In total we used 1,256,038 readings.

## Preprocess BIDSleep motion

Pass one or more HDFS recording files or directories to `--input`. The loader
recursively selects `motion.csv` and reads the participant and night from each
file's `BidslabXX/<night>/motion.csv` path. Use a new `--output` directory under
an HDFS parent writable by the Spark user.

```powershell
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/project/src/preprocess_motion.py --input hdfs://namenode:9000/data --output hdfs://namenode:9000/processed/motion/full
```

Parquet stores the timestamp as decimal Unix seconds, with up to 18 fractional
digits. The job drops rows with missing or invalid readings, removes identical
parsed measurements within each recording, and counts the rows read back from
Parquet. It retains the three axes and their vector magnitude in g. BIDSleep
describes the axes as raw accelerometry, and the sample's magnitude is close
to 1 g in quiet intervals. The public documentation does not identify the
exact exported sensor field or its calibration, so the pipeline leaves ENMO
out of the cleaned data. [BIDSleep documentation](https://physionet.org/content/bidsleep-dataset/1.0.1/README.md)

## Aggregate movement into 30-second epochs

`src/aggregate_motion.py` takes cleaned motion Parquet and the recording metadata
Parquet from the label converter. Pass
`hdfs://namenode:9000/processed/recording_metadata` to `--metadata` if you used
the path above. The metadata has one row per `participant_id` and `night_id`.
It stores `rec_start_unix` as decimal Unix seconds from `labels.mat` and
`label_count` as the number of 30-second label positions. Include any unknown positions in that
count so the time grid stays aligned. Convert the original Eastern wall
time using `America/New_York` and resolve any ambiguous local time from
source metadata before passing it to Spark.

Epoch 1 covers `[rec_start_unix, rec_start_unix + 30)`. Samples at or after
the end of the last labeled epoch, or before epoch 1, are excluded and
counted. Every metadata epoch is retained, including empty ones. The
output contains mean and maximum magnitude in g, sample standard deviation
(null for fewer than two samples), sample count, and `is_incomplete` based
on the required `--min-samples` threshold. Replace the paths and choose a
coverage threshold for your recordings. The example uses 1,500 samples
per epoch at a nominal 50 Hz.

```powershell
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/project/src/aggregate_motion.py --motion '<motion-parquet-uri>' --metadata '<metadata-parquet-uri>' --min-samples 1500 --output '<new-epoch-parquet-uri>'
```

## Awakening detection

We detect nighttime awakenings and extract the five minutes of sleep before each awakening. The results are saved in HDFS under `/processed/awakening_windows`.
```bash
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master \
  /opt/spark/bin/spark-submit --master 'local[2]' /opt/project/src/detect_awakenings.py \
  --input hdfs://namenode:9000/processed/sleep_labels \
  --output hdfs://namenode:9000/processed/awakening_windows
```

If the results already exist, skip the command above.



We export local CSV copies for the analysis without changing the original Parquet files in HDFS.
```bash
docker compose -f docker-compose.yml -f docker-compose.spark.yml exec -T spark-master \
  /opt/spark/bin/spark-submit --master 'local[2]' /opt/project/src/export_awakening_csv.py
```

Open `notebooks/awakening_analysis.ipynb` and run all cells to view the results.



With our current criteria, we included 1,181 out of 1,537 detected awakenings across 253 recordings.
