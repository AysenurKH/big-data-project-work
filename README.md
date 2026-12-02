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
