# Hadoop notes

Hadoop is now running in docker using 2 separete containers: Datanode and NameNode

## Environment
- java OpenJDK 11
- Docker and Docker Compose
- replication factor 1
- Hadoop 3.4.3

## commands
### Start Hadoop

Run from the repository root:

´docker compose up -d --build´

### Verify HDFS

```bash
docker compose ps
docker compose exec namenode hdfs dfsadmin -report
```

UI at http://localhost:9870.

### Access HDFS

´docker compose exec namenode hdfs dfs -ls /´

Internal HDFS address: hdfs://namenode:9000

### Stop Hadoop

´docker compose down´

HDFS data is preserved in Docker volumes. Dont use docker compose down -v unless the goal is to delete the stored data.

## testing/checking

I tested the setup by using subject Bidslab00 from the dataset. A total of 21 files were successfully uploaded to HDFS