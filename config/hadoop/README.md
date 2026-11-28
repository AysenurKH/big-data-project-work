# Hadoop notes

## Context
HDFS is being used with the purpose of storing the raw data. The operating mode of hadoop selected is Pseudo-distributed mode, meaning that the components run as separate processes but on the same computer. It's decided of using single-node as we're using and testing locally without multiple computers.

## Environment
- windows
- unbuntu through WSL2
- java OpenJDK 11.0.33.1
- Pseudo-distributed
- replication factor 1
- Hadoop 3.4.3

## Config
- `hadoop-env.sh` 
- `core-site.xml` 
- `hdfs-site.xml`

UI is at: http://localhost:9870

## Commands
NameNode has to be formatted before using HDFS for the first time. This initializes the filesystem metadata.
```bash
hdfs namenode -format
```
(run this command only once! o.o)


NameNode and DataNode separately to avoid ssh configuration.
```bash
hdfs --daemon start namenode
hdfs --daemon start datanode
```


```bash
hdfs --daemon stop datanode
hdfs --daemon stop namenode
```

Check that the NameNode and DataNode are running:
```bash
jps
```

Check storage capacity, active DataNodes and filesystem health:
```bash
hdfs dfsadmin -report
```

## Configuration paths
Is important to adjust the Java installation path and storage directories to mach your local environment.