FROM apache/hadoop:3.4.3

USER root

RUN mkdir -p /data/namenode /data/datanode \
    && chown -R hadoop:users /data

COPY --chown=hadoop:users core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY --chown=hadoop:users hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml

USER hadoop