FROM flink:2.3.0-java17
# GCS for checkpoints and savepoints, loaded as a plugin so its Hadoop stays
# apart from the job's.
RUN mkdir -p /opt/flink/plugins/gs-fs-hadoop \
 && cp /opt/flink/opt/flink-gs-fs-hadoop-2.3.0.jar /opt/flink/plugins/gs-fs-hadoop/
COPY streamline-flink/target/streamline-flink-0.1.0-job.jar /opt/flink/usrlib/streamline.jar
