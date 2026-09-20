FROM apache/spark:4.1.4-java17
COPY streamline-spark/target/streamline-spark-0.1.0-job.jar /opt/streamline/streamline-spark.jar
