FROM apache/spark:4.1.4-java17
COPY streamline-spark/target/streamline-spark-0.1.0-job.jar /opt/streamline/streamline-spark.jar
# The harness runs beside Spark for reconciliation, whose repairs are local
# Spark jobs; it keeps its own classpath.
COPY streamline-harness/target/streamline-harness-0.1.0-job.jar /opt/streamline/harness.jar
