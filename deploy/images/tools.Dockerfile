# The load driver and the harness, plus kubectl for fault injection.
FROM eclipse-temurin:17-jre
ARG KUBECTL=v1.37.3
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL}/bin/linux/amd64/kubectl" \
 && chmod +x /usr/local/bin/kubectl && rm -rf /var/lib/apt/lists/*
COPY streamline-load/target/streamline-load-0.1.0-job.jar /opt/streamline/load.jar
COPY streamline-harness/target/streamline-harness-0.1.0-job.jar /opt/streamline/harness.jar
