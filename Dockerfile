FROM apache/airflow:3.3.1

# Switch to root so we can install system packages and Apache Spark
USER root

# Install Java 17 (required by Spark/Scala), procps (ps command), and curl
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless procps curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Configure Spark and Java environment variables
ENV SPARK_VERSION=3.5.5
ENV SPARK_HOME=/opt/spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Download and extract Apache Spark into /opt/spark
RUN curl -fSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    | tar -xz -C /opt \
    && mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" "${SPARK_HOME}"

# Add Spark binaries (spark-shell, spark-submit) to PATH
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"

# Switch back to the non-root airflow user
USER airflow

# Install matplotlib for Gold-layer analytics charts
RUN pip install --no-cache-dir matplotlib
