FROM flink:2.0.2-scala_2.12-java17

ARG FLINK_VERSION=2.0.2
ARG KAFKA_CONNECTOR_VERSION=4.0.1-2.0
ARG ICEBERG_VERSION=1.11.0
ARG HADOOP_VERSION=3.3.6
ARG AWS_SDK_BUNDLE_VERSION=1.12.367
ARG COMMONS_LOGGING_VERSION=1.2

USER root

RUN apt-get update \
    && apt-get install --no-install-recommends -y curl python3 python3-pip python3-venv \
    && python3 -m venv /opt/pyflink-venv \
    && /opt/pyflink-venv/bin/pip install --no-cache-dir "apache-flink==${FLINK_VERSION}" \
    && curl --fail --location --output /opt/flink/lib/flink-sql-connector-kafka.jar \
        "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/iceberg-flink-runtime.jar \
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.0/${ICEBERG_VERSION}/iceberg-flink-runtime-2.0-${ICEBERG_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/iceberg-aws-bundle.jar \
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/hadoop-client-api.jar \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/hadoop-client-runtime.jar \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/${HADOOP_VERSION}/hadoop-client-runtime-${HADOOP_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/hadoop-aws.jar \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/aws-java-sdk-bundle.jar \
        "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
    && curl --fail --location --output /opt/flink/lib/commons-logging.jar \
        "https://repo1.maven.org/maven2/commons-logging/commons-logging/${COMMONS_LOGGING_VERSION}/commons-logging-${COMMONS_LOGGING_VERSION}.jar" \
    && mkdir -p /opt/flink/checkpoints /opt/flink/savepoints /opt/iceberg/warehouse \
    && chown -R flink:flink /opt/flink/checkpoints /opt/flink/savepoints /opt/iceberg \
    && apt-get remove -y curl \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="/opt/pyflink-venv/bin:${PATH}"
ENV PYFLINK_CLIENT_EXECUTABLE="/opt/pyflink-venv/bin/python"

USER flink
