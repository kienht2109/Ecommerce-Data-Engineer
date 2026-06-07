FROM apache/spark:3.5.5

ARG ICEBERG_VERSION=1.10.1

USER root

ADD --chmod=0644 \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    /opt/spark/jars/iceberg-spark-runtime.jar
ADD --chmod=0644 \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    /opt/spark/jars/iceberg-aws-bundle.jar

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /tmp

CMD ["sleep", "infinity"]
