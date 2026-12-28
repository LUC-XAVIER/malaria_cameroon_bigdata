FROM apache/spark:3.5.5-python3

USER root

# Pin Hadoop AWS S3A (matching Hadoop 3.3.4 bundled in Spark 3.5.5) and PostgreSQL JDBC driver
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.5

RUN curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      -o "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar" && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      -o "/opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      -o "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"

RUN printf '%s\n' \
      "53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a  /opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      "873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5  /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      "69020b3bd20984543e817393f2e6c01a890ef2e37a77dd11d6d8508181d079ab  /opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      | sha256sum -c - && \
    chmod 0644 \
      "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      "/opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --prefer-binary -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

WORKDIR /opt/project
USER 185
