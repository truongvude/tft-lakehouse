FROM apache/airflow:3.0.6

ENV AIRFLOW_HOME=/opt/airflow
ENV HOME=/home/airflow

WORKDIR $AIRFLOW_HOME

USER root
RUN apt-get update -qq && apt-get install unzip -y -qq && apt-get install -y python3-pip && apt-get install openjdk-17-jdk -y -qq
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"


# SHELL ["/bin/bash", "-o", "pipefail", "-e", "-u", "-x", "-c"]
RUN mkdir jars

RUN curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip" \
    && unzip awscliv2.zip \
    && ./aws/install \
    && aws --version \
    && rm -rf aws*


RUN curl "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" -o "${AIRFLOW_HOME}/jars/hadoop-aws-3.3.4.jar"
RUN curl "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar" -o "${AIRFLOW_HOME}/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar"
RUN curl "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" -o "${AIRFLOW_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar"
RUN curl "https://repo1.maven.org/maven2/org/projectnessie/nessie-integrations/nessie-spark-extensions-3.5_2.12/0.104.5/nessie-spark-extensions-3.5_2.12-0.104.5.jar" -o "${AIRFLOW_HOME}/jars/nessie-spark-extensions-3.5_2.12-0.104.5.jar"


USER $AIRFLOW_UID

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt