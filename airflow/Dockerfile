FROM apache/airflow:3.0.6

ENV AIRFLOW_HOME=/opt/airflow
ENV HOME=/home/airflow

WORKDIR $AIRFLOW_HOME

USER root
RUN apt-get update -qq && apt-get install unzip -y -qq && apt-get install -y python3-pip && apt-get install openjdk-17-jdk -y -qq
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"


# SHELL ["/bin/bash", "-o", "pipefail", "-e", "-u", "-x", "-c"]

RUN curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip" \
    && unzip awscliv2.zip \
    && ./aws/install \
    && aws --version \
    && rm -rf aws*


USER $AIRFLOW_UID

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt