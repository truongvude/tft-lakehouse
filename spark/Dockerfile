FROM bitnamilegacy/spark:3.5.3

USER root

RUN apt-get update -qq && apt-get install curl -qq

RUN curl "https://repo1.maven.org/maven2/org/projectnessie/nessie-integrations/nessie-spark-extensions-3.5_2.12/0.104.5/nessie-spark-extensions-3.5_2.12-0.104.5.jar" -o "$SPARK_HOME/jars/nessie-spark-extensions-3.5_2.12-0.104.5.jar"

RUN curl "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar" -o "$SPARK_HOME/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar"