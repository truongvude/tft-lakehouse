import os
import json

def get_jars(home_dir):
    spark_jars = f"{home_dir}/jars/hadoop-aws-3.3.4.jar,{home_dir}/jars/aws-java-sdk-bundle-1.12.262.jar,{home_dir}/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar,{home_dir}/jars/nessie-spark-extensions-3.5_2.12-0.104.5.jar"
    return spark_jars

def save_to_json(content, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(content, f, indent=2)
    
    return path
