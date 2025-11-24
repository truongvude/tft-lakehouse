.PHONY: minio nessie-catalog airflow-postgres spark trino metabase down all

all: minio nessie-catalog airflow-postgres spark trino metabase

minio: 
	docker compose -f minio/docker-compose.yaml up -d minio mc

nessie-catalog:
	docker compose -f minio/docker-compose.yaml up -d nessie-init nessie-catalog

airflow-postgres:
	docker compose -f airflow/docker-compose-lightweight.yaml up -d

spark:
	docker compose -f spark/docker-compose.yaml up -d

trino:
	docker compose -f trino/docker-compose.yaml up -d trino-coordinator trino-worker

metabase:
	docker compose -f trino/docker-compose.yaml up -d metabase

down:
	docker compose -f minio/docker-compose.yaml down
	docker compose -f airflow/docker-compose-lightweight.yaml down
	docker compose -f spark/docker-compose.yaml down
	docker compose -f trino/docker-compose.yaml down