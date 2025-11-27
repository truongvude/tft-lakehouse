.PHONY: minio nessie-catalog airflow-postgres spark trino metabase down all help

help: ## Show all commands
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' Makefile | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

all: ## Run all services
	minio nessie-catalog airflow-postgres spark trino metabase

minio: ## Run MinIO and init bucket
	docker compose -f minio/docker-compose.yaml up -d minio mc

nessie-catalog: ## Init and run Nessie catalog
	docker compose -f minio/docker-compose.yaml up -d nessie-init nessie-catalog

airflow-postgres: ## Run Airflow lightweight
	docker compose -f airflow/docker-compose-lightweight.yaml up -d

spark: ## Run Spark cluster (include 1 master and 2 workers)
	docker compose -f spark/docker-compose.yaml up -d

trino: ## Run Trino cluster (include 1 coordinator and 1 worker)
	docker compose -f trino/docker-compose.yaml up -d trino-coordinator trino-worker

metabase: ## Run Metabase
	docker compose -f trino/docker-compose.yaml up -d metabase

down: ## Down all composes
	docker compose -f minio/docker-compose.yaml down
	docker compose -f airflow/docker-compose-lightweight.yaml down
	docker compose -f spark/docker-compose.yaml down
	docker compose -f trino/docker-compose.yaml down