.PHONY: help up down build logs ps spark-batch producer storm dashboard init-dbs healthcheck clean

help:
	@echo "Crime Analytics — Make targets"
	@echo "  make up            Start all containers"
	@echo "  make down          Stop and remove volumes"
	@echo "  make build         Rebuild custom images"
	@echo "  make spark-batch   Run the Spark batch job"
	@echo "  make producer      Run the Kafka producer"
	@echo "  make storm         Run the Python Storm topology"
	@echo "  make dashboard     Run the Next.js dashboard"
	@echo "  make init-dbs      Apply Postgres DDL + Mongo setup"
	@echo "  make healthcheck   Probe service liveness"
	@echo "  make logs          docker compose logs -f"
	@echo "  make ps            Show running services"
	@echo "  make clean         Remove pyc/__pycache__"

up:
	docker compose -f docker/docker-compose.yml up -d

down:
	docker compose -f docker/docker-compose.yml down -v

build:
	docker compose -f docker/docker-compose.yml build

logs:
	docker compose -f docker/docker-compose.yml logs -f --tail=100

ps:
	docker compose -f docker/docker-compose.yml ps

spark-batch:
	bash scripts/run_spark_batch.sh

producer:
	bash scripts/run_producer.sh

storm:
	bash scripts/run_storm.sh

dashboard:
	bash scripts/run_dashboard.sh

init-dbs:
	bash scripts/init_dbs.sh

healthcheck:
	bash scripts/healthcheck.sh

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
