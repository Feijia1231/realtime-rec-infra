.PHONY: up down topics test
up:
	docker compose -f infra/docker-compose.yml up -d
down:
	docker compose -f infra/docker-compose.yml down
topics:
	docker exec rri-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
	  --create --if-not-exists --topic events --partitions 8 --replication-factor 1
test:
	.venv/bin/pytest -q tests
