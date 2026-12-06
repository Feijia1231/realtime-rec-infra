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

.PHONY: proto gateway gateway-test
proto:
	cd serving/gateway && PATH=$$HOME/go/bin:$$PATH protoc -I proto --go_out=recpb --go_opt=paths=source_relative \
	  --go-grpc_out=recpb --go-grpc_opt=paths=source_relative proto/rec.proto
gateway:
	cd serving/gateway && go run . -redis-addr localhost:6379
gateway-test:
	cd serving/gateway && go vet ./... && go test ./...
