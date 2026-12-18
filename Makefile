# Shortcuts for the local stack. Run from the repo root.
COMPOSE = docker compose -f local/docker-compose.yml

up:            ## start Kafka + Postgres
	$(COMPOSE) up -d

flink-up:      ## also build and start Flink (Python)
	$(COMPOSE) --profile flink up -d --build

down:          ## stop everything (keeps data)
	$(COMPOSE) --profile flink down

reset:         ## stop everything and delete data volumes
	$(COMPOSE) --profile flink down -v

topic:         ## create the orders topic: 3 partitions, keep 7 days
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
	  --create --if-not-exists --topic orders --partitions 3 --replication-factor 1 \
	  --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

venv:          ## Python env for the producer
	python3 -m venv .venv && .venv/bin/pip install -r producer/requirements.txt

produce:       ## send 5 orders a second until Ctrl+C
	.venv/bin/python producer/producer.py

peek:          ## read the first 5 events from the topic
	docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
	  --topic orders --from-beginning --max-messages 5 --property print.key=true

psql:          ## open Postgres
	docker exec -it postgres psql -U orders -d fast_store

.PHONY: up flink-up down reset topic venv produce peek psql
