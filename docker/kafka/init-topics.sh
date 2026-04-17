#!/bin/bash
set -e

KAFKA_BROKER=kafka:9092

create_topic() {
  kafka-topics --bootstrap-server $KAFKA_BROKER \
    --create --if-not-exists \
    --topic $1 --partitions $2 --replication-factor 1 \
    --config retention.ms=$3
}

create_topic ad.click.events 3 604800000
create_topic ad.impression.events 3 604800000
create_topic ad.event.dlq 1 2592000000

echo "=== Topics created ==="
kafka-topics --bootstrap-server $KAFKA_BROKER --list
