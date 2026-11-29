#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_TOPICS="${KAFKA_TOPICS_BIN:-/opt/kafka/bin/kafka-topics.sh}"

create_topic() {
    local topic=$1
    local partitions=$2
    local retention_ms=$3

    "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" \
        --create --if-not-exists \
        --topic "$topic" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config "retention.ms=$retention_ms"
    echo "ensured topic $topic (partitions=$partitions, retention.ms=$retention_ms)"
}

create_topic file.uploaded 3 604800000
create_topic batch.parsed 3 604800000
create_topic batch.synced 3 604800000
create_topic product.failed 3 2592000000
create_topic file.uploaded.dlq 1 2592000000
create_topic batch.parsed.dlq 1 2592000000
