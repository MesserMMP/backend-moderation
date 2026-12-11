#!/bin/sh
set -eu

for topic in moderation.requests moderation.requests.dlq; do
    if docker compose exec -T redpanda rpk topic list | awk '{print $1}' | grep -Fxq "$topic"; then
        continue
    fi
    case "$topic" in
        moderation.requests) partitions=3 ;;
        moderation.requests.dlq) partitions=1 ;;
    esac
    docker compose exec -T redpanda rpk topic create "$topic" -p "$partitions"
done
