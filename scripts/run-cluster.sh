#!/usr/bin/env bash
# Starts a local 3-node raftkv cluster (ports 8081-8083) from the built jar.
# Usage: scripts/run-cluster.sh [data-dir]   (Ctrl-C stops all nodes)
set -euo pipefail

cd "$(dirname "$0")/.."
DATA="${1:-./data}"
JAR="$(ls target/raftkv-*.jar 2>/dev/null | grep -v -- '-sources' | head -1 || true)"
if [ -z "$JAR" ]; then
  echo "building..." >&2
  mvn -B -q -DskipTests package
  JAR="$(ls target/raftkv-*.jar | head -1)"
fi

PEERS="n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://127.0.0.1:8083"
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT INT TERM

for id in n1 n2 n3; do
  java -jar "$JAR" --id "$id" --data "$DATA/$id" --peers "$PEERS" &
  pids+=("$!")
done

echo "cluster up: curl -L -X PUT -d hello http://127.0.0.1:8081/kv/greeting"
wait
