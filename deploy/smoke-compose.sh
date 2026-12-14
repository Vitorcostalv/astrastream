#!/usr/bin/env bash
set -euo pipefail

export ASTRA_CLUSTER_KEY="${ASTRA_CLUSTER_KEY:-$(openssl rand -hex 32)}"
export COMPOSE_PROJECT_NAME="astrastream-smoke-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-0}-$$"
on_exit() {
    local code=$?
    if (( code != 0 )); then docker compose logs --no-color >&2 || true; fi
    docker compose down -v || true
    return "$code"
}
trap on_exit EXIT
docker compose up -d --build
cluster=cluster/target/cluster-0.1.0-SNAPSHOT.jar
broker=broker/target/broker-0.1.0-SNAPSHOT.jar

leader=
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    for port in 19092 19093 19094; do
        info=$(java -jar "$cluster" status 127.0.0.1 "$port" events 0 2>/dev/null || true)
        if [[ "$info" == *"role=LEADER"* && "$info" == *"recentQuorum=true"* ]]; then
            leader=$port
            break 2
        fi
    done
    sleep 0.25
done
[[ -n "$leader" ]]
java -jar "$broker" --port "$leader" produce events compose-ci | grep 'partition=0 offset=0'
deadline=$((SECONDS + 30))
for port in 19092 19093 19094; do
    visible=
    while (( SECONDS < deadline )); do
        result=$(java -jar "$cluster" fetch-local 127.0.0.1 "$port" events 0 0 10 2>/dev/null || true)
        if [[ "$result" == *"offset=0 valueHex=636f6d706f73652d6369"* ]]; then
            visible=yes
            break
        fi
        sleep 0.2
    done
    [[ "$visible" == yes ]]
done
printf 'Compose smoke passed: leader and matching replicated offset on all three services.\n'
