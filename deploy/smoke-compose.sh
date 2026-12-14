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

find_leader() {
    local deadline=$((SECONDS + 60)) info port
    while (( SECONDS < deadline )); do
        for port in "$@"; do
            info=$(java -jar "$cluster" status 127.0.0.1 "$port" events 0 2>/dev/null || true)
            if [[ "$info" == *"role=LEADER"* && "$info" == *"recentQuorum=true"* ]]; then
                printf '%s
' "$port"
                return
            fi
        done
        sleep 0.25
    done
    return 1
}

verify_local() {
    local port=$1 offset=$2 hex=$3 deadline=$((SECONDS + 40)) result
    while (( SECONDS < deadline )); do
        result=$(java -jar "$cluster" fetch-local 127.0.0.1 "$port" events 0 "$offset" 1 2>/dev/null || true)
        if [[ "$result" == *"offset=$offset valueHex=$hex"* ]]; then return; fi
        sleep 0.2
    done
    printf 'Missing persisted offset %s at node port %s
' "$offset" "$port" >&2
    return 1
}

declare -A mounts=()
for node in 1 2 3; do
    container=$(docker compose ps -q "node-$node")
    mount=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/astrastream"}}{{.Name}}{{end}}{{end}}' "$container")
    [[ -n "$mount" && -z "${mounts[$mount]:-}" ]]
    mounts[$mount]=yes
done

leader=$(find_leader 19092 19093 19094)
java -jar "$broker" --port "$leader" produce events compose-ci | grep 'partition=0 offset=0'
for port in 19092 19093 19094; do verify_local "$port" 0 636f6d706f73652d6369; done

docker compose kill -s SIGKILL "node-$((leader - 19091))"
survivors=()
for port in 19092 19093 19094; do
    if [[ "$port" != "$leader" ]]; then survivors+=("$port"); fi
done
successor=$(find_leader "${survivors[@]}")
java -jar "$broker" --port "$successor" produce events compose-recovery | grep 'partition=0 offset=1'
docker compose up -d "node-$((leader - 19091))"
verify_local "$leader" 1 636f6d706f73652d7265636f76657279

docker compose stop
docker compose up -d
restarted=$(find_leader 19092 19093 19094)
for port in 19092 19093 19094; do
    verify_local "$port" 0 636f6d706f73652d6369
    verify_local "$port" 1 636f6d706f73652d7265636f76657279
done
java -jar "$broker" --port "$restarted" produce events compose-restarted | grep 'partition=0 offset=2'
printf 'Compose smoke passed: unique volumes, replication, forced leader failover, catch-up, and full restart.
'
