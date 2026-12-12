#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

output="${EVIDENCE_DIR:-evidence/raw}"
mkdir -p "$output"
input=/lab/input/events.csv
run="/lab/output/run-$(date +%s)-$$"

hdfs() {
    docker compose exec -T namenode hdfs "$@"
}

fsck() {
    hdfs fsck "$input" -files -blocks -locations
}

wait_for_fsck() {
    local pattern=$1 destination=$2 attempt
    for attempt in {1..30}; do
        if fsck > "$destination" 2>&1 && grep -Eq "$pattern" "$destination"; then
            return
        fi
        sleep 3
    done
    cat "$destination" >&2
    return 1
}

job() {
    docker compose run --rm -T --no-deps mapreduce "$1" "$input" "$run/$2" > "$output/$2.log" 2>&1 ||
        { tail -60 "$output/$2.log" >&2; return 1; }
    grep -E 'Map input records=|Map output records=|Combine output records=|Reduce input records=|INVALID_ROWS=' "$output/$2.log"
    hdfs dfs -cat "$run/$2/part-r-00000" > "$output/$2.tsv"
    cat "$output/$2.tsv"
}

run_hadoop() {
    docker compose up -d --build hdfs-init
    docker compose wait hdfs-init
    fsck | tee "$output/01-hdfs-blocks.txt"
    {
        printf '=== Without combiner ===\n'
        job off without-combiner
        printf '\n=== With combiner ===\n'
        job on with-combiner
        diff -u "$output/without-combiner.tsv" "$output/with-combiner.tsv"
        off=$(sed -n 's/.*Reduce input records=//p' "$output/without-combiner.log" | tail -1)
        on=$(sed -n 's/.*Reduce input records=//p' "$output/with-combiner.log" | tail -1)
        test "$on" -lt "$off"
        grep -Eq 'INVALID_ROWS=[1-9][0-9]*' "$output/with-combiner.log"
        printf 'Same result, reducer input %s -> %s\n' "$off" "$on"
    } | tee "$output/02-combiner.txt"
    (
        trap 'docker compose start datanode-3 >/dev/null' EXIT
        docker compose stop datanode-3
        wait_for_fsck 'Under[- ]replicated blocks:[[:space:]]+[1-9]' "$output/hdfs-degraded.txt"
        grep -E 'Live datanodes|Under[- ]replicated|Status:' "$output/hdfs-degraded.txt"
        hdfs dfs -checksum "$input"
        job on one-datanode-down
        diff -u "$output/with-combiner.tsv" "$output/one-datanode-down.tsv"
        docker compose start datanode-3
        wait_for_fsck 'Under[- ]replicated blocks:[[:space:]]+0([[:space:]]|$)' "$output/hdfs-recovered.txt"
        grep -E 'Live datanodes|Under[- ]replicated|Status:' "$output/hdfs-recovered.txt"
        trap - EXIT
        printf 'VERIFY OK\n'
    ) | tee "$output/03-hdfs-outage.txt"
}

ch() {
    docker compose exec -T clickhouse sh -ec 'exec clickhouse-client --user default --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"
}

analyst() {
    docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password ddia-local-analyst "$@"
}

run_clickhouse() {
    docker compose up -d clickhouse
    for attempt in {1..100}; do
        if [ "$(ch --query 'SELECT count() FROM lab.events' 2>/dev/null || true)" = 10000000 ]; then
            break
        fi
        sleep 2
    done
    test "$(ch --query 'SELECT count() FROM lab.events')" = 10000000
    if analyst --query 'INSERT INTO lab.events SELECT * FROM lab.events LIMIT 0' >"$output/clickhouse-write-check.txt" 2>&1; then
        echo 'Unexpectedly wrote as analyst_ro' >&2
        return 1
    fi
    grep -Ei 'readonly|not enough privileges|access denied' "$output/clickhouse-write-check.txt"
    for query in 01_hourly 02_top_buyers 03_quantiles; do
        analyst --queries-file "/queries/$query.sql" >"$output/clickhouse-$query.tsv"
        printf '\n=== %s (%s rows) ===\n' "$query" "$(wc -l <"$output/clickhouse-$query.tsv")"
        head -12 "$output/clickhouse-$query.tsv"
    done
    printf 'VERIFY OK\n'
}

run_redis() {
    docker compose up -d redis
    for attempt in {1..30}; do
        if docker compose exec -T redis redis-cli ping 2>/dev/null | grep -qx PONG; then
            break
        fi
        sleep 1
    done
    docker compose exec -T redis sh /lab/run.sh | tee "$output/redis.txt"
}

case "${1:-all}" in
    hadoop) run_hadoop ;;
    clickhouse) run_clickhouse ;;
    redis) run_redis ;;
    all) run_hadoop; run_clickhouse; run_redis ;;
    *) printf 'Usage: %s [all|hadoop|clickhouse|redis]\n' "$0" >&2; exit 2 ;;
esac

