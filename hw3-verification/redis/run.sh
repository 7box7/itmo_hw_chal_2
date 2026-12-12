#!/bin/sh
set -eu

test_id="hw3:$(date +%s):$$"
counter="$test_id:window"
accepted="$test_id:accepted"
rejected="$test_id:rejected"
operations=10000
limit=1000
window=120
script=$(cat /lab/rate-limit.lua)
trap 'redis-cli DEL "$counter" "$accepted" "$rejected" >/dev/null' EXIT

printf '%s\n' '=== Redis settings ==='
redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
printf '\n%s\n' '=== Concurrent workload ==='
redis-benchmark -q -c 32 -n "$operations" EVAL "$script" 3 "$counter" "$accepted" "$rejected" "$window" "$limit"
printf '\n%s\n' '=== Decisions and TTL ==='
actual_accepted=$(redis-cli --raw GET "$accepted")
actual_rejected=$(redis-cli --raw GET "$rejected")
ttl=$(redis-cli --raw TTL "$counter")
printf 'requests=%s accepted=%s rejected=%s ttl_seconds=%s\n' "$operations" "$actual_accepted" "$actual_rejected" "$ttl"
test "$actual_accepted" -eq "$limit"
test "$actual_rejected" -eq "$((operations - limit))"
test "$ttl" -gt 0
printf '%s\n' 'VERIFY OK'

