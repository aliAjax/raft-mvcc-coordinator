#!/bin/sh
set -eu
base=${BASE_URL:-http://127.0.0.1:18331}
auth='Authorization: Bearer development-token'
curl -fsS "$base/healthz"
curl -fsS "$base/readyz"
curl -fsS -H "$auth" -H 'Content-Type: application/json' -d '{"ttl":30}' "$base/v1/lease/grant"
curl -fsS -H "$auth" -H 'Content-Type: application/json' -d '{"key":"/services/api","value":"10.0.0.1:8080","idempotency_key":"smoke-put-1"}' "$base/v1/kv/put"
curl -fsS -H "$auth" -H 'Content-Type: application/json' -d '{"key":"/services/api"}' "$base/v1/kv/get"
curl -fsS -H "$auth" -H 'Content-Type: application/json' -d '{"idempotency_key":"smoke-txn-1","txn":{"if":[{"key":"/services/api","target":"value","op":"=","value":"10.0.0.1:8080"}],"then":[{"type":"put","key":"/leaders/api","value":"node1"}],"else":[]}}' "$base/v1/kv/txn"
curl -fsS -X POST -H "$auth" "$base/v1/snapshots"
curl -fsS "$base/metrics"
