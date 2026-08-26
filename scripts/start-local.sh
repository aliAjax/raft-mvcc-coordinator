#!/bin/sh
set -eu
mkdir -p run
go run ./cmd/server -config configs/node1-cluster.yaml >run/node1.log 2>&1 & echo $! >run/node1.pid
go run ./cmd/server -config configs/node2.yaml >run/node2.log 2>&1 & echo $! >run/node2.pid
go run ./cmd/server -config configs/node3.yaml >run/node3.log 2>&1 & echo $! >run/node3.pid
trap './scripts/stop-local.sh' INT TERM
sleep 3
curl -fsS http://127.0.0.1:18331/readyz
