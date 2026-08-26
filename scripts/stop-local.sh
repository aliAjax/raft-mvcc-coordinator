#!/bin/sh
set -eu
for file in run/node1.pid run/node2.pid run/node3.pid; do
  if [ -f "$file" ]; then kill "$(cat "$file")" 2>/dev/null || true; fi
done
rm -f run/node1.pid run/node2.pid run/node3.pid
