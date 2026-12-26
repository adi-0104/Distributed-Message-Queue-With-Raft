#!/bin/bash
# Print every node's /status once a second. Stop with Ctrl-C.
# Usage (from project/):  ./scripts/watch_status.sh
while true; do
  for port in 8001 8002 8003; do
    printf "%s %s   " "$port" "$(curl -s -m 0.3 localhost:$port/status)"
  done
  echo
  sleep 1
done
