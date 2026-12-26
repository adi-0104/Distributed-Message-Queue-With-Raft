#!/bin/bash
# Pretend to be a candidate and ask one node for its vote.
# Usage (from project/):  ./scripts/request_vote.sh PORT TERM CANDIDATE_ID
# Example:                ./scripts/request_vote.sh 8003 50 0
curl -s -X POST "localhost:$1/raft/request_vote" \
  -H 'Content-Type: application/json' \
  -d "{\"term\": $2, \"candidate_id\": $3, \"last_log_index\": 0, \"last_log_term\": 0}"
echo
