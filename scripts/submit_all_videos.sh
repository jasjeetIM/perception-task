#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REQUEST_DIR="${REQUEST_DIR:-$SCRIPT_DIR/../samples/task-requests}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-3}"

shopt -s nullglob
request_files=("$REQUEST_DIR"/*.json)

if [ "${#request_files[@]}" -eq 0 ]; then
  echo "No request files found under $REQUEST_DIR" >&2
  exit 1
fi

payload="$(
  python3 - "${request_files[@]}" <<'PYEOF'
import json
import sys

videos = []
categories = []
seen_videos = set()
seen_categories = set()

for path in sys.argv[1:]:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)

    raw_videos = data.get("videos")
    if raw_videos is None and "video" in data:
        raw_videos = [data["video"]]
    raw_videos = raw_videos or []

    for video in raw_videos:
        if video in seen_videos:
            continue
        seen_videos.add(video)
        videos.append(video)

    for category in data.get("categories", []):
        if category in seen_categories:
            continue
        seen_categories.add(category)
        categories.append(category)

print(json.dumps({"videos": videos, "categories": categories}))
PYEOF
)"

echo "Submitting one task for $(printf '%s' "$payload" | python3 -c 'import json, sys; print(len(json.load(sys.stdin)["videos"]))') videos"
response="$(
  curl -fsS -X POST "$BASE_URL/tasks" \
    -H 'Content-Type: application/json' \
    --data "$payload"
)"
echo "  create_task_response=$response"

task_id="$(
  printf '%s' "$response" | python3 -c 'import json, sys; print(json.load(sys.stdin)["task_id"])'
)"

while true; do
  status_json="$(curl -fsS "$BASE_URL/tasks/$task_id/status")"
  state="$(
    printf '%s' "$status_json" | python3 -c 'import json, sys; print((json.load(sys.stdin).get("state") or "UNKNOWN").upper())'
  )"
  echo "  state=$state"

  case "$state" in
    COMPLETED|ERROR|PARTIAL|UNKNOWN)
      echo "  terminal_status=$status_json"
      break
      ;;
    *)
      sleep "$POLL_INTERVAL_SECONDS"
      ;;
  esac
done
