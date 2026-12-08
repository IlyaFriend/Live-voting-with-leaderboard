#!/usr/bin/env bash
# Mark a moment on the Grafana dashboard: tools/annotate.sh "01 count(*) ON" [extra-tag...]
# Text must not contain double quotes.
set -euo pipefail
text=$1; shift
tags=$(printf '"%s",' scenario "$@"); tags=${tags%,}
curl -sf -u admin:admin -H 'Content-Type: application/json' \
  -d "{\"text\": \"$text\", \"tags\": [$tags]}" \
  "${GRAFANA_URL:-http://localhost:3000}/api/annotations" >/dev/null
echo "annotated: $text"
