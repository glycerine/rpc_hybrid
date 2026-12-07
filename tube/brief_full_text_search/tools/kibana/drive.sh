#!/bin/bash
# Kibana test drive, from the retired Kibana work (DETAILED_DESIGN §20) against whatever Elasticsearch
# (real, or Brief's ES API) the Kibana at $KBN talks to.
#   tools/kibana/drive.sh <es-url> <kibana-url>
# Waits for Kibana to be available, loads test_vectors/weblogs.ndjson through
# the ES API, creates a data view and runs a Discover-style search
# (KQL free text + time range + date_histogram + terms) through Kibana's
# own search API. Prints one JSON summary line; exit 0 on success.
set -euo pipefail
ES=${1:-http://127.0.0.1:9200}; KBN=${2:-http://127.0.0.1:5601}
here=$(cd "$(dirname "$0")/../.." && pwd)
for i in $(seq 180); do
  lvl=$(curl -s "$KBN/api/status" | python3 -c "import json,sys; print(json.load(sys.stdin)['status']['overall']['level'])" 2>/dev/null || true)
  [ "$lvl" = available ] && break; sleep 2
done
echo "kibana overall: $lvl" >&2
curl -sf -XPOST "$ES/_bulk?refresh=true" -H 'Content-Type: application/x-ndjson' --data-binary @"$here/test_vectors/weblogs.ndjson" >/dev/null
H=(-H kbn-xsrf:1 -H Content-Type:application/json)
curl -sf -XPOST "$KBN/api/data_views/data_view" "${H[@]}" -d '{"data_view":{"title":"weblogs","timeFieldName":"@timestamp"},"override":true}' >/dev/null
curl -sf -XPOST "$KBN/internal/search/ese" "${H[@]}" -H 'elastic-api-version: 1' -H 'x-elastic-internal-origin: kibana' \
 -d '{"params":{"index":"weblogs","body":{"size":5,"sort":[{"@timestamp":{"order":"asc"}}],"query":{"bool":{"filter":[{"range":{"@timestamp":{"gte":"2026-12-06T00:00:00Z","lte":"2026-12-07T00:00:00Z","format":"strict_date_optional_time"}}},{"multi_match":{"type":"best_fields","query":"login","lenient":true}}]}},"aggs":{"h":{"date_histogram":{"field":"@timestamp","fixed_interval":"6h","min_doc_count":1}},"t":{"terms":{"field":"host.keyword","size":5}}}}}}' \
 | python3 -c '
import json,sys
r=json.load(sys.stdin)["rawResponse"]
print(json.dumps({"level":"'"$lvl"'","total":r["hits"]["total"],"first":[h["_id"] for h in r["hits"]["hits"]],
 "hist":[(b["key_as_string"],b["doc_count"]) for b in r["aggregations"]["h"]["buckets"]],
 "terms":[(b["key"],b["doc_count"]) for b in r["aggregations"]["t"]["buckets"]]}, sort_keys=True))'
[ "$lvl" = available ]
