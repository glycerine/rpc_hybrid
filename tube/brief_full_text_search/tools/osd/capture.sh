#!/bin/bash
# Capture OpenSearch-Dashboards' traffic to a real OpenSearch (or to Brief).
#   tools/osd/capture.sh <out.jsonl> [backend-url]
# With no backend-url it starts a single-node OpenSearch (security off) on
# 127.0.0.1:9278 in docker container "osgold". The capture proxy
# (tools/esproxy) listens on 127.0.0.1:9321 and records every request and
# response; OpenSearch-Dashboards (container "osd") on 127.0.0.1:5612
# talks only to the proxy. Waits until Dashboards reports "green" and the
# capture has gone quiet, then prints the request count.
# OSD_CORE=1 removes the bundled Dashboards plugins first: core
# OpenSearch-Dashboards, the build in the opensearch-project repository.
set -euo pipefail
out=$1; backend=${2:-}
here=$(cd "$(dirname "$0")/../.." && pwd)
OS_IMG=${OS_IMG:-opensearchproject/opensearch:latest}
OSD_IMG=${OSD_IMG:-opensearchproject/opensearch-dashboards:latest}
if [ -z "$backend" ]; then
  docker rm -f osgold >/dev/null 2>&1 || true
  docker run -d --name osgold --network host \
    -e discovery.type=single-node -e http.port=9278 -e transport.port=9378 \
    -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true \
    -e OPENSEARCH_JAVA_OPTS="-Xms1g -Xmx1g" "$OS_IMG" >/dev/null
  backend=http://127.0.0.1:9278
  for i in $(seq 120); do curl -sf "$backend" >/dev/null && break; sleep 2; done
fi
pkill -f "esproxy[-0-9]* -listen 127.0.0.1:9321" || true
go build -o /tmp/osd-esproxy-$$ "$here/tools/esproxy"
rm -f "$out"
(nohup /tmp/osd-esproxy-$$ -listen 127.0.0.1:9321 -target "$backend" -out "$out" >/dev/null 2>&1 &)
for i in $(seq 30); do curl -s 127.0.0.1:9321 >/dev/null && break; sleep 1; done
docker rm -f osd >/dev/null 2>&1 || true
strip=""
if [ "${OSD_CORE:-0}" = 1 ]; then strip='rm -rf plugins/* && printf "server.name: osd\\n" > config/opensearch_dashboards.yml && '; fi
docker run -d --name osd --network host --entrypoint bash \
  -e OPENSEARCH_HOSTS='["http://127.0.0.1:9321"]' -e SERVER_HOST=127.0.0.1 -e SERVER_PORT=5612 \
  -e DISABLE_SECURITY_DASHBOARDS_PLUGIN=true "$OSD_IMG" \
  -c "${strip}exec ./opensearch-dashboards-docker-entrypoint.sh opensearch-dashboards" >/dev/null
state=""
for i in $(seq 200); do
  state=$(curl -s 127.0.0.1:5612/api/status | python3 -c "import json,sys; print(json.load(sys.stdin)['status']['overall']['state'])" 2>/dev/null || true)
  [ "$state" = green ] && break; sleep 3
done
echo "dashboards overall: $state" >&2
prev=-1
for i in $(seq 60); do n=$(wc -l < "$out"); [ "$n" = "$prev" ] && break; prev=$n; sleep 5; done
wc -l < "$out"
