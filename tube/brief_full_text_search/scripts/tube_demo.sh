#!/bin/bash
# tube_demo.sh: run Brief on a real (single-replica) Tube cluster on
# localhost, outside of any test. Everything lives under $DEMO (default:
# a fresh temp dir); your own ~/.config/tube is not touched.
#
#   scripts/tube_demo.sh            # start: Tube node_0 + brief n1..n3
#   DEMO=/path scripts/tube_demo.sh stop
#
# Needs `tube`, `tubeadd` and `brief` on PATH (cd tube && make all).
set -euo pipefail
DEMO=${DEMO:-$(mktemp -d -t brief-tube-demo-XXXX)}
export XDG_CONFIG_HOME=$DEMO/cfg XDG_DATA_HOME=$DEMO/data
CFG=$XDG_CONFIG_HOME/.config/tube   # Tube reads $XDG_CONFIG_HOME/.config/tube

if [ "${1:-}" = stop ]; then
  pkill -f "brief serve -config brief-demo" || true
  pkill -f "tube .*$DEMO/node_0.cfg" || true
  exit 0
fi

mkdir -p "$CFG" "$DEMO/logs"
server_cfg() { # $1 MyName, $2 PeerServiceName, $3 ServerAddr
cat <<EOF
(tubeConfig
         ConfigName: "brief-demo",
          ClusterID: "brief-demo-1",
             NoDisk: false,
     TCPonly_no_TLS: true,
       HeartbeatDur: (dur "200ms"),
     MinElectionDur: (dur "1200ms"),
        ClusterSize: 1,
    ClockDriftBound: (dur "500ms"),
  InitialLeaderName: "node_0"
             MyName: "$1",
    PeerServiceName: "$2",
          Node2Addr: {"node_0":"127.0.0.1:17000"}
 RpcCfg: (rpc_Config
 LimitedServiceNames: ["tube-replica"],
   LimitedServiceMax: [1],
          ServerAddr: "$3"
))
EOF
}
server_cfg node_0 tube-replica 127.0.0.1:17000 > "$DEMO/node_0.cfg"
server_cfg brief tube-client "" > "$CFG/brief-demo.default.config"
cp "$CFG/brief-demo.default.config" "$CFG/tup.default.config" # for tubeadd

(cd "$DEMO" && nohup tube "$DEMO/node_0.cfg" > "$DEMO/logs/tube.log" 2>&1 &)
sleep 3
# A fresh cluster has an empty membership: force node_0 into it once.
tubeadd -f node_0 -c node_0 > "$DEMO/logs/tubeadd.log" 2>&1

for i in 1 2 3; do
  (cd "$DEMO" && nohup brief serve -config brief-demo -name n$i -data "$DEMO/n$i" \
     -http 127.0.0.1:1920$i -rpc 127.0.0.1:0 -domain rack$i > "$DEMO/logs/n$i.log" 2>&1 &)
done
for s in $(seq 1 30); do
  sleep 1
  if curl -s -m 2 http://127.0.0.1:19201/_cluster/health | grep -q '"number_of_nodes":3'; then
    echo "brief on Tube is up (demo dir $DEMO):"
    curl -s http://127.0.0.1:19201/_cluster/health; echo
    echo "try:  BRIEF_URL=http://127.0.0.1:19201 brief admin load code . -shards 4"
    echo "      brief webdemo -backend http://127.0.0.1:19201 -index code"
    echo "stop: DEMO=$DEMO $0 stop"
    exit 0
  fi
done
echo "brief did not come up; see $DEMO/logs" >&2
exit 1
