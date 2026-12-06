#!/bin/bash
# Usage: ./run_tlc.sh <cfg> ; runs TLC on BriefReplication.tla with the given config.
J="$(dirname "$0")/../../modelcheck/tla2tools.jar"
cd "$(dirname "$0")"
exec java -XX:+UseParallelGC -Xmx24g -cp "$J" tlc2.TLC -workers 12 -deadlock \
  -config "$1" -metadir "${TMPDIR:-/tmp}/brief-tlc-$$" BriefReplication.tla
