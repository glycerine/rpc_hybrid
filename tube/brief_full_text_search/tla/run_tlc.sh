#!/bin/bash
# Usage: ./run_tlc.sh <cfg> ; runs TLC on the spec the config is named for
# (BriefReplication*.cfg -> BriefReplication.tla, BriefPlacement*.cfg ->
# BriefPlacement.tla).
J="$(dirname "$0")/../../modelcheck/tla2tools.jar"
cd "$(dirname "$0")"
spec="${1%%_*}"; spec="${spec%.cfg}.tla"
exec java -XX:+UseParallelGC -Xmx24g -cp "$J" tlc2.TLC -workers 12 -deadlock \
  -config "$1" -metadir "${TMPDIR:-/tmp}/brief-tlc-$$" "$spec"
