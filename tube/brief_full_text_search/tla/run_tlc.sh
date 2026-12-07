#!/bin/bash
# Usage: ./run_tlc.sh <cfg> ; runs TLC on the spec the config is named for
# (BriefReplication*.cfg -> BriefReplication.tla, BriefPlacement*.cfg ->
# BriefPlacement.tla). TLC_WORKERS sets the worker count (default 12).
# TLC's state directory (hundreds of GB on large models) is removed when
# the run ends, however it ends.
J="$(dirname "$0")/../../modelcheck/tla2tools.jar"
cd "$(dirname "$0")"
spec="${1%%_*}"; spec="${spec%.cfg}.tla"
meta="${TMPDIR:-/tmp}/brief-tlc-$$"
trap 'rm -rf "$meta"' EXIT
trap 'exit 130' INT TERM
java -XX:+UseParallelGC -Xmx24g -cp "$J" tlc2.TLC -workers "${TLC_WORKERS:-12}" -deadlock \
  -config "$1" -metadir "$meta" "$spec"
