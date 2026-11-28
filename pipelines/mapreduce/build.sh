#!/usr/bin/env bash
# Compiles the MapReduce pipeline against the installed Hadoop and packages nasa-etl-mr.jar.
# Uses `hadoop classpath`, so no Maven/internet access is needed.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
[ -f /etc/profile.d/bigdata.sh ] && . /etc/profile.d/bigdata.sh
rm -rf "$HERE/build" && mkdir -p "$HERE/build/classes"
javac -source 8 -target 8 -nowarn -cp "$(hadoop classpath)" -d "$HERE/build/classes" "$HERE"/src/etl/mr/*.java
jar cf "$HERE/build/nasa-etl-mr.jar" -C "$HERE/build/classes" .
echo "Built $HERE/build/nasa-etl-mr.jar"
