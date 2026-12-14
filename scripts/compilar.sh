#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
SPARK_HOME=${SPARK_HOME:-/opt/spark}
mkdir -p build
classes=$(mktemp -d "$PWD/build/classes.XXXXXX")
trap 'find "$classes" -depth -delete' EXIT
"${JAVA_HOME:+$JAVA_HOME/bin/}java" -Xmx384m -Dscala.usejavacp=true -cp "$SPARK_HOME/jars/*" scala.tools.nsc.Main -d "$classes" src/*.scala
jar cf build/sien.jar -C "$classes" .
