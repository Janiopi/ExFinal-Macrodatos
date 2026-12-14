#!/usr/bin/env bash
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
hdfs=${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}
hadoop=${HADOOP_HOME:-/opt/hadoop}/bin/hdfs
work=$(mktemp -d "${TMPDIR:-/tmp}/sien-ingesta.XXXXXX")
trap 'find "$work" -depth -delete' EXIT
python3 "$project/scripts/ingesta.py" "$work/origen" "$@"
"$hadoop" dfs -mkdir -p "$hdfs/staging"
"$hadoop" dfs -put "$work/origen/pt" "$hdfs/staging/"
"$project/scripts/perfil.sh" cluster Catalogo parquet "$hdfs/staging/pt" "$hdfs/raw-pt"
