#!/usr/bin/env bash
set -euo pipefail
# Se ejecuta en master. stdout es un TAR que se extrae desde el anfitrión.
project=$(cd "$(dirname "$0")/.." && pwd)
root=${SIEN_RUN_ROOT:-"$project/runtime"}
hdfs=${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}
hadoop=${HADOOP_HOME:-/opt/hadoop}/bin/hdfs
tag=$1
[[ "$tag" =~ ^[[:alnum:]_-]+$ ]]
export_dir=$(mktemp -d)
trap 'find "$export_dir" -depth -delete' EXIT
mkdir -p "$export_dir"/{datos/parquet,evidencias,eventos,resultados}
cd "$root"
cp -a verificacion "$export_dir/"
cp -a "resultados/$tag" "$export_dir/resultados/"
for mode in cluster local; do
  find "$mode/eventos" -maxdepth 1 -type f ! -name '*.inprogress' -exec cp {} "$export_dir/eventos/" \;
done
paths=("$hdfs/raw-pt" "$hdfs/warehouse/sien.db/nutricion_pt" "$hdfs/warehouse/sien.db/rechazos")
"$hadoop" dfs -get "${paths[@]}" "$export_dir/datos/parquet/"
"$hadoop" dfs -ls -R "${paths[@]}" > "$export_dir/evidencias/parquet-hdfs.log"
"$hadoop" dfs -du -s "${paths[@]}" > "$export_dir/evidencias/tamanos-hdfs.log"
for run in "$export_dir/resultados/$tag"/cluster/Q*/*; do
  if [[ -f "$run/estado" && $(cat "$run/estado") == 0 ]]; then
    uri=$(cat "$run/predicciones.uri")
    "$hadoop" dfs -get "$uri" "$run/predicciones"
  fi
done
tar -cf - -C "$export_dir" .
