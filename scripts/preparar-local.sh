#!/usr/bin/env bash
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
root=${SIEN_RUN_ROOT:-"$project/runtime"}
hdfs=${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}
hadoop=${HADOOP_HOME:-/opt/hadoop}/bin/hdfs
source="$hdfs/warehouse/sien.db/nutricion_pt"
mkdir -p "$root/local"
cd "$root/local"
bytes=$("$hadoop" dfs -du -s "$source" | awk '{print $1}')
available=$(df -PB1 . | awk 'NR==2 {print $4}')
reserve=${SIEN_RESERVA_BYTES:-536870912}
printf 'Parquet=%s bytes, disponibles=%s bytes, reserva Derby/Spark/salidas=%s bytes\n' "$bytes" "$available" "$reserve"
if [[ -d nutricion_pt ]]; then
  printf 'Se encontró la copia existente. Compare las huellas de los catálogos.\n'
  source="file://$PWD/nutricion_pt"
  storage=disco-local
elif (( available >= bytes + reserve )); then
  staging=$(mktemp -d "$PWD/copia.XXXXXX")
  "$hadoop" dfs -get "$source" "$staging/nutricion_pt"
  mv -T "$staging/nutricion_pt" "$PWD/nutricion_pt"
  rmdir "$staging"
  source="file://$PWD/nutricion_pt"
  storage=disco-local
else
  storage=hdfs-distribuido
fi
printf 'Spark en un solo nodo con almacenamiento %s\n' "$storage"
"$project/scripts/perfil.sh" local Catalogo registrar "$project/sql/vistas.sql" "$source"
printf '%s\n' "$storage" > almacenamiento
