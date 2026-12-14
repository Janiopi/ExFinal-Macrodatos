#!/usr/bin/env bash
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
profile=$1
model=$2
rep=$3
tag=$4
root=${SIEN_RUN_ROOT:-"$project/runtime"}
hdfs=${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}
lot=${SIEN_LOTE:-2026-I}
output="$root/resultados/$tag/$profile/$model/$rep"
mkdir -p "$output"
exec 9>"$root/benchmark.lock"
flock 9
pids=()
stop_monitors() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait "${pids[@]}" 2>/dev/null || true
}
trap stop_monitors EXIT
profile_label=cluster-hdfs
prediction="$hdfs/predicciones/$tag/$profile/$model/$rep"
python3 "$project/scripts/monitor.py" > "$output/monitor-master.jsonl" &
pids+=("$!")
if [[ "$profile" == cluster ]]; then
  for worker in worker1 worker2; do
    ssh -o BatchMode=yes "$worker" 'python3 -u -' < "$project/scripts/monitor.py" \
      > "$output/monitor-$worker.jsonl" 2>"$output/monitor-$worker.log" &
    pids+=("$!")
  done
else
  profile_label="local-$(cat "$root/local/almacenamiento")"
  prediction="file://$output/predicciones"
fi
sha256sum "$project/build/sien.jar" > "$output/codigo.sha256"
date -u +%FT%T.%NZ > "$output/inicio.utc"
if "$project/scripts/perfil.sh" "$profile" Modelos "$model" "$output/modelo" "$profile_label" "$lot" "$prediction" \
  > "$output/spark.log" 2>&1; then
  status=0
else
  status=$?
fi
date -u +%FT%T.%NZ > "$output/fin.utc"
printf '%s\n' "$prediction" > "$output/predicciones.uri"
printf '%s\n' "$status" > "$output/estado"
exit "$status"
