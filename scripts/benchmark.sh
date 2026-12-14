#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tag=$1
repetitions=${2:-3}
shift
if (( $# > 0 )); then shift; fi
models=("$@")
if (( ${#models[@]} == 0 )); then models=(Q3 Q1 Q2 Q4); fi
[[ "$repetitions" =~ ^[1-3]$ ]]
for model in "${models[@]}"; do
  for profile in cluster local; do
    for ((i=0; i<=repetitions; i++)); do
      rep="r$i"
      if (( i == 0 )); then rep=calentamiento; fi
      folder="${SIEN_RUN_ROOT:-"$PWD/runtime"}/resultados/$tag/$profile/$model/$rep"
      if [[ -f "$folder/estado" && $(cat "$folder/estado") == 0 ]]; then continue; fi
      printf '%s %s %s %s\n' "$(date -u +%FT%TZ)" "$profile" "$model" "$rep"
      scripts/medir.sh "$profile" "$model" "$rep" "$tag"
    done
  done
done
