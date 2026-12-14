#!/usr/bin/env bash
set -euo pipefail

project=$(cd "$(dirname "$0")/.." && pwd)
work=${1:?Uso: scripts/ingesta-anfitrion.sh DIRECTORIO_DE_CORRIDA}
mkdir -p "$work"
exec > >(tee -a "$work/ingesta.log") 2>&1

zip="$work/sien-2026-I.zip"
master=${SIEN_MASTER:-master@192.168.56.10}
if [[ ! -f "$zip" ]]; then
  node "$project/scripts/descargar-sien.cjs" "$zip"
fi
read -r sha _ < <(sha256sum "$zip")
expected=f14a03739d30ce377976afdcbcdd63ce69f5c3f975db0d6c5e984d674b7e8dcd
[[ "$sha" == "$expected" ]] || { echo "SHA-256 diferente del lote auditado: $sha" >&2; exit 1; }
echo "SHA-256 validado: $sha"

stamp="$(date -u +%Y%m%dT%H%M%SZ)-$$"
remote_zip="sien-$stamp.zip"
scp -o BatchMode=yes -o ConnectTimeout=8 "$zip" "$master:$remote_zip"
ssh -o BatchMode=yes -o ConnectTimeout=8 "$master" bash -s -- "$remote_zip" "$sha" "$stamp" <<'REMOTE'
set -euo pipefail
zip="$HOME/$1"
printf '%s  %s\n' "$2" "$zip" | sha256sum -c -
cd ~/cc531-final
export SIEN_HDFS="hdfs://master:9000/user/master/cc531-ingesta-$3"
echo "Destino: $SIEN_HDFS/raw-pt"
scripts/ingesta.sh --zip "$zip" | awk '
  { print }
  /^\|[^|]+\.csv[[:space:]]*\|[0-9]+[[:space:]]*\|$/ {
    split($0, fields, "|"); files++; total += fields[3]
  }
  END {
    printf "Parquet: %d archivos, %d filas\n", files, total
    if (files != 29 || total != 1346425) exit 1
  }
'
REMOTE
