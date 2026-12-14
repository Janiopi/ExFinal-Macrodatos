#!/usr/bin/env bash
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
profile=$1
class=$2
shift 2
export SPARK_HOME=${SPARK_HOME:-/opt/spark}
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}
export TZ=UTC
root=${SIEN_RUN_ROOT:-"$project/runtime"}
mkdir -p "$root/$profile"/{eventos,tmp}
cd "$root/$profile"
hdfs=${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}
options=()
case "$profile" in
  cluster)
    master=spark://master:7077
    warehouse="$hdfs/warehouse"
    options+=(--conf spark.driver.host=master --conf spark.executor.cores=1 --total-executor-cores 2)
    ;;
  local)
    master='local[2]'
    warehouse="file://$PWD/warehouse"
    ;;
  *) exit 2 ;;
esac
exec flock "$PWD/catalogo.lock" "$SPARK_HOME/bin/spark-submit" --master "$master" \
  --class "sien.$class" --driver-memory 512m --executor-memory 512m "${options[@]}" \
  --conf "spark.sql.warehouse.dir=$warehouse" \
  --conf "spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:;databaseName=$PWD/metastore_db;create=true" \
  --conf "spark.local.dir=$PWD/tmp" --conf "spark.eventLog.dir=file://$PWD/eventos" \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.compress=false \
  --conf spark.sql.shuffle.partitions=8 --conf spark.default.parallelism=8 \
  --conf spark.sql.adaptive.enabled=false --conf spark.sql.ansi.enabled=false \
  --conf spark.cores.max=2 --conf spark.ui.showConsoleProgress=false \
  "$project/build/sien.jar" "$@"
