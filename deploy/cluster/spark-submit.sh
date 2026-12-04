#!/usr/bin/env bash
# Submit the Spark jobs to the YARN cluster from the gw VM.
#   deploy/cluster/spark-submit.sh streaming   # long-running, returns after submission
#   deploy/cluster/spark-submit.sh batch       # waits for completion
# Override any variable below via the environment.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SPARK_HOME="${SPARK_HOME:-/opt/spark-4.3.0-bin-hadoop3}"
HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop-3.5.0}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"

HDFS_URI="${HDFS_URI:-hdfs://192.168.0.227:8020}"
SOCKET_HOST="${SOCKET_HOST:-192.168.0.235}"
SOCKET_PORT="${SOCKET_PORT:-7777}"
STALE_THRESHOLD_SEC="${STALE_THRESHOLD_SEC:-360}"
TIMETABLE_REFRESH_SEC="${TIMETABLE_REFRESH_SEC:-300}"
PYSPARK_PYTHON_BIN="${PYSPARK_PYTHON_BIN:-/usr/bin/python3.12}"
JARS_ARCHIVE="${JARS_ARCHIVE:-/subway/runtime/spark-4.3.0-jars.zip}"
WORK_DIR="${WORK_DIR:-$HOME/subway-spark}"
# The socket source cannot replay from a checkpoint: reusing an old one fails with
# "Offsets committed out of order: N followed by -1". Use a fresh directory per submission.
CHECKPOINT_DIR="${CHECKPOINT_DIR:-$HDFS_URI/subway/checkpoint/socket-$(date +%Y%m%d-%H%M%S)}"

case "${1:-}" in
  streaming) script=spark_streaming.py; wait=false ;;
  batch) script=spark_batch.py; wait=true ;;
  *) echo "Usage: $0 streaming|batch" >&2; exit 2 ;;
esac

hdfs="$HADOOP_HOME/bin/hdfs"
mkdir -p "$WORK_DIR"

# Upload Spark jars once so YARN containers do not re-upload ~400MB per submission
if ! "$hdfs" dfs -test -e "$JARS_ARCHIVE"; then
  (cd "$SPARK_HOME/jars" && python3 -c 'import sys,zipfile,glob
with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_STORED) as z:
    [z.write(j) for j in sorted(glob.glob("*.jar"))]' "$WORK_DIR/spark-jars.zip")
  "$hdfs" dfs -mkdir -p "$(dirname "$JARS_ARCHIVE")"
  "$hdfs" dfs -put -f "$WORK_DIR/spark-jars.zip" "$JARS_ARCHIVE"
fi

env_conf=()
for kv in \
  "HDFS_BASE_URI=$HDFS_URI/subway" \
  "CHECKPOINT_DIR=$CHECKPOINT_DIR" \
  "SOCKET_HOST=$SOCKET_HOST" \
  "SOCKET_PORT=$SOCKET_PORT" \
  "STALE_THRESHOLD_SEC=$STALE_THRESHOLD_SEC" \
  "TIMETABLE_REFRESH_SEC=$TIMETABLE_REFRESH_SEC"; do
  env_conf+=(--conf "spark.yarn.appMasterEnv.$kv")
done

exec "$SPARK_HOME/bin/spark-submit" --master yarn --deploy-mode cluster \
  --name "subway-${1}" \
  --driver-memory 512m --executor-memory 512m --executor-cores 1 --num-executors 1 \
  --conf spark.driver.memoryOverhead=384 --conf spark.executor.memoryOverhead=384 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=8 \
  --conf "spark.yarn.archive=$HDFS_URI$JARS_ARCHIVE" \
  --conf "spark.yarn.submit.waitAppCompletion=$wait" \
  --conf "spark.pyspark.python=$PYSPARK_PYTHON_BIN" \
  "${env_conf[@]}" \
  --py-files "$REPO_DIR/spark/delay_rules.py" \
  "$REPO_DIR/spark/$script"
