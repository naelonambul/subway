"""
Spark Batch aggregation job for Seoul Subway Line 1 station delay statistics.

Reads curated events from HDFS for the current service day only (rolls over at 04:00 KST),
deduplicates repeated observations of the same train by keeping the latest valid
observation, excludes unmatched/invalid records, and writes `hdfs://lake/subway/serving/stats_latest.json` for FastAPI UI.

Run on gw-01 (192.168.100.71):
  spark-submit --master yarn --deploy-mode client spark/spark_batch.py
"""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, Window, functions as F

HDFS_BASE = os.getenv("HDFS_BASE_URI", "hdfs://lake/subway")
CURATED_PARQUET = f"{HDFS_BASE}/curated/spark_events"
CURATED_JSONL = f"{HDFS_BASE}/curated/events"
SERVING_STATS = f"{HDFS_BASE}/serving/stats_latest.json"

TARGET_STATIONS = ["구로", "가산디지털단지", "독산", "금천구청", "석수"]
KST = ZoneInfo("Asia/Seoul")
SERVICE_DAY_CUTOFF_HOUR = int(os.getenv("SERVICE_DAY_CUTOFF_HOUR", "4"))


def write_hdfs_text(spark: SparkSession, uri: str, content: str) -> None:
    """Publish a complete UTF-8 file to HDFS via a staging path."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    target_path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = target_path.getFileSystem(conf)
    tmp_path = jvm.org.apache.hadoop.fs.Path(f"{HDFS_BASE}/_staging/spark_{uuid.uuid4().hex}.tmp")
    fs.mkdirs(tmp_path.getParent())
    fs.mkdirs(target_path.getParent())
    out = fs.create(tmp_path, True)
    try:
        out.write(bytearray(content.encode("utf-8")))
    finally:
        out.close()
    if fs.exists(target_path):
        fs.delete(target_path, False)
    fs.rename(tmp_path, target_path)


def hdfs_exists(spark: SparkSession, uri: str) -> bool:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(conf).exists(path)


def main() -> None:
    spark = (
        SparkSession.builder.appName("subway-delay-batch-stats")
        .config("spark.sql.session.timeZone", "Asia/Seoul")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    if hdfs_exists(spark, CURATED_PARQUET):
        df = spark.read.parquet(CURATED_PARQUET)
    else:
        df = spark.read.json(f"{CURATED_JSONL}/*.jsonl")

    # 당일(운행일) 데이터만 집계한다. 운행일은 04:00 KST에 바뀐다.
    today = (datetime.now(KST) - timedelta(hours=SERVICE_DAY_CUTOFF_HOUR)).strftime("%Y-%m-%d")
    if "service_date" not in df.columns:
        df = df.withColumn("service_date", F.substring(F.col("recptn_dt"), 1, 10))
    df = df.filter(F.col("service_date") == today)

    excluded_rows = (
        df.filter((F.col("status") == "UNKNOWN") | F.col("expected_delay_sec").isNull())
        .groupBy("statn_nm")
        .count()
        .collect()
    )
    excluded_map = {r["statn_nm"]: int(r["count"]) for r in excluded_rows}

    valid_df = df.filter((F.col("status") != "UNKNOWN") & F.col("expected_delay_sec").isNotNull())

    win = Window.partitionBy("service_date", "statn_nm", "updn_line", "btrain_no").orderBy(
        F.col("recptn_dt").desc()
    )
    latest_valid = valid_df.withColumn("rn", F.row_number().over(win)).filter(F.col("rn") == 1)

    agg_rows = (
        latest_valid.groupBy("statn_nm")
        .agg(
            F.count("*").alias("valid_train_count"),
            F.round(F.avg("expected_delay_sec") / 60.0, 1).alias("avg_delay_min"),
            F.round(F.max("expected_delay_sec") / 60.0, 1).alias("max_delay_min"),
            F.round(
                F.avg(F.when(F.col("expected_delay_sec") >= 60, 1.0).otherwise(0.0)), 2
            ).alias("delayed_ratio"),
        )
        .collect()
    )
    agg_map = {r["statn_nm"]: r for r in agg_rows}

    items = []
    for st in TARGET_STATIONS:
        row = agg_map.get(st)
        items.append(
            {
                "statn_nm": st,
                "valid_train_count": int(row["valid_train_count"]) if row else 0,
                "excluded_count": excluded_map.get(st, 0),
                "avg_delay_min": float(row["avg_delay_min"]) if row else None,
                "max_delay_min": float(row["max_delay_min"]) if row else None,
                "delayed_ratio": float(row["delayed_ratio"]) if row else None,
            }
        )

    payload = {
        "generated_at": datetime.now(KST).isoformat(),
        "service_date": today,
        "items": items,
    }
    write_hdfs_text(spark, SERVING_STATS, json.dumps(payload, ensure_ascii=False, indent=2))
    print(f"Batch stats written to {SERVING_STATS}: {len(items)} stations")
    spark.stop()


if __name__ == "__main__":
    main()
