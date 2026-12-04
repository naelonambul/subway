"""
Spark Structured Streaming job for Seoul Subway Line 1 expected delay monitoring.

Watches HDFS directory `hdfs://lake/subway/raw/realtime/` for newly arrived JSON files
dropped directly by the FastAPI collector (no DB, no bridge).

Run on gw-01 (192.168.100.71):
  spark-submit --master yarn --deploy-mode client spark/spark_streaming.py
"""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

HDFS_BASE = os.getenv("HDFS_BASE_URI", "hdfs://lake/subway")
RAW_DIR = f"{HDFS_BASE}/raw/realtime"
REF_TIMETABLE = f"{HDFS_BASE}/ref/timetable.csv"
CURATED_PARQUET = f"{HDFS_BASE}/curated/spark_events"
SERVING_REALTIME = f"{HDFS_BASE}/serving/realtime_latest.json"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "hdfs://lake/checkpoint/subway_streaming")

KST = ZoneInfo("Asia/Seoul")

CURATED_EVENT_SCHEMA = StructType(
    [
        StructField("statn_id", StringType(), True),
        StructField("statn_nm", StringType(), True),
        StructField("subway_id", StringType(), True),
        StructField("btrain_no", StringType(), True),
        StructField("updn_line", StringType(), True),
        StructField("bstatn_nm", StringType(), True),
        StructField("arvl_cd", StringType(), True),
        StructField("arvl_msg", StringType(), True),
        StructField("recptn_dt", StringType(), True),
        StructField("service_date", StringType(), True),
        StructField("barvl_dt", IntegerType(), True),
        StructField("scheduled_arrival", StringType(), True),
        StructField("expected_arrival", StringType(), True),
        StructField("expected_delay_sec", IntegerType(), True),
        StructField("expected_delay_min", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("status_label", StringType(), True),
        StructField("status_color", StringType(), True),
        StructField("unknown_reason", StringType(), True),
    ]
)

ARRIVAL_ITEM_SCHEMA = StructType(
    [
        StructField("subwayId", StringType(), True),
        StructField("updnLine", StringType(), True),
        StructField("statnId", StringType(), True),
        StructField("statnNm", StringType(), True),
        StructField("btrainNo", StringType(), True),
        StructField("bstatnNm", StringType(), True),
        StructField("recptnDt", StringType(), True),
        StructField("arvlCd", StringType(), True),
        StructField("barvlDt", StringType(), True),
        StructField("arvlMsg2", StringType(), True),
    ]
)

STATION_PAYLOAD_SCHEMA = StructType(
    [StructField("realtimeArrivalList", ArrayType(ARRIVAL_ITEM_SCHEMA), True)]
)

RAW_FILE_SCHEMA = StructType(
    [
        StructField("collected_at", StringType(), True),
        StructField("data_source", StringType(), True),
        StructField("stations", MapType(StringType(), STATION_PAYLOAD_SCHEMA), True),
    ]
)


def write_hdfs_text(spark: SparkSession, uri: str, content: str) -> None:
    """Atomically write a UTF-8 file to HDFS via temp path + rename."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    target_path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = target_path.getFileSystem(conf)
    tmp_uri = f"{HDFS_BASE}/_staging/spark_{uuid.uuid4().hex}.tmp"
    tmp_path = jvm.org.apache.hadoop.fs.Path(tmp_uri)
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


def get_service_date(dt: datetime) -> str:
    return (dt - timedelta(hours=4)).strftime("%Y-%m-%d")


def get_day_type(service_date_str: str) -> str:
    wd = datetime.strptime(service_date_str, "%Y-%m-%d").weekday()
    if wd == 5:
        return "SAT"
    if wd == 6:
        return "SUN"
    return "WEEKDAY"


def resolve_scheduled_dt(service_date_str: str, scheduled_hms: str) -> datetime:
    base = datetime.strptime(service_date_str, "%Y-%m-%d").replace(tzinfo=KST)
    hh, mm, ss = (int(x) for x in scheduled_hms.split(":"))
    return base + timedelta(hours=hh, minutes=mm, seconds=ss)


def classify(delay_sec: int) -> tuple[str, str, str]:
    if delay_sec < 60:
        return "NORMAL", "정상", "green"
    if delay_sec < 180:
        return "SLIGHT_DELAY", "소폭 연착", "yellow"
    if delay_sec < 300:
        return "DELAYED", "연착", "orange"
    return "SEVERE_DELAY", "심한 연착", "red"


def main() -> None:
    spark = (
        SparkSession.builder.appName("subway-delay-streaming")
        .config("spark.sql.session.timeZone", "Asia/Seoul")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Load static regular timetable into a lightweight lookup dict keyed with day_type
    tt_rows = spark.read.option("header", "true").csv(REF_TIMETABLE).collect()
    timetable_idx: dict[tuple[str, str, str, str, str], dict[str, str]] = {}
    for r in tt_rows:
        tno = "".join(ch for ch in (r["btrain_no"] or "") if ch.isdigit()).zfill(4)
        day_type = (r["day_type"] or "WEEKDAY").strip().upper()
        timetable_idx[(r["subway_id"], r["statn_nm"], r["updn_line"], tno, day_type)] = {
            "scheduled_arrival": r["scheduled_arrival"],
            "bstatn_nm": r["bstatn_nm"],
        }

    raw_stream = (
        spark.readStream.schema(RAW_FILE_SCHEMA)
        .option("multiLine", "true")
        .option("maxFilesPerTrigger", 5)
        .json(RAW_DIR)
    )

    exploded = (
        raw_stream.select(
            F.col("collected_at"),
            F.col("data_source"),
            F.explode("stations").alias("station_key", "payload"),
        )
        .select(
            F.col("collected_at"),
            F.col("data_source"),
            F.explode("payload.realtimeArrivalList").alias("rec"),
        )
        .select("collected_at", "data_source", "rec.*")
        .filter(F.col("subwayId") == "1001")
    )

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return

        now = datetime.now(KST)
        data_source = rows[0]["data_source"] or "mock"
        updated_at = rows[0]["collected_at"] or now.isoformat()

        by_station: dict[str, list[dict]] = {}
        flat_events: list[dict] = []

        for r in rows:
            statn_nm = (r["statnNm"] or "").strip()
            subway_id = (r["subwayId"] or "1001").strip()
            updn = (r["updnLine"] or "").strip()
            tno = "".join(ch for ch in (r["btrainNo"] or "") if ch.isdigit()).zfill(4)
            arvl_cd = (r["arvlCd"] or "").strip()
            barvl_dt = int(r["barvlDt"]) if (r["barvlDt"] or "").isdigit() else -1
            recptn_raw = (r["recptnDt"] or "").strip()

            try:
                recptn_dt = datetime.strptime(recptn_raw, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            except ValueError:
                recptn_dt = None

            service_date = get_service_date(recptn_dt) if recptn_dt else get_service_date(now)
            day_type = get_day_type(service_date)
            entry = timetable_idx.get((subway_id, statn_nm, updn, tno, day_type))
            unknown_reason = None
            if recptn_dt is None:
                unknown_reason = "INVALID_RECPTN_DT"
            elif (now - recptn_dt).total_seconds() > 180:
                unknown_reason = "STALE_DATA"
            elif barvl_dt < 0 or (barvl_dt == 0 and arvl_cd not in ("0", "1")):
                unknown_reason = "INVALID_BARVL_DT"
            elif entry is None:
                unknown_reason = "NO_TIMETABLE_MATCH"

            if unknown_reason:
                ev = {
                    "statn_id": r["statnId"] or "",
                    "statn_nm": statn_nm,
                    "subway_id": subway_id,
                    "btrain_no": tno,
                    "updn_line": updn,
                    "bstatn_nm": r["bstatnNm"] or "",
                    "arvl_cd": arvl_cd,
                    "arvl_msg": r["arvlMsg2"] or "",
                    "recptn_dt": recptn_dt.isoformat() if recptn_dt else recptn_raw,
                    "service_date": service_date,
                    "barvl_dt": max(0, barvl_dt),
                    "scheduled_arrival": None,
                    "expected_arrival": None,
                    "expected_delay_sec": None,
                    "expected_delay_min": None,
                    "status": "UNKNOWN",
                    "status_label": "확인 불가",
                    "status_color": "gray",
                    "unknown_reason": unknown_reason,
                }
            else:
                sched_dt = resolve_scheduled_dt(service_date, entry["scheduled_arrival"])
                exp_dt = recptn_dt + timedelta(seconds=barvl_dt)
                delay_sec = max(0, int(round((exp_dt - sched_dt).total_seconds())))
                status, label, color = classify(delay_sec)
                ev = {
                    "statn_id": r["statnId"] or "",
                    "statn_nm": statn_nm,
                    "subway_id": subway_id,
                    "btrain_no": tno,
                    "updn_line": updn,
                    "bstatn_nm": r["bstatnNm"] or entry["bstatn_nm"],
                    "arvl_cd": arvl_cd,
                    "arvl_msg": r["arvlMsg2"] or "",
                    "recptn_dt": recptn_dt.isoformat(),
                    "service_date": service_date,
                    "barvl_dt": barvl_dt,
                    "scheduled_arrival": entry["scheduled_arrival"],
                    "expected_arrival": exp_dt.strftime("%H:%M:%S"),
                    "expected_delay_sec": delay_sec,
                    "expected_delay_min": float(round(delay_sec / 60.0, 1)),
                    "status": status,
                    "status_label": label,
                    "status_color": color,
                    "unknown_reason": None,
                }

            by_station.setdefault(statn_nm, []).append(ev)
            flat_events.append(ev)

        # 1. Append curated events to HDFS Parquet with explicit schema (prevents CANNOT_DETERMINE_TYPE)
        if flat_events:
            out_df = spark.createDataFrame(flat_events, schema=CURATED_EVENT_SCHEMA)
            out_df.write.mode("append").parquet(CURATED_PARQUET)

        # 2. Update serving snapshot for FastAPI UI
        serving_payload = json.dumps(
            {
                "updated_at": updated_at,
                "data_source": data_source,
                "stations": by_station,
            },
            ensure_ascii=False,
            indent=2,
        )
        write_hdfs_text(spark, SERVING_REALTIME, serving_payload)
        print(f"[batch {batch_id}] Processed {len(flat_events)} events -> {SERVING_REALTIME}")

    query = (
        exploded.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
