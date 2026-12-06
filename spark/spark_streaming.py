"""
Spark Structured Streaming job (Socket Source — bootcamp class style).

1. Connects to TCP socket (`SOCKET_HOST:SOCKET_PORT`, default 192.168.100.71:7777)
2. Parses incoming JSON lines for Seoul Subway Line 1 arrivals
3. Matches against regular timetable (`hdfs://lake/subway/ref/timetable.csv`), computes expected delay
4. Appends curated events to `hdfs://lake/subway/curated/spark_events` (Parquet)
   and atomically updates `hdfs://lake/subway/serving/realtime_latest.json` for FastAPI UI

Run on gw-01 (192.168.100.71):
  HADOOP_USER_NAME=root spark-submit --master yarn --deploy-mode client \
    --driver-memory 512m --executor-memory 512m --executor-cores 1 --num-executors 1 \
    ~/subway-spark/spark_streaming.py
"""
from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession, functions as F

# delay_rules.py is shipped with `--py-files`; fall back to this file's directory for local runs.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from delay_rules import (  # noqa: E402
    STALE_THRESHOLD_SEC_DEFAULT,
    ArrivalMemo,
    classify,
    estimate_korail_barvl_dt,
    parse_barvl_dt,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

SOCKET_HOST = os.getenv("SOCKET_HOST", "192.168.100.71")
SOCKET_PORT = int(os.getenv("SOCKET_PORT", "7777"))

HDFS_BASE = os.getenv("HDFS_BASE_URI", "hdfs://lake/subway")
REF_TIMETABLE = f"{HDFS_BASE}/ref/timetable.csv"
CURATED_PARQUET = f"{HDFS_BASE}/curated/spark_events"
SERVING_REALTIME = f"{HDFS_BASE}/serving/realtime_latest.json"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "hdfs://lake/checkpoint/subway_socket_streaming")
STALE_THRESHOLD_SEC = int(os.getenv("STALE_THRESHOLD_SEC", str(STALE_THRESHOLD_SEC_DEFAULT)))
# Re-read ref/timetable.csv this often so a new timetable is picked up without resubmitting
TIMETABLE_REFRESH_SEC = int(os.getenv("TIMETABLE_REFRESH_SEC", "300"))

KST = ZoneInfo("Asia/Seoul")

INCOMING_JSON_SCHEMA = StructType(
    [
        StructField("collected_at", StringType(), True),
        StructField("data_source", StringType(), True),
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
        StructField("mockScheduledArrival", StringType(), True),
    ]
)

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


def write_hdfs_text(spark: SparkSession, uri: str, content: str) -> None:
    """Atomically write a UTF-8 file to HDFS via staging path + rename."""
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


TimetableIndex = dict[tuple[str, str, str, str, str], dict[str, str]]


def load_timetable(spark: SparkSession) -> TimetableIndex:
    idx: TimetableIndex = {}
    tt_rows = spark.read.option("header", "true").csv(REF_TIMETABLE).collect()
    for r in tt_rows:
        tno = "".join(ch for ch in (r["btrain_no"] or "") if ch.isdigit()).zfill(4)
        day_type = (r["day_type"] or "WEEKDAY").strip().upper()
        idx[(r["subway_id"], r["statn_nm"], r["updn_line"], tno, day_type)] = {
            "scheduled_arrival": r["scheduled_arrival"],
            "bstatn_nm": r["bstatn_nm"],
        }
    return idx


def main() -> None:
    # 1. SparkSession 생성
    spark = (
        SparkSession.builder.appName("SubwayDelayStreaming")
        .config("spark.sql.session.timeZone", "Asia/Seoul")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 정규 시간표 로드 (HDFS) — 주기적으로 다시 읽어 재제출 없이 새 시간표 반영
    timetable_state: dict = {"idx": {}, "loaded_at": 0.0}

    def get_timetable() -> TimetableIndex:
        if time.monotonic() - timetable_state["loaded_at"] < TIMETABLE_REFRESH_SEC and timetable_state["idx"]:
            return timetable_state["idx"]
        try:
            timetable_state["idx"] = load_timetable(spark)
            print(f"Loaded {len(timetable_state['idx'])} timetable rows from {REF_TIMETABLE}", flush=True)
        except Exception as exc:
            print(f"Timetable load warning ({REF_TIMETABLE}): {exc}", flush=True)
        timetable_state["loaded_at"] = time.monotonic()
        return timetable_state["idx"]

    get_timetable()
    # First "도착" time per train and station, kept across micro-batches in the driver
    arrivals = ArrivalMemo()

    # 2. Streaming 데이터 읽기 (Socket)
    df = (
        spark.readStream.format("socket")
        .option("host", SOCKET_HOST)
        .option("port", SOCKET_PORT)
        .load()
    )

    # 3. 데이터 변환 (JSON 파싱 + 1호선 필터)
    parsed = (
        df.select(F.from_json(F.col("value"), INCOMING_JSON_SCHEMA).alias("rec"))
        .select("rec.*")
        .filter(F.col("subwayId") == "1001")
    )

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return

        now = datetime.now(KST)
        timetable_idx = get_timetable()
        arrivals.prune(now)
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
            arvl_msg = r["arvlMsg2"] or ""
            raw_barvl_dt = parse_barvl_dt(r["barvlDt"])
            # Korail Line 1 often sends barvlDt=0; estimate from arvlCd/arvlMsg2 like app/delay_engine.py
            barvl_dt = estimate_korail_barvl_dt(raw_barvl_dt, arvl_cd, arvl_msg)
            recptn_raw = (r["recptnDt"] or "").strip()

            try:
                recptn_dt = datetime.strptime(recptn_raw, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            except ValueError:
                recptn_dt = None

            service_date = get_service_date(recptn_dt) if recptn_dt else get_service_date(now)
            day_type = get_day_type(service_date)

            entry = timetable_idx.get((subway_id, statn_nm, updn, tno, day_type))
            sched_hms = entry["scheduled_arrival"] if entry else None
            if data_source == "mock" and r["mockScheduledArrival"]:
                sched_hms = r["mockScheduledArrival"]

            unknown_reason = None
            if recptn_dt is None:
                unknown_reason = "INVALID_RECPTN_DT"
            elif (now - recptn_dt).total_seconds() > STALE_THRESHOLD_SEC:
                unknown_reason = "STALE_DATA"
            elif barvl_dt is None:
                unknown_reason = "INVALID_BARVL_DT"
            elif not sched_hms:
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
                    "arvl_msg": arvl_msg,
                    "recptn_dt": recptn_dt.isoformat() if recptn_dt else recptn_raw,
                    "service_date": service_date,
                    "barvl_dt": barvl_dt if barvl_dt is not None else max(0, raw_barvl_dt),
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
                sched_dt = resolve_scheduled_dt(service_date, sched_hms)
                exp_dt = arrivals.expected((service_date, statn_nm, updn, tno), recptn_dt, barvl_dt, arvl_cd)
                delay_sec = max(0, int(round((exp_dt - sched_dt).total_seconds())))
                status, label, color = classify(delay_sec)
                ev = {
                    "statn_id": r["statnId"] or "",
                    "statn_nm": statn_nm,
                    "subway_id": subway_id,
                    "btrain_no": tno,
                    "updn_line": updn,
                    "bstatn_nm": r["bstatnNm"] or (entry["bstatn_nm"] if entry else ""),
                    "arvl_cd": arvl_cd,
                    "arvl_msg": arvl_msg,
                    "recptn_dt": recptn_dt.isoformat(),
                    "service_date": service_date,
                    "barvl_dt": barvl_dt,
                    "scheduled_arrival": sched_hms,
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

        if flat_events:
            out_df = spark.createDataFrame(flat_events, schema=CURATED_EVENT_SCHEMA)
            out_df.write.mode("append").parquet(CURATED_PARQUET)

        serving_payload = json.dumps(
            {
                "updated_at": updated_at,
                "data_source": f"{data_source} (spark-socket)",
                "stations": by_station,
            },
            ensure_ascii=False,
            indent=2,
        )
        write_hdfs_text(spark, SERVING_REALTIME, serving_payload)
        print(f"[batch {batch_id}] Processed {len(flat_events)} socket events -> {SERVING_REALTIME}", flush=True)

    # 4. Streaming 데이터 출력
    query = (
        parsed.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("실행 상태:", query.isActive, flush=True)
    print("마지막 처리 결과:", query.lastProgress, flush=True)

    # 5. 종료될 때까지 대기
    query.awaitTermination()


if __name__ == "__main__":
    main()
