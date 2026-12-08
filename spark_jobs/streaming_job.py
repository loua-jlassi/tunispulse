"""Spark Structured Streaming : nettoyage, fenêtres, jointure, scoring IA.

Deux chemins coexistent :
- un chemin rapide (micro-lots de 5 s) qui score les anomalies et la prévision ;
- les agrégations 5 min / 1 min et la jointure watermarkée, exigées par le cahier des charges.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

JAVA_CANDIDATE = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"
if not os.environ.get("JAVA_HOME") and Path(JAVA_CANDIDATE).exists():
    os.environ["JAVA_HOME"] = JAVA_CANDIDATE

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, from_json, window
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from common.anomaly import ZoneMonitor
from common.generator import congestion_index
from common.io_utils import append_jsonl, atomic_write_json, read_jsonl
from common.kafka_io import build_producer
from common.predict import forecast_rows, iforest_score, load_artifacts, score_one
from common.timeutil import iso, parse_iso, utcnow
from common.zones import load_zones

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("spark")

DATA = Path(os.environ.get("DATA_DIR", ROOT / "data"))
LIVE = DATA / "live"
MODEL_DIR = Path(os.environ.get("MODEL_DIR", ROOT / "models"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

TRAFFIC_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("ts", StringType()),
        StructField("ts_ms", LongType()),
        StructField("zone", StringType()),
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("vehicle_count", DoubleType()),
        StructField("avg_speed_kmh", DoubleType()),
        StructField("sensor_id", StringType()),
    ]
)
AIR_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("ts", StringType()),
        StructField("ts_ms", LongType()),
        StructField("zone", StringType()),
        StructField("pm25", DoubleType()),
        StructField("pm10", DoubleType()),
        StructField("no2", DoubleType()),
    ]
)
WEATHER_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("ts", StringType()),
        StructField("ts_ms", LongType()),
        StructField("zone", StringType()),
        StructField("temp_c", DoubleType()),
        StructField("rain_mm", DoubleType()),
        StructField("wind_kmh", DoubleType()),
    ]
)

LOCK = threading.Lock()
LATEST = {"weather": {}, "air": {}}
MONITORS: dict[str, ZoneMonitor] = {}
HISTORY: dict[str, list] = {}
ARTIFACTS = None
PRODUCER = None
ZONES = {zone["name"]: zone for zone in load_zones()}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("TunisPulse")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.driver.memory", "1536m")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


def read_topic(spark: SparkSession, topic: str, schema: StructType, purpose: str):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
    return parsed.withColumn("event_time", (col("ts_ms") / 1000).cast("timestamp")).filter(
        col("event_time").isNotNull() & col("zone").isNotNull()
    )


def clean_traffic(df):
    return df.filter(
        col("event_id").isNotNull()
        & col("avg_speed_kmh").isNotNull()
        & col("vehicle_count").isNotNull()
        & (col("avg_speed_kmh") >= 0)
        & (col("avg_speed_kmh") <= 160)
        & (col("vehicle_count") >= 0)
        & (col("vehicle_count") <= 3000)
    ).withWatermark("event_time", "90 seconds").dropDuplicates(["event_id"])


def clean_air(df):
    return df.filter(
        col("pm25").isNotNull()
        & (col("pm25") >= 0)
        & (col("pm25") <= 400)
        & col("pm10").isNotNull()
        & (col("pm10") >= 0)
        & (col("pm10") <= 400)
        & col("no2").isNotNull()
        & (col("no2") >= 0)
    ).withWatermark("event_time", "90 seconds").dropDuplicates(["event_id"])


def clean_weather(df):
    return df.filter(
        col("temp_c").isNotNull()
        & (col("temp_c") >= -5)
        & (col("temp_c") <= 55)
        & col("rain_mm").isNotNull()
        & (col("rain_mm") >= 0)
        & col("wind_kmh").isNotNull()
        & (col("wind_kmh") >= 0)
    ).withWatermark("event_time", "90 seconds").dropDuplicates(["event_id"])


def _safe(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return number


def _mean(series) -> float | None:
    values = [number for number in (_safe(value) for value in series) if number is not None]
    if not values:
        return None
    return sum(values) / len(values)


def seed_state() -> None:
    rows = read_jsonl(LIVE / "actuals.jsonl", limit=20000)
    grouped: dict[str, list] = {}
    for row in rows:
        grouped.setdefault(row["zone"], []).append(row)
    now = utcnow()
    for zone, items in grouped.items():
        items.sort(key=lambda item: item["ts"])
        recent = []
        history = []
        for item in items:
            try:
                ts = parse_iso(item["ts"])
            except ValueError:
                continue
            speed = item.get("avg_speed_kmh")
            vehicles = item.get("vehicle_count")
            congestion = item.get("congestion")
            if (now - ts).total_seconds() <= 20 * 60:
                recent.append((ts, speed, vehicles))
            if congestion is not None and speed is not None:
                history.append((ts, float(congestion), float(speed)))
        monitor = ZoneMonitor()
        monitor.preload(recent)
        MONITORS[zone] = monitor
        HISTORY[zone] = history[-40:]
    if ARTIFACTS is not None and rows:
        predictions = forecast_rows(rows, ARTIFACTS)
        path = LIVE / "predictions.jsonl"
        path.write_text(
            "\n".join(__import__("json").dumps(item, ensure_ascii=False) for item in predictions) + ("\n" if predictions else ""),
            encoding="utf-8",
        )
        LOG.info("Prévisions rejouées sur l'historique chaud : %s points", len(predictions))


def on_weather(batch, epoch_id: int) -> None:
    if batch.isEmpty():
        return
    with LOCK:
        for row in batch.select("zone", "temp_c", "rain_mm", "wind_kmh").collect():
            LATEST["weather"][row.zone] = {
                "temp_c": _safe(row.temp_c),
                "rain_mm": _safe(row.rain_mm),
                "wind_kmh": _safe(row.wind_kmh),
            }


def on_air(batch, epoch_id: int) -> None:
    if batch.isEmpty():
        return
    with LOCK:
        for row in batch.select("zone", "pm25", "pm10", "no2").collect():
            LATEST["air"][row.zone] = {
                "pm25": _safe(row.pm25),
                "pm10": _safe(row.pm10),
                "no2": _safe(row.no2),
            }


def on_traffic(batch, epoch_id: int) -> None:
    started = utcnow()
    if batch.isEmpty():
        return
    rows = batch.select("zone", "avg_speed_kmh", "vehicle_count", "ts").collect()
    grouped: dict[str, list] = {}
    for row in rows:
        grouped.setdefault(row.zone, []).append(row)
    scored = {}
    for zone_name, group in grouped.items():
        zone = ZONES.get(zone_name)
        if zone is None:
            continue
        speed = _mean(row.avg_speed_kmh for row in group)
        vehicles = _mean(row.vehicle_count for row in group)
        nulls = sum(1 for row in group if _safe(row.avg_speed_kmh) is None)
        if group and nulls / len(group) >= 0.6:
            speed = None
            vehicles = None
        with LOCK:
            weather = dict(LATEST["weather"].get(zone_name, {}))
            air = dict(LATEST["air"].get(zone_name, {}))
        rain = weather.get("rain_mm") or 0.0
        pm25 = air.get("pm25")
        try:
            ts = parse_iso(str(group[-1].ts))
        except ValueError:
            ts = started
        congestion = congestion_index(vehicles, zone["capacity"], speed, zone["free_flow_kmh"])
        monitor = MONITORS.setdefault(zone_name, ZoneMonitor())
        history = HISTORY.setdefault(zone_name, [])
        record = {
            "ts": ts,
            "zone": zone_name,
            "zone_id": zone["id"],
            "capacity": zone["capacity"],
            "free_flow_kmh": zone["free_flow_kmh"],
            "vehicle_count": vehicles,
            "avg_speed_kmh": speed,
            "pm25": pm25 if pm25 is not None else 20.0,
            "rain_mm": rain,
            "temp_c": weather.get("temp_c") if weather.get("temp_c") is not None else 16.0,
            "wind_kmh": weather.get("wind_kmh") if weather.get("wind_kmh") is not None else 10.0,
            "congestion": congestion,
            "lat": zone["lat"],
            "lon": zone["lon"],
        }
        forest = None
        if ARTIFACTS is not None and congestion is not None:
            try:
                forest = iforest_score(record, ARTIFACTS)
            except Exception:
                LOG.exception("Isolation Forest indisponible")
        alerts = monitor.observe(
            ts,
            speed,
            vehicles,
            pm25,
            rain,
            iforest_score=forest,
            iforest_threshold=None if ARTIFACTS is None else ARTIFACTS["iforest_threshold"],
        )
        prediction = None
        if congestion is not None and ARTIFACTS is not None:
            try:
                prediction = score_one(record, history, ARTIFACTS)
            except Exception:
                LOG.exception("Prévision indisponible")
            history.append((ts, float(congestion), float(speed)))
            del history[:-40]
            append_jsonl(
                LIVE / "predictions.jsonl",
                {
                    "ts": iso(ts + timedelta(minutes=15)),
                    "issued_at": iso(ts),
                    "zone": zone_name,
                    "prediction": round(prediction, 4) if prediction is not None else None,
                },
            )
        for alert in alerts:
            payload = {
                "ts": iso(ts),
                "zone": zone_name,
                "type": alert["type"],
                "gravite": alert["gravite"],
                "message": f"{zone_name} — {alert['message']}",
                "score": alert["score"],
                "lat": zone["lat"],
                "lon": zone["lon"],
            }
            append_jsonl(LIVE / "alerts.jsonl", payload)
            if PRODUCER is not None:
                PRODUCER.send("alerts", key=zone_name, value=payload)
        scored[zone_name] = {
            "prediction": None if prediction is None else round(prediction, 4),
            "congestion": None if congestion is None else round(congestion, 4),
            "pm25": None if pm25 is None else round(float(pm25), 2),
        }
    if PRODUCER is not None:
        PRODUCER.flush()
    latency_ms = int((utcnow() - started).total_seconds() * 1000)
    atomic_write_json(
        LIVE / "scored.json",
        {"updated_at": iso(utcnow()), "latency_ms": latency_ms, "zones": scored},
    )
    atomic_write_json(
        LIVE / "health_spark.json",
        {
            "updated_at": iso(utcnow()),
            "latency_ms": latency_ms,
            "batches": epoch_id,
            "rows": int(len(rows)),
        },
    )


def on_windows(batch, epoch_id: int) -> None:
    if batch.isEmpty():
        return
    records = []
    for row in batch.collect():
        bounds = row.w
        if isinstance(bounds, dict):
            start, end = bounds.get("start"), bounds.get("end")
        else:
            start, end = bounds[0], bounds[1]
        records.append(
            {
                "zone": row.zone,
                "window_start": str(start),
                "window_end": str(end),
                "avg_speed": None if _safe(row.avg_speed) is None else round(_safe(row.avg_speed), 2),
                "avg_vehicles": None if _safe(row.avg_vehicles) is None else round(_safe(row.avg_vehicles), 2),
                "n_traffic": int(row.n_traffic),
            }
        )
    atomic_write_json(LIVE / "windows_latest.json", {"updated_at": iso(utcnow()), "windows": records})


def main() -> None:
    global ARTIFACTS, PRODUCER
    LIVE.mkdir(parents=True, exist_ok=True)
    (DATA / "checkpoints").mkdir(parents=True, exist_ok=True)
    (DATA / "agg").mkdir(parents=True, exist_ok=True)
    try:
        ARTIFACTS = load_artifacts(MODEL_DIR)
        LOG.info("Modèles chargés depuis %s", MODEL_DIR)
    except Exception as exc:
        ARTIFACTS = None
        LOG.warning("Modèles absents (%s). Les règles d'anomalie restent actives.", exc)
    try:
        PRODUCER = build_producer(BOOTSTRAP)
    except Exception:
        LOG.exception("Producteur d'alertes indisponible")
        PRODUCER = None
    for _ in range(30):
        if (LIVE / "simulator.ready").exists():
            break
        threading.Event().wait(1)
    seed_state()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    traffic_fast = read_topic(spark, "traffic", TRAFFIC_SCHEMA, "fast")
    weather_fast = read_topic(spark, "weather", WEATHER_SCHEMA, "fast")
    air_fast = read_topic(spark, "air_quality", AIR_SCHEMA, "fast")
    # Chaque requête streaming a sa propre lecture : Spark n'autorise qu'un seul sink par flux.
    traffic_for_windows = clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA, "windows"))
    traffic_for_join = clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA, "join"))
    weather_clean = clean_weather(read_topic(spark, "weather", WEATHER_SCHEMA, "join"))
    air_clean = clean_air(read_topic(spark, "air_quality", AIR_SCHEMA, "join"))

    def windowed(df, expressions):
        return (
            df.groupBy(window(col("event_time"), "5 minutes", "1 minute").alias("w"), col("zone"))
            .agg(*expressions)
        )

    traffic_windows = windowed(
        traffic_for_windows,
        [
            avg("avg_speed_kmh").alias("avg_speed"),
            avg("vehicle_count").alias("avg_vehicles"),
            count("*").alias("n_traffic"),
        ],
    )
    traffic_join_windows = windowed(
        traffic_for_join,
        [
            avg("avg_speed_kmh").alias("avg_speed"),
            avg("vehicle_count").alias("avg_vehicles"),
            count("*").alias("n_traffic"),
        ],
    )
    weather_windows = windowed(
        weather_clean,
        [avg("temp_c").alias("temp_c"), avg("rain_mm").alias("rain_mm"), avg("wind_kmh").alias("wind_kmh")],
    )
    air_windows = windowed(
        air_clean,
        [avg("pm25").alias("pm25"), avg("pm10").alias("pm10"), avg("no2").alias("no2")],
    )
    joined = traffic_join_windows.join(weather_windows, ["w", "zone"], "inner").join(air_windows, ["w", "zone"], "inner")

    queries = []
    queries.append(
        traffic_fast.writeStream.queryName("traffic-fast")
        .foreachBatch(on_traffic)
        .option("checkpointLocation", str(DATA / "checkpoints" / "traffic-fast"))
        .trigger(processingTime="5 seconds")
        .start()
    )
    queries.append(
        weather_fast.writeStream.queryName("weather-fast")
        .foreachBatch(on_weather)
        .option("checkpointLocation", str(DATA / "checkpoints" / "weather-fast"))
        .trigger(processingTime="5 seconds")
        .start()
    )
    queries.append(
        air_fast.writeStream.queryName("air-fast")
        .foreachBatch(on_air)
        .option("checkpointLocation", str(DATA / "checkpoints" / "air-fast"))
        .trigger(processingTime="5 seconds")
        .start()
    )
    queries.append(
        traffic_windows.writeStream.queryName("traffic-windows")
        .outputMode("update")
        .foreachBatch(on_windows)
        .option("checkpointLocation", str(DATA / "checkpoints" / "traffic-windows"))
        .trigger(processingTime="10 seconds")
        .start()
    )
    try:
        queries.append(
            joined.writeStream.queryName("joined-windows")
            .format("parquet")
            .option("path", str(DATA / "agg" / "joined"))
            .outputMode("append")
            .option("checkpointLocation", str(DATA / "checkpoints" / "joined"))
            .trigger(processingTime="20 seconds")
            .start()
        )
        LOG.info("Jointure trafic / météo / air démarrée (fenêtre 5 min, watermark 90 s)")
    except Exception:
        LOG.exception("La jointure streaming n'a pas démarré. Le scoring rapide continue.")

    LOG.info("Spark Structured Streaming actif")
    # Une requête qui tombe (souvent la jointure, plus lourde) ne doit pas couper le scoring.
    while any(query.isActive for query in queries):
        threading.Event().wait(2)
    LOG.error("Toutes les requêtes Spark sont arrêtées")


if __name__ == "__main__":
    main()
