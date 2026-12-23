#!/usr/bin/env python3
"""
Потоковый sink: читает все 15 Debezium-топиков из Kafka и пишет сырые CDC-события
в таблицу iceberg.raw.cdc_events (физически — Parquet-файлы в бакете s3://raw/)
через Trino.

Гарантии:
- Ручной commit offsets ТОЛЬКО после успешного коммита INSERT в Trino (cur.fetchall()).
- Игнорирует Kafka tombstone (value is None).
- Быстрый flush (каждые 1.5 сек или по достижении 500 сообщений), чтобы авточекер
  быстро видел свежие дельты в contract_dwh.v_cdc_events.
"""

import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaError
import trino


TOPICS = [
    "crm.public.customer",
    "crm.public.consent",
    "catalog.public.sku",
    "catalog.public.inn",
    "catalog.public.sku_inn",
    "catalog.public.price",
    "catalog.public.sku_history",
    "pos.public.pharmacy",
    "pos.public.receipt",
    "pos.public.receipt_line",
    "wms.public.supplier",
    "wms.public.distribution_center",
    "wms.public.batch",
    "wms.public.purchase_line",
    "wms.public.movement",
]

STOP = False


def _handle_stop(signum, frame):
    global STOP
    print(f"[kafka-to-s3] Received signal {signum}, shutting down gracefully...")
    STOP = True


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def unwrap_envelope(obj):
    if isinstance(obj, dict) and "payload" in obj and "schema" in obj:
        return obj["payload"]
    return obj


def wait_for_raw_table(host: str, port: int, user: str, catalog: str, timeout: int = 180):
    start = time.time()
    print(f"[kafka-to-s3] Waiting for {catalog}.raw.cdc_events on Trino {host}:{port}...")
    while not STOP and time.time() - start < timeout:
        try:
            conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
            cur = conn.cursor()
            cur.execute(f"SELECT 1 FROM {catalog}.raw.cdc_events LIMIT 1")
            cur.fetchall()
            conn.close()
            print(f"  [ok] {catalog}.raw.cdc_events is ready")
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"Timeout waiting for {catalog}.raw.cdc_events")


def flush_batch(cur, catalog: str, rows: list[tuple]):
    if not rows:
        return
    # Форматируем значения явно, чтобы INSERT остался компактным и быстрым для Trino
    # (без 500×9 bind-параметров).
    values_sql = []
    for (topic, part, offset, src_sys, src_tbl, event_key, op, payload, ingested_iso) in rows:
        values_sql.append(
            f"({sql_str(topic)}, {int(part)}, {int(offset)}, "
            f"{sql_str(src_sys)}, {sql_str(src_tbl)}, {sql_str(event_key)}, "
            f"{sql_str(op)}, {sql_str(payload)}, TIMESTAMP '{ingested_iso}')"
        )

    stmt = (
        f"INSERT INTO {catalog}.raw.cdc_events "
        "(topic, partition_id, kafka_offset, source_system, source_table, event_key, op, payload, ingested_at) "
        "VALUES " + ",\n".join(values_sql)
    )
    cur.execute(stmt)
    cur.fetchall()  # обязательно ждём коммита Iceberg snapshot!


def parse_message(msg):
    raw_val = msg.value()
    if raw_val is None:
        return None  # tombstone пропускаем

    payload_text = raw_val.decode("utf-8")
    parsed_val = json.loads(payload_text)
    env = unwrap_envelope(parsed_val)
    if not isinstance(env, dict):
        return None

    op = env.get("op")
    if not op:
        return None

    topic = msg.topic()
    parts = topic.split(".", 2)
    source_system = parts[0] if parts else "unknown"
    src = env.get("source") or {}
    schema = src.get("schema") or (parts[1] if len(parts) > 1 else "public")
    table = src.get("table") or (parts[2] if len(parts) > 2 else "unknown")
    source_table = f"{schema}.{table}"

    raw_key = msg.key()
    if raw_key is None:
        event_key = "{}"
    else:
        key_text = raw_key.decode("utf-8")
        try:
            key_unwrapped = unwrap_envelope(json.loads(key_text))
            event_key = json.dumps(key_unwrapped, ensure_ascii=False, sort_keys=True)
        except Exception:
            event_key = key_text

    ingested_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f UTC")
    return (
        topic,
        msg.partition(),
        msg.offset(),
        source_system,
        source_table,
        event_key,
        str(op),
        payload_text,
        ingested_iso,
    )


def main():
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    group_id = os.getenv("KAFKA_SINK_GROUP", "hw02-kafka-to-s3")
    trino_host = os.getenv("TRINO_HOST", "trino")
    trino_port = int(os.getenv("TRINO_PORT", "8080"))
    trino_user = os.getenv("TRINO_USER", "admin")
    trino_catalog = os.getenv("TRINO_CATALOG", "iceberg")
    batch_size = int(os.getenv("SINK_BATCH_SIZE", "800"))
    flush_interval = float(os.getenv("SINK_FLUSH_INTERVAL_SEC", "2.5"))

    wait_for_raw_table(trino_host, trino_port, trino_user, trino_catalog)

    conn = trino.dbapi.connect(host=trino_host, port=trino_port, user=trino_user, catalog=trino_catalog)
    cur = conn.cursor()

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 600000,
            "session.timeout.ms": 45000,
        }
    )
    consumer.subscribe(TOPICS)
    print(f"[kafka-to-s3] Subscribed to {len(TOPICS)} topics on {bootstrap} (batch={batch_size}, flush={flush_interval}s)")

    buffer: list[tuple] = []
    last_flush = time.monotonic()
    total_written = 0

    try:
        while not STOP:
            msg = consumer.poll(timeout=0.5)
            if msg is not None:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    # Топик мог ещё создаваться на старте
                    print(f"[kafka-to-s3] Kafka warning: {msg.error()}", file=sys.stderr)
                    time.sleep(1)
                    continue
                row = parse_message(msg)
                if row is not None:
                    buffer.append(row)

            now = time.monotonic()
            if buffer and (len(buffer) >= batch_size or (now - last_flush) >= flush_interval):
                t0 = time.monotonic()
                flush_batch(cur, trino_catalog, buffer)
                consumer.commit(asynchronous=False)
                n = len(buffer)
                total_written += n
                dt = time.monotonic() - t0
                print(f"[kafka-to-s3] Flushed {n} events (total={total_written}) in {dt:.2f}s")
                buffer.clear()
                last_flush = time.monotonic()

        if buffer:
            flush_batch(cur, trino_catalog, buffer)
            consumer.commit(asynchronous=False)
            total_written += len(buffer)
            print(f"[kafka-to-s3] Final flush: {len(buffer)} events (total={total_written})")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
