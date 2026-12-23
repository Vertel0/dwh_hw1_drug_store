# ДЗ №2: Детальное хранилище DDS для «Аптеки 101» (Lakehouse)

Автор: **Койфман Давид Александрович** (`@Vertel0`, индивидуальное выполнение).
Ветка: **`hw2`** (ветка **`hw1`** с полным HA-кластером Patroni сохранена без изменений).

---

## Архитектура

```text
PostgreSQL 18 (4 БД: crm, catalog, pos, wms, wal_level=logical)
  └─> Debezium Connect 2.7.3 (4 коннектора, 4 слота; из CRM исключены full_name/phone/email)
        └─> Apache Kafka 3.9.1 (KRaft, 15 топиков JSON)
              └─> kafka-to-s3 (Python sink, ручной commit offsets после коммита в Iceberg)
                    └─> MinIO/S3 drop-in (pgsty/silo), бакет raw -> iceberg.raw.cdc_events
                          └─> scripts/load_dds.py (инкрементальный MERGE INTO по batch_id / --replay)
                                └─> Apache Iceberg v2 (Parquet), бакет warehouse -> iceberg.dwh_detailed
                                      └─> 13 SQL VIEW -> iceberg.contract_dwh
```

### Ключевые версии и параметры Lakehouse
- **SQL-движок:** `trinodb/trino:476` (single-node, `-Xmx1152M`, `query.max-memory=384MB`, `fs.native-s3.enabled=true`).
- **Каталог Iceberg:** `apache/iceberg-rest-fixture:1.8.1` (`iceberg.catalog.type=rest`, каталог `iceberg`, JDBC SQLite backend на volume `iceberg_catalog_data`, поддержка `VIEW` проверена в `information_schema`).
- **S3-хранилище:** `pgsty/silo:latest` + `pgsty/mc:latest` (drop-in замена MinIO, бакеты `raw` и `warehouse`).
- **CDC:** `apache/kafka:3.9.1` (KRaft), `debezium/connect:2.7.3.Final` (`decimal.handling.mode=string`, `tombstones.on.delete=false`, `column.exclude.list=public.customer.full_name,public.customer.phone,public.customer.email`).
- **Источники ДЗ №1:** `postgres:18` (4 логические БД `crm_service_db`, `catalog_service_db`, `pos_service_db`, `wms_service_db`, те же миграции `01_init_*`, `02_invariants`, схема `contract`, публикации `*_pub`, порт `5000`).
- **Модель DDS:** **Dimensional Modeling (Star Schema)** — 3 таблицы фактов (`fact_sale_line`, `fact_purchase_line`, `fact_movement` с партиционированием `month(...)`), 6 SCD1-измерений, 2 SCD2-измерения (`dim_sku_history`, `dim_price_history`), `stg_*` для безопасной склейки составных сущностей, `meta_load_batches` и `meta_watermarks`.

---

## Переменные окружения

Скопируйте `.env.example` в `.env` (или экспортируйте переменные в shell):

```bash
cp .env.example .env
```

Основные переменные:
- **Для чекера (read-only к источникам ДЗ №1):**
  - `HW02_CRM_DSN` (`postgresql://checker:checker@localhost:5000/crm_service_db`)
  - `HW02_CATALOG_DSN` (`postgresql://checker:checker@localhost:5000/catalog_service_db`)
  - `HW02_POS_DSN` (`postgresql://checker:checker@localhost:5000/pos_service_db`)
  - `HW02_WMS_DSN` (`postgresql://checker:checker@localhost:5000/wms_service_db`)
- **Для `scripts/check_fixture.py` (write):**
  - `HW02_CRM_WRITE_DSN`, `HW02_CATALOG_WRITE_DSN`, `HW02_POS_WRITE_DSN`, `HW02_WMS_WRITE_DSN` (`postgresql://app:app@localhost:5000/<db>`)
- **Остальные (имеют значения по умолчанию в `docker-compose.yml`):**
  - `HW01_SEED=42`
  - `DEBEZIUM_PG_USER=debezium`, `DEBEZIUM_PG_PASSWORD=debezium`
  - `MINIO_ROOT_USER=minioadmin`, `MINIO_ROOT_PASSWORD=minioadmin`, `RAW_BUCKET=raw`, `WAREHOUSE_BUCKET=warehouse`
  - `TRINO_HOST=localhost`, `TRINO_PORT=8080`, `TRINO_USER=admin`, `TRINO_CATALOG=iceberg`
  - `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`

---

## Запуск стенда одной командой

```bash
docker compose up -d --build
```

Compose автоматически:
1. Поднимает `postgres:18`, создаёт 4 БД, роли (`app`, `checker`, `debezium`), накатывает миграции и публикации (`scripts/pg_init_hw02.sh`).
2. Запускает `hw01-init` — детерминированно наполняет все 4 БД (`seed.py --seed 42`).
3. Поднимает `minio` и создаёт бакеты `raw`, `warehouse` (`minio-init`).
4. Поднимает `iceberg-rest` и `trino`.
5. Накатывает DDL (`init-dwh`): `raw.cdc_events`, `dwh_detailed.*` и 13 `VIEW` в `contract_dwh`.
6. Поднимает `kafka` (KRaft), создаёт все 15 топиков (`kafka-init`), поднимает `debezium` и регистрирует 4 коннектора (`debezium-init`).
7. Запускает потоковый sink `kafka-to-s3` (пишет snapshot и живые изменения в `iceberg.raw.cdc_events`).
8. Запускает `initial-load` — ждёт попадания всего snapshot в `raw` и вызывает `scripts/load_dds.py`.

### Как проверить, что начальная загрузка завершилась

```bash
docker compose logs initial-load
```

Признак готовности: строка **`[initial-load] STAND READY!`** и статус **`Exited (0)`** у контейнера `hw02-initial-load`.

### Порты и веб-интерфейсы
- PostgreSQL (4 БД ДЗ №1): `localhost:5000`
- Trino UI / SQL API: `http://localhost:8080`
- MinIO S3 API / Console: `http://localhost:9000` / `http://localhost:9001` (`minioadmin` / `minioadmin`)
- Iceberg REST Catalog: `http://localhost:8181`
- Kafka (EXTERNAL listener): `localhost:9092`
- Debezium Connect REST API: `http://localhost:8083/connectors`

---

## Самопроверка

```bash
# Установить зависимости чекера (в окружении с Python 3.10+)
python3 -m pip install -r /path/to/hw02/requirements.txt

# Экспортировать DSN источников
set -a && source .env && set +a

# Статическая сверка начальной загрузки DDS (до 6/13 автобаллов)
python3 /path/to/hw02/hw02_check.py --submission ./hw02_submission.yaml --json static.json

# Полный сценарий: delta -> replay -> history -> privacy (до 13/13 автобаллов)
python3 /path/to/hw02/hw02_check.py --submission ./hw02_submission.yaml --scenario --json scenario.json
```

*(Повторный полный `--scenario` работает из коробки — `check_fixture.py` генерирует уникальные ключи на основе `batch_id`.)*

### Ручной запуск команд
```bash
# Загрузка новой порции (или с явным batch_id / --replay)
python3 scripts/load_dds.py
python3 scripts/load_dds.py --batch-id manual-001
python3 scripts/load_dds.py --batch-id manual-001 --replay

# Проверка фикстуры вручную
printf '%s\n' '{"batch_id":"manual-demo-001"}' | python3 scripts/check_fixture.py delta
```

---

## Остановка и полная очистка

```bash
docker compose down -v
```

---

## Документация и структура проекта

- `sql/01_raw.sql`, `sql/02_dds.sql`, `sql/03_contract_views.sql` — DDL слоёв `raw`, `dwh_detailed`, `contract_dwh`
- `trino/` — `jvm.config`, `config.properties`, `catalog/iceberg.properties`
- `scripts/pg_init_hw02.sh`, `scripts/init_sources.py`, `scripts/init_dwh.py` — автоинициализация Postgres и Iceberg/Trino
- `scripts/register_connectors.py`, `scripts/kafka_to_s3.py` — Debezium и потоковый sink в `s3://raw/`
- `scripts/load_dds.py` (`scripts/load_dds`), `scripts/initial_load.py` — инкрементальный загрузчик DDS с `--replay`
- `scripts/check_fixture.py` (`scripts/check_fixture`) — генератор `delta` / `history` / `privacy` для чекера
- `hw02_submission.yaml` — манифест сдачи ДЗ №2
- `docs/erd/dds_schema.md` — ER-диаграмма детального слоя DDS
- `docs/dwh_mapping.md` — дополненная карта склейки `источник → Kafka/raw → DDS → contract_dwh`
- `docs/adr/0006-dds-modeling-choice.md` — выбор Dimensional Modeling
- `docs/adr/0007-olap-engine-and-physical-design.md` — выбор `MinIO + Trino + Iceberg REST` и физическая организация
- `docs/adr/0008-scd2-history-and-idempotent-replay.md` — SCD2, soft delete и идемпотентный `--replay`
- `docs/load_journal.md` — журнал прогонов (initial, delta, replay)
- `docs/sources.md` — лог внешних источников
