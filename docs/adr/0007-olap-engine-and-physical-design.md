# ADR 0007: Выбор движка (MinIO/S3 + Trino + Iceberg REST) и физической организации

## Статус
Принято (ДЗ №2)

## Контекст
Нужно выбрать аналитический движок для `raw`-слоя и `dwh_detailed` (DDS), работающий в одной команде `docker compose up -d` на локальной машине (выделено ~3.63 ГБ RAM для Docker Desktop), и обосновать физическую организацию таблиц.

## Рассмотренные альтернативы
1. **S3/MinIO + Apache Iceberg (REST Catalog) + Trino 476 — выбрано.**
2. **Greenplum (MPP на базе PostgreSQL).**
3. **StarRocks (FE + BE).**

## Решение и обоснование
Выбран **Lakehouse-стек**:
- **S3-хранилище:** `pgsty/silo:latest` (drop-in совместимый с MinIO; официальные образы `minio/minio` и `minio/mc` удалены с Docker Hub). Два бакета: `raw` (сырые CDC-события) и `warehouse` (таблицы и метаданные DDS/view).
- **Каталог таблиц и представлений:** `apache/iceberg-rest-fixture:1.8.1` с JDBC SQLite бэкендом на named volume `iceberg_catalog_data`. Поддержка `VIEW` в `information_schema` проверена наживо.
- **SQL-движок:** `trinodb/trino:476` (single-node, `-Xmx1152M`, `query.max-memory=384MB`, `fs.native-s3.enabled=true`).
- **Формат хранения:** Apache Iceberg **`format_version = 2`** + **Parquet** (нужен для `MERGE INTO`, `UPDATE`, `DELETE` и атомарных снапшотов поверх неизменяемого S3).

**Почему не Greenplum / StarRocks:**
- В Lakehouse хранение (`MinIO`) и вычисления (`Trino`) разделены, как в современном продакшене Data Lakehouse.
- Вся связка `Postgres + MinIO + Iceberg REST + Trino + Kafka + Debezium + kafka-to-s3` реально уложилась в **~2.24–2.58 ГБ из 3.63 ГБ RAM**.
- Дополнительно даёт бонусные баллы за S3/Trino/Iceberg.

## Физическая организация таблиц (партиционирование и сортировка)
В Iceberg нет сегментных ключей/бакетов в стиле Greenplum/StarRocks — вместо них используются **Hidden Partitioning** и **`sorted_by`**:

| Таблица | Партиционирование | `sorted_by` | Обоснование |
|---|---|---|---|
| `raw.cdc_events` | `source_system, day(ingested_at)` | `topic, partition_id, kafka_offset` | Быстрое отсечение по сервису и дате приёма; компактная выборка диапазонов offsets |
| `fact_sale_line` | `month(receipt_dt)` | `pharmacy_bk, receipt_dt` | Запросы по продажам режутся по месяцам; на годовом горизонте ~12 партиций без мелких файлов |
| `fact_purchase_line` | `month(ordered_at)` | `supplier_bk, ordered_at` | Аналогично для аналитики закупок и приёмки |
| `fact_movement` | `month(moved_at)` | `batch_bk, moved_at` | Растущий журнал складских перемещений |
| `dim_*` (SCD1 и SCD2), `stg_*`, `meta_*` | **Без партиций** | по бизнес-ключу (`sku`, `customer_bk`, `valid_from`, ...) | Таблицы маленькие (от 5 до 3 500 строк); партиционирование создало бы множество микрофайлов (small files problem) и замедлило `JOIN` |

## Последствия
- Атомарные коммиты и Time Travel (`$snapshots`) без операций `rename` в S3.
- Возможность позже сменить схему партиционирования (Partition Evolution) без переписывания старых файлов.
- Компромисс: при частом стриминге мелкими батчами в `raw.cdc_events` со временем нужна компактификация (в учебном стенде батчинг `800` строк / `2.5` с удерживает число файлов умеренным).
