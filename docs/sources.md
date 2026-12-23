# Источники кода и материалов

В данном файле фиксируются внешние источники, использованные при разработке стенда, схемы БД, генератора данных и документации к ДЗ №1.

| № | Компонент / файл | Источник | Что именно использовано |
|---|---|---|---|
| 1 | `patroni/`, `Dockerfile.patroni`, `haproxy/haproxy.cfg`, `pgbouncer/` | Семинары курса (`week02/sem/demo3_pgbouncer`, `week02/sem/demo4_ha_patroni`) и официальная документация Patroni / HAProxy / PgBouncer | Базовая схема топологии HA-кластера (Patroni + etcd + HAProxy + PgBouncer), параметры `healthcheck` (`/primary`, `/replica`) и `auth_type = scram-sha-256` |
| 2 | `Dockerfile.patroni` (строка с `sed` на `patroni/utils.py`) | Официальный код Patroni (`patroni/utils.py`) | Приведение поля `state` в `/cluster` к значению `running` для совместимости с проверкой `hw01_check.py` |
| 3 | `migrations/catalog/01_init_catalog.sql` (`EXCLUDE USING gist`) | Документация PostgreSQL 18 (`btree_gist`, Range Types & Exclusion Constraints) | Запрет пересечения ценовых интервалов `[valid_from, valid_to)` через `tstzrange` |
| 4 | `migrations/pos/02_invariants.sql` (`CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`) | Документация PostgreSQL 18 (`CREATE TRIGGER`) | Отложенная на момент `COMMIT` проверка инвариантов I3 (сумма строк чека) и I12 (сумма оплат) |
| 5 | `scripts/seed.py`, `migrations/`, `docs/` | Генерация и доработка с использованием LLM (Claude / Gemini) | Первоначальные черновики DDL-скриптов, детерминированного генератора данных, ER-диаграмм и ADR с последующей проверкой, отладкой на запущенном Docker-стенде и верификацией чекером `hw01_check.py` |

| 6 | `docker-compose.yml` (HW02 Lakehouse & CDC), `trino/` | Официальная документация Apache Iceberg (REST Catalog), Trino 476 (Iceberg connector, Native S3 filesystem), Debezium 2.7 PostgreSQL Connector, Apache Kafka 3.9 KRaft | Конфигурация `fs.native-s3.enabled=true`, `apache/iceberg-rest-fixture:1.8.1`, `pgoutput`, `column.exclude.list`, `decimal.handling.mode=string` |
| 7 | `pgsty/silo:latest`, `pgsty/mc:latest` | Публичные drop-in образы, совместимые с MinIO (после удаления официальных `minio/minio` и `minio/mc` с Docker Hub) | S3-совместимое объектное хранилище (`raw`, `warehouse`) и клиент инициализации бакетов |
| 8 | `scripts/kafka_to_s3.py`, `scripts/load_dds.py`, `scripts/check_fixture.py`, `sql/`, `docs/adr/0006..0008` | Доработка с использованием LLM (Gemini) | Пошаговое проектирование, код CDC sink, инкрементальный загрузчик `MERGE INTO` / SCD2 / `--replay`, тестовые фикстуры и документация с живой верификацией через `hw02_check.py` |