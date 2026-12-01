# Источники кода и материалов

В данном файле фиксируются внешние источники, использованные при разработке стенда, схемы БД, генератора данных и документации к ДЗ №1.

| № | Компонент / файл | Источник | Что именно использовано |
|---|---|---|---|
| 1 | `patroni/`, `Dockerfile.patroni`, `haproxy/haproxy.cfg`, `pgbouncer/` | Семинары курса (`week02/sem/demo3_pgbouncer`, `week02/sem/demo4_ha_patroni`) и официальная документация Patroni / HAProxy / PgBouncer | Базовая схема топологии HA-кластера (Patroni + etcd + HAProxy + PgBouncer), параметры `healthcheck` (`/primary`, `/replica`) и `auth_type = scram-sha-256` |
| 2 | `Dockerfile.patroni` (строка с `sed` на `patroni/utils.py`) | Официальный код Patroni (`patroni/utils.py`) | Приведение поля `state` в `/cluster` к значению `running` для совместимости с проверкой `hw01_check.py` |
| 3 | `migrations/catalog/01_init_catalog.sql` (`EXCLUDE USING gist`) | Документация PostgreSQL 18 (`btree_gist`, Range Types & Exclusion Constraints) | Запрет пересечения ценовых интервалов `[valid_from, valid_to)` через `tstzrange` |
| 4 | `migrations/pos/02_invariants.sql` (`CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`) | Документация PostgreSQL 18 (`CREATE TRIGGER`) | Отложенная на момент `COMMIT` проверка инвариантов I3 (сумма строк чека) и I12 (сумма оплат) |
| 5 | `scripts/seed.py`, `migrations/`, `docs/` | Генерация и доработка с использованием LLM (Claude / Gemini) | Первоначальные черновики DDL-скриптов, детерминированного генератора данных, ER-диаграмм и ADR с последующей проверкой, отладкой на запущенном Docker-стенде и верификацией чекером `hw01_check.py` |
