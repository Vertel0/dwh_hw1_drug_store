# ДЗ №1: Источники данных и отказоустойчивый кластер («Аптека 101»)

Автор: **Койфман Давид Александрович** (`@Vertel0`, индивидуальное выполнение).

Проект реализует 4 независимых операционных источника данных аптечной сети «Аптека 101» на PostgreSQL 18, объединённых в отказоустойчивый HA-кластер (Patroni + кворумный `etcd` из 3 узлов + HAProxy + PgBouncer), с контрактной схемой `contract`, инвариантами на уровне СУБД, CDC-готовностью и детерминированным генератором реалистичных данных.

---

## Что сделано

1. **Четыре изолированные базы данных на одном HA-кластере PostgreSQL 18**:
   * `crm_service_db` — клиенты, карты лояльности, версионированные согласия (`personal_data`, `marketing`), soft delete с обезличиванием ПДн.
   * `catalog_service_db` — номенклатура (`sku`), МНН (`inn`, M:N через `sku_inn`), история реквизитов (`sku_history`), интервальные цены SCD2 (`price` с `chain` / `region` / `pharmacy` и `EXCLUDE USING gist`).
   * `pos_service_db` — аптеки, кассы, смены, кассовые документы (`sale` / `refund`), позиции со snapshot-полями (`unit_price`, `sku_name_snapshot`, `is_rx_snapshot`), сплит-оплаты.
   * `wms_service_db` — поставщики, распредцентры (РЦ), партии/серии, закупки, журнал перемещений (`movement`) и материализованные остатки (`stock_balance`).
2. **Контракт и инварианты**:
   * Во всех 4 БД создана схема `contract` со всеми 14 представлениями из `hw01_contract.yaml` (`is_current` вычисляется детерминированно без `now()`).
   * Реализованы все 12 негативных инвариантов (`I1–I12`) и 2 положительных (`P1`, `P2`) средствами PostgreSQL (`CHECK`, `UNIQUE`, partial `UNIQUE INDEX`, `EXCLUDE USING gist`, `BEFORE UPDATE` триггеры, `CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`).
   * Все таблицы имеют технические поля `created_at`, `updated_at` и триггеры автообновления `updated_at` (`clock_timestamp()`).
3. **CDC-готовность**:
   * `wal_level = logical` в конфигурации Patroni.
   * Для каждой БД создана публикация `crm_pub`, `catalog_pub`, `pos_pub`, `wms_pub` (`FOR ALL TABLES`).
   * У всех таблиц есть суррогатный `PRIMARY KEY` (`REPLICA IDENTITY DEFAULT`).
4. **Отказоустойчивый стенд**:
   * **3 узла `etcd`** (`etcd1`, `etcd2`, `etcd3`) — кворумный DCS.
   * **3 узла PostgreSQL 18 + Patroni** (`patroni1`, `patroni2`, `patroni3`), автоматическая инициализация БД, ролей и миграций через `scripts/patroni_post_init.sh`.
   * **HAProxy** — разделение трафика на запись/чтение (`:5000` RW на лидера, `:5001` RO на реплики, `:7000` веб-статистика).
   * **PgBouncer** (`:6432`) — пул подключений перед HAProxy (`auth_type = scram-sha-256`, `pool_mode = session`).
5. **Детерминированный генератор данных (`scripts/seed.sh`)**:
   * Поддерживает `--seed N`, идемпотентность при повторном запуске и догенерацию дельты поверх существующих данных (`--receipts M`).
   * Кросс-сервисная целостность по business keys (`CUST-*`, `SKU-*`, `PH-*`, `BATCH-*`).
   * Глубина истории по чекам — 12 месяцев (`2025-12-01` — `2026-12-01`), по ценам и закупкам — с `2024–2025` годов.

### Принятые допущения
* Внешние ключи между БД разных сервисов отсутствуют; логические связи строятся по business keys (`sku`, `customer_bk`, `batch_bk`, `pharmacy_bk`).
* Инвариант `I10` (рецепт для рецептурных препаратов) проверяется локально в `pos_service_db` по snapshot-полю `is_rx_snapshot` и `prescription_bk` (подробнее — [`docs/adr/0004-prescription-enforcement.md`](docs/adr/0004-prescription-enforcement.md)).
* Складские остатки материализованы в `stock_balance` с `CHECK (qty_on_hand >= 0)` при сохранении append-only журнала `movement` (подробнее — [`docs/adr/0003-stock-materialization-vs-movement-log.md`](docs/adr/0003-stock-materialization-vs-movement-log.md)).
* Бонусный журнал отказоустойчивости (`docs/failover_journal.md`) не заполнялся.

### Распределения в генераторе данных (бонус «Реалистичные данные»)
* **Недельная сезонность продаж**: rejection sampling по ISO-дню недели с весами от `1.0` (пн) до `1.45` (сб) и `1.30` (вс).
* **Длинный хвост по SKU**: первые 10% SKU имеют повышенный базовый диапазон цен (`1500–5000 RUB` против `50–600 RUB`) и выбираются в ~55% позиций чеков, обеспечивая >50% выручки.
* **Неравномерность по аптекам**: веса аптек заданы как `1.0 + (i % 7) * 0.4`, что даёт выраженный разброс трафика между точками.
* **Покупки без карты лояльности**: `45%` чеков генерируются с `customer_bk = NULL`.
* **Возвраты**: `2.5%` документов оформляются как `doc_type = 'refund'` со ссылкой `parent_receipt_bk` на недавнюю продажу.

---

## Connection Strings

### HAProxy — запись и чтение на лидера (порт `5000`)
* **Роль `checker`** (используется чекером):
  * CRM: `postgresql://checker:checker@localhost:5000/crm_service_db`
  * Catalog: `postgresql://checker:checker@localhost:5000/catalog_service_db`
  * POS: `postgresql://checker:checker@localhost:5000/pos_service_db`
  * WMS: `postgresql://checker:checker@localhost:5000/wms_service_db`
* **Роль `app`** (приложение / генератор данных):
  * CRM: `postgresql://app:app@localhost:5000/crm_service_db`
  * Catalog: `postgresql://app:app@localhost:5000/catalog_service_db`
  * POS: `postgresql://app:app@localhost:5000/pos_service_db`
  * WMS: `postgresql://app:app@localhost:5000/wms_service_db`
* **Роль `postgres`** (администрирование):
  * CRM: `postgresql://postgres:postgres@localhost:5000/crm_service_db`
  * Catalog: `postgresql://postgres:postgres@localhost:5000/catalog_service_db`
  * POS: `postgresql://postgres:postgres@localhost:5000/pos_service_db`
  * WMS: `postgresql://postgres:postgres@localhost:5000/wms_service_db`

### HAProxy — только чтение с реплик (порт `5001`)
* CRM: `postgresql://checker:checker@localhost:5001/crm_service_db`
* Catalog: `postgresql://checker:checker@localhost:5001/catalog_service_db`
* POS: `postgresql://checker:checker@localhost:5001/pos_service_db`
* WMS: `postgresql://checker:checker@localhost:5001/wms_service_db`

### PgBouncer — пул соединений (порт `6432`)
* CRM: `postgresql://checker:checker@localhost:6432/crm_service_db`
* Catalog: `postgresql://checker:checker@localhost:6432/catalog_service_db`
* POS: `postgresql://checker:checker@localhost:6432/pos_service_db`
* WMS: `postgresql://checker:checker@localhost:6432/wms_service_db`
* Для записи через пул: `postgresql://app:app@localhost:6432/<service>_service_db`

### Служебные эндпоинты
* **Patroni REST API**: `http://localhost:8008/cluster`
* **HAProxy Stats**: `http://localhost:7000`

---

## Как запустить

```bash
# 1. Собрать образы и поднять кластер (3 etcd, 3 Patroni/PG18, HAProxy, PgBouncer)
docker compose up -d --build

# 2. Дождаться готовности всех 4 баз данных
bash ./scripts/wait_ready.sh

# 3. Заполнить данные (детерминированно по seed)
bash ./scripts/seed.sh --seed 42
```

Остановка и полная очистка томов:

```bash
docker compose down -v
```

---

## Как проверить

```bash
# Установить зависимости чекера (psycopg2-binary, pyyaml)
pip install -r requirements.txt

# Запустить автопроверку (контракт, объёмы, C01–C23, X01–X10, репликация + seed_delta, I1–I12, P1–P2, CDC, HA, реалистичность)
python hw01_check.py --submission ./hw01_submission.yaml
```

Отдельно проверить догенерацию данных (дельта-режим):

```bash
bash ./scripts/seed.sh --seed 777 --receipts 500
```

---

## Структура репозитория

* `docker-compose.yml`, `Dockerfile.patroni`, `Dockerfile.haproxy`, `Dockerfile.pgbouncer` — описание стенда и сборка контейнеров
* `patroni/`, `haproxy/`, `pgbouncer/` — конфигурации Patroni, HAProxy и PgBouncer
* `migrations/{crm,catalog,pos,wms}/` — DDL-миграции, схемы `contract` и инварианты СУБД
* `tests/invariants/` — негативные (`I1–I12`) и положительные (`P1–P2`) SQL-тесты
* `scripts/` — `wait_ready.sh`, `seed.sh`, `patroni_post_init.sh`
* `hw01_submission.yaml` — манифест сдачи
* `hw01_contract.yaml`, `invariants.md`, `hw01_check.py` — спецификация контракта, инвариантов и чекер
* `docs/erd/` — ER-диаграммы 4 сервисов и карта межсервисных связей
* `docs/adr/` — журнал архитектурных решений (5 ADR)
* `docs/dwh_mapping.md` — карта склейки источников для DWH
* `docs/failover_journal.md` — заглушка журнала отказоустойчивости (бонус не выполнялся)
* `docs/sources.md` — лог источников
