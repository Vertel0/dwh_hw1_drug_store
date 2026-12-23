# ADR 0008: Хранение истории (SCD2), soft delete и идемпотентный `--replay`

## Статус
Принято (ДЗ №2)

## Контекст
Загрузчик `scripts/load_dds.py` должен:
1. Инкрементально обрабатывать только новые события из `raw.cdc_events` по `batch_id`.
2. Сохранять историю изменений SKU (`sku_name`, `category`, `is_rx`) и цен (`price` в разрезе `(sku, price_scope, scope_bk)`) в полуоткрытых интервалах `[valid_from, valid_to)`.
3. При `--batch-id ID --replay` повторно применять **ту же** порцию событий без дублей и лишних версий истории.
4. При soft delete клиента скрывать его из `v_customer` и обнулять `customer_bk` в `v_sale_line` (и `dst_bk` в `v_movement` при `dst_type = 'customer'`), сохраняя факты и суммы.

## Рассмотренные альтернативы
1. **Watermark + полуоткрытые диапазоны `[start_offset, end_offset)` + `MERGE INTO` + детерминированный `valid_from` из события — выбрано.**
2. **Полный пересчёт DDS (`TRUNCATE` + `INSERT`) на каждом запуске.**
3. **Использование `current_timestamp()` как `valid_from` при вставке SCD2-версий.**

## Решение и обоснование

### 1. Границы порций и журнал батчей
- `dwh_detailed.meta_watermarks` хранит `next_offset` для каждой пары `(topic, partition_id)`.
- Новый батч вычисляет полуоткрытые диапазоны `[start_offset, end_offset)` (левая граница включена, правая нет — гарантирует отсутствие пропусков и двойного счёта на стыках).
- `dwh_detailed.meta_load_batches` хранит **ровно одну строку** на `batch_id` (`offsets_json`, `status`, `events_count`, `is_replay`, `last_replay_at`).
- При `--replay` загрузчик читает `offsets_json` из `meta_load_batches`, **не** меняет `meta_watermarks` и **не** создаёт вторую строку в журнале.

### 2. Идемпотентная обработка фактов и SCD1
- Внутри диапазона батча сначала делается дедупликация по `(topic, partition_id, kafka_offset)` (`ROW_NUMBER() ... ORDER BY ingested_at DESC`), затем схлопывание до последнего состояния на бизнес-ключ (`ORDER BY partition_id DESC, kafka_offset DESC`).
- Запись идёт через `MERGE INTO` в Iceberg v2 по натуральному бизнес-ключу.
- Для составных сущностей (`receipt` + `receipt_line`, `customer` + `consent`, `sku` + `sku_inn` + `inn`) используются таблицы `stg_*`, что позволяет пересобирать только **затронутые** бизнес-ключи.

### 3. История SCD2 без дублей на `--replay`
- **`dim_price_history`:** источник `catalog.price` уже содержит `valid_from` и `valid_to`. Выполняется `MERGE INTO` по натуральному ключу `(sku, price_scope, scope_bk, valid_from)`.
- **`dim_sku_history`:** в `seed.py` таблица `catalog.sku_history` пуста, поэтому история строится из событий `catalog.public.sku`:
  - при пустой таблице — быстрый `MERGE INTO` со снимка (`valid_from = after.updated_at`, `valid_to = NULL`);
  - при последующих батчах — последовательный проход по `kafka_offset`: если `(sku, valid_from)` **уже есть** в таблице (признак `--replay`) или атрибуты `(sku_name, category, is_rx)` не изменились, запись пропускается; иначе старая открытая версия закрывается `valid_to = new_ts`, и открывается новая `[new_ts, NULL)`.
  - **`current_timestamp()` для `valid_from` категорически не используется**, иначе `--replay` всегда создавал бы новую версию!

### 4. Soft delete и 152-ФЗ
- Персональные данные (`full_name`, `phone`, `email`) исключены на уровне Debezium (`column.exclude.list`) и вообще не попадают в Kafka, `raw` и `dwh_detailed`.
- При `UPDATE customer SET is_deleted = true` триггер `P2` в CRM обезличивает запись, а в DDS обновляется только `dim_customer.is_deleted = true`.
- Представления `contract_dwh.v_customer`, `v_sale_line` и `v_movement` динамически скрывают клиента и маскируют `customer_bk` / `dst_bk` в `NULL`, не переписывая таблицы фактов.

## Почему НЕ альтернативы
- **Полный пересчёт** не масштабируется и нарушает требования инкрементальной обработки.
- **`current_timestamp()` для SCD2** ломает идемпотентность при любом повторе батча.

## Последствия
- Повторный прогон `--replay` полностью безопасен: бизнес-строки, версии истории и `offsets_json` остаются неизменными.
- Компромисс: `load_dds.py` зависит от корректного монотонного `updated_at` на источнике (в ДЗ №1 это гарантируется триггером `P1` `clock_timestamp()`).
