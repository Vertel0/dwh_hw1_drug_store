# Журнал загрузки DDS

- **Движок и версии:** `trinodb/trino:476` (single-node, `-Xmx1152M`), `apache/iceberg-rest-fixture:1.8.1` (REST Catalog, JDBC SQLite), `pgsty/silo:latest` (MinIO/S3 drop-in), `apache/kafka:3.9.1` (KRaft), `debezium/connect:2.7.3.Final`, `postgres:18`.
- **Выбранная модель DDS:** Dimensional Modeling (Star Schema, бизнес-ключи, разделение SCD1 и SCD2, `format_version = 2`, Parquet).
- **Ветка и исходный seed:** ветка `hw2`, `HW01_SEED=42`.

---

## Сводная таблица трёх прогонов

| Прогон | `batch_id` | Диапазоны Kafka offsets | Входных событий | Вставлено / обновлено в DDS | Время |
|---|---|---|---:|---|---:|
| Начальная загрузка | `batch-112a8c226ad9` | 12 непустых топиков (`[0, max+1)`): `crm.customer [0,2500)`, `catalog.inn [0,200)`, `catalog.price [0,1800)`, `catalog.sku [0,600)`, `pos.pharmacy [0,35)`, `pos.receipt [0,22000)`, `pos.receipt_line [0,75708)`, `wms.batch [0,3500)`, `wms.dc [0,5)`, `wms.movement [0,22000)`, `wms.purchase_line [0,6000)`, `wms.supplier [0,15)` | 134 363 | `fact_sale_line`: 75 708; `fact_purchase_line`: 6 000; `fact_movement`: 22 000; `dim_customer`: 2 500; `dim_sku`+`dim_sku_history`: 1 200; `dim_price_history`: 1 800; `dim_batch`: 3 500; `dim_pharmacy`: 35; `dim_supplier`: 15; `dim_distribution_center`: 5 | 52.84 с |
| Малая дельта (`--scenario` Round 2) | `3bdaa37952d24105a318fb8093181a49-delta` | 8 топиков (по 1 событию): `catalog.price [1803,1804)`, `catalog.sku [602,603)`, `crm.customer [2502,2503)`, `pos.receipt [22001,22002)`, `pos.receipt_line [75709,75710)`, `wms.batch [3501,3502)`, `wms.movement [22001,22002)`, `wms.purchase_line [6001,6002)` | 8 | По 1 строке в `dim_batch`, `dim_customer`, `dim_sku`+`dim_sku_history`, `dim_price_history`, `fact_sale_line`, `fact_purchase_line`, `fact_movement` | 13.48 с |
| Повтор той же дельты (`--replay`) | `3bdaa37952d24105a318fb8093181a49-delta` | **Те же самые** 8 полуоткрытых диапазонов `[start_offset, end_offset)` | 8 | По 1 `MATCHED`-обновлению теми же значениями; **0 дублей, 0 лишних версий, `v_load_batches` сохраняет ровно 1 строку** | ~13 с |

*(Также проверены `replay` на всей начальной загрузке `batch-112a8c226ad9` — `140.62 с`, `v_load_batches = 1`, `v_sku_history = 600` без лишних версий — и инкрементальные шаги `history` / `privacy`.)*

---

## 1. Начальная загрузка (`batch-112a8c226ad9`)

### Команда
```bash
py -3.11 D:\hw1\hw01\scripts\load_dds.py
```

### Сырой вывод
```json
{
  "batch_id": "batch-112a8c226ad9",
  "mode": "load",
  "status": "success",
  "events_count": 134363,
  "ranges_count": 12,
  "offsets_json": "[{\"topic\": \"catalog.public.inn\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 200}, {\"topic\": \"catalog.public.price\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 1800}, {\"topic\": \"catalog.public.sku\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 600}, {\"topic\": \"crm.public.customer\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 2500}, {\"topic\": \"pos.public.pharmacy\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 35}, {\"topic\": \"pos.public.receipt\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 22000}, {\"topic\": \"pos.public.receipt_line\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 75708}, {\"topic\": \"wms.public.batch\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 3500}, {\"topic\": \"wms.public.distribution_center\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 5}, {\"topic\": \"wms.public.movement\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 22000}, {\"topic\": \"wms.public.purchase_line\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 6000}, {\"topic\": \"wms.public.supplier\", \"partition\": 0, \"start_offset\": 0, \"end_offset\": 15}]",
  "rows_affected": {
    "dim_pharmacy": 35,
    "dim_supplier": 15,
    "dim_distribution_center": 5,
    "dim_batch": 3500,
    "dim_customer": 2500,
    "dim_sku_and_history": 1200,
    "dim_price_history": 1800,
    "fact_sale_line": 75708,
    "fact_purchase_line": 6000,
    "fact_movement": 22000
  },
  "elapsed_sec": 52.84
}
```

### Вывод
Загрузчик обработал весь начальный снимок (`134 363` событий Debezium `op = 'r'`) за `52.84 с`, продвинул `meta_watermarks` на `end_offset` по всем 12 непустым топикам и записал 1 строку в `meta_load_batches`. Статическая сверка `hw02_check.py` подтвердила **6/6 pass** (полное совпадение строк и колонок с Postgres).

---

## 2. Малая дельта и повтор (`3bdaa37952d24105a318fb8093181a49-delta`)

### Команды (вызываются авточекером `--scenario`)
```bash
py -3.11 D:\hw02\hw02_check.py --submission hw02_submission.win.yaml --scenario --timeout 180 --json scenario.json
```
Внутри сценария чекер вызвал:
- `scripts/check_fixture.py delta`
- `scripts/load_dds.py --batch-id 3bdaa37952d24105a318fb8093181a49-delta`
- `scripts/load_dds.py --batch-id 3bdaa37952d24105a318fb8093181a49-delta --replay`
- `scripts/check_fixture.py history` → `load_dds.py --batch-id 3bdaa37952d24105a318fb8093181a49-history`
- `scripts/check_fixture.py privacy` → `load_dds.py --batch-id 3bdaa37952d24105a318fb8093181a49-privacy`

### Сырой вывод `meta_load_batches` и `hw02_check.py --scenario`
```text
batch_id=3bdaa37952d24105a318fb8093181a49-delta status=success events=8 is_replay=True started=2026-12-23 16:55:29.315244+00:00 finished=2026-12-23 16:55:42.798402+00:00 last_replay=2026-12-23 16:56:34.214565+00:00
  offsets_json=[{"topic": "catalog.public.price", "partition": 0, "start_offset": 1803, "end_offset": 1804}, {"topic": "catalog.public.sku", "partition": 0, "start_offset": 602, "end_offset": 603}, {"topic": "crm.public.customer", "partition": 0, "start_offset": 2502, "end_offset": 2503}, {"topic": "pos.public.receipt", "partition": 0, "start_offset": 22001, "end_offset": 22002}, {"topic": "pos.public.receipt_line", "partition": 0, "start_offset": 75709, "end_offset": 75710}, {"topic": "wms.public.batch", "partition": 0, "start_offset": 3501, "end_offset": 3502}, {"topic": "wms.public.movement", "partition": 0, "start_offset": 22001, "end_offset": 22002}, {"topic": "wms.public.purchase_line", "partition": 0, "start_offset": 6001, "end_offset": 6002}]
batch_id=3bdaa37952d24105a318fb8093181a49-history status=success events=3 is_replay=False started=2026-12-23 16:56:53.692707+00:00 finished=2026-12-23 16:56:59.706156+00:00 last_replay=None
  offsets_json=[{"topic": "catalog.public.price", "partition": 0, "start_offset": 1804, "end_offset": 1806}, {"topic": "catalog.public.sku", "partition": 0, "start_offset": 603, "end_offset": 604}]
batch_id=3bdaa37952d24105a318fb8093181a49-privacy status=success events=1 is_replay=False started=2026-12-23 16:57:15.013908+00:00 finished=2026-12-23 16:57:18.155347+00:00 last_replay=None
  offsets_json=[{"topic": "crm.public.customer", "partition": 0, "start_offset": 2503, "end_offset": 2504}]
```

Итоговый отчёт чекера (`exit code 0`):
```text
pass    dds.sales                    1/1  v_sale_line
pass    dds.purchases                1/1  v_purchase_line
pass    dds.movements                1/1  v_movement
pass    dds.dimensions               1/1  v_sku, v_customer, v_pharmacy, v_batch, v_supplier, v_distribution_center
pass    cdc.crm.snapshot             0.5/0.5  2500 записей snapshot в raw
pass    cdc.catalog.snapshot         0.5/0.5  2600 записей snapshot в raw
pass    cdc.pos.snapshot             0.5/0.5  97743 записей snapshot в raw
pass    cdc.wms.snapshot             0.5/0.5  31520 записей snapshot в raw
pass    cdc.crm.delta                0.5/0.5  ожидалось 1; в Kafka 1; в raw 1
pass    cdc.catalog.delta            0.5/0.5  ожидалось 2; в Kafka 2; в raw 2
pass    cdc.pos.delta                0.5/0.5  ожидалось 2; в Kafka 2; в raw 2
pass    cdc.wms.delta                0.5/0.5  ожидалось 3; в Kafka 3; в raw 3
pass    incremental.delta            1/1  Новые ключи совпали с источниками, связи проверены
pass    incremental.replay           1/1  Данные и версии не изменились
pass    incremental.batch_log        1/1  Границы порции покрывают тестовые события и не изменились при повторе
pass    history.versions             1/1  Старые и новые версии доступны, снимок продажи прежний
pass    history.privacy              1/1  Клиент скрыт, позиции чеков и суммы сохранены
Подтверждено автоматически: 13/13. Ручная часть: до 7, бонусы: до 5.
```

### Вывод по дельте и границам обработки
- Дельта выбирала строго **8 новых событий** по диапазонам `[start_offset, end_offset)` и затронула только ключи новой тестовой записи (`SKU-CHK-DE299D28`, `CUST-CHK-*`, 1 чек, 1 закупка, 1 движение) и соответствующие месячные партиции фактов.
- Повтор `--replay` сохранил **тот же `batch_id`**, **те же `offsets_json`**, ровно **1 строку** в `v_load_batches` и **не изменил** ни бизнес-строки, ни версии истории.
- Проверка на отсутствие ПДн в `iceberg.raw.cdc_events` по всему топику `crm.public.customer` (`snapshot + delta + privacy`): **`PII leaked rows: 0`**.
- Проверка интервалов `v_sku_history` (пример):
  ```text
  ['SKU-CHK-DE299D28', 'Тестовый препарат ДЗ2 DE299D28', 'otc', False, 2026-12-23 16:55:21+00:00,        2026-12-23 16:56:48.096559+00:00]
  ['SKU-CHK-DE299D28', 'Проверка ДЗ2 3bdaa37952',        'otc', False, 2026-12-23 16:56:48.096559+00:00, None]
  ```
- Примечание по исправлению в ходе проверки: в первом прогоне `--scenario` (12/13) встроенная функция Trino `from_iso8601_timestamp()` усекала микросекунды в `dim_price_history.valid_from`/`valid_to` до миллисекунд (`638781` → `638000`). Функция `ts_expr()` в `scripts/load_dds.py` исправлена на точный парсинг до 6 знаков, после чего повторный прогон дал **13/13 pass**.

---

## 3. Проверка ручного `--replay` на начальной загрузке (`batch-112a8c226ad9`)

### Команда
```bash
py -3.11 D:\hw1\hw01\scripts\load_dds.py --batch-id batch-112a8c226ad9 --replay
```

### Результат (140.62 с, exit `0`)
```text
v_load_batches      : 1        (['batch-112a8c226ad9', 'success'])
v_sale_line         : 75708
v_purchase_line     : 6000
v_movement          : 22000
v_customer          : 2500
v_sku               : 600
v_sku_history       : 600
v_price_history     : 1800
```
Ни одной дублирующей строки и ни одной лишней версии SCD2.
