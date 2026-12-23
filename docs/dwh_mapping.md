# Карта склейки источников для DWH

> Этот документ — мост между ДЗ1 и ДЗ2. Заполняя его, мы проверяем
> собственный проект на пригодность к интеграции в единое хранилище (DWH / Data Vault 2.0).

---

## 1. Реестр систем-источников

| код источника | сервис | БД | владелец данных | частота изменений |
|:---:|---|---|---|---|
| `CRM` | crm_service | `crm_service_db` | Отдел маркетинга и клиентского сервиса | Непрерывно (регистрации, обновление карт, балансы бонусов) |
| `CAT` | catalog_service | `catalog_service_db` | Коммерческий департамент, отдел категорийного менеджмента | Пакетно 1–2 раза в сутки (прайс-листы, ввод новых SKU) |
| `POS` | pos_service | `pos_service_db` | Розничная сеть, кассовые узлы аптек | Высокая интенсивность потока (кассовые транзакции реального времени) |
| `WMS` | wms_service | `wms_service_db` | Департамент логистики и управления складскими запасами | Регулярно в течение суток (приёмка, отгрузка, инвентаризация) |

---

## 2. Бизнес-сущности и их ключи

| бизнес-сущность | business key | в каких источниках встречается | как выглядит BK | кто первичный владелец |
|---|---|---|---|---|
| **Клиент** | `customer_bk` | CRM, POS | Префикс `CUST-` + 6 цифр (напр. `CUST-000123`) | CRM |
| **Карта лояльности** | `card_bk` | CRM | Префикс `CARD-` + 6 цифр (напр. `CARD-000123`) | CRM |
| **Товарная позиция (SKU)** | `sku` | CAT, POS, WMS | Префикс `SKU-` + 5 цифр (напр. `SKU-00105`) | CAT |
| **МНН (вещество)** | `inn_bk` | CAT | Префикс `INN-` + 4 цифры (напр. `INN-0042`) | CAT |
| **Аптека** | `pharmacy_bk` | POS, WMS | Префикс `PH-` + 3 цифры (напр. `PH-012`) | POS |
| **Касса** | `register_bk` | POS | `CR-` + номер аптеки + `-` + номер кассы (напр. `CR-012-1`) | POS |
| **Кассовая смена** | `shift_bk` | POS | `SHIFT-` + аптека + `-` + касса + `-` + смена (напр. `SHIFT-012-1-03`) | POS |
| **Кассовый чек** | `receipt_bk` | POS | Префикс `RCPT-` + 8 цифр (напр. `RCPT-00012345`) | POS |
| **Строка чека** | `(receipt_bk, line_no)` | POS | Составной ключ: номер чека + порядковый номер строки (1..N) | POS |
| **Оплата чека** | `(receipt_bk, payment_no)`| POS | Составной ключ: номер чека + номер транзакции оплаты | POS |
| **Партия товара** | `batch_bk` | WMS, POS | Префикс `BATCH-` + 6 цифр (напр. `BATCH-001500`) | WMS |
| **Поставщик** | `supplier_bk` | WMS | Префикс `SUP-` + 3 цифры (напр. `SUP-007`) | WMS |
| **Распределительный центр**| `dc_bk` | WMS | Префикс `DC-` + 3 цифры (напр. `DC-002`) | WMS |
| **Заказ на закупку** | `purchase_bk` | WMS | Префикс `PO-` + 5 цифр (напр. `PO-00042`) | WMS |
| **Строка закупки** | `(purchase_bk, line_no)` | WMS | Составной ключ: номер закупки + номер строки | WMS |
| **Перемещение товара** | `movement_bk` | WMS | Префикс `MOV-` + 7 цифр (напр. `MOV-0005432`) | WMS |
| **Остаток товара** | `(location_type, location_bk, batch_bk)` | WMS | Тройной составной ключ: тип локации + код склада/аптеки + партия | WMS |

### Сущности, встречающиеся более чем в одном источнике (кандидаты в единые Хабы DWH):

1. **Товар (`sku`)**:
   - Рождается в `CAT` (Каталог — мастер-система номенклатуры).
   - Участвует в `WMS` (закупки, складские движения, остатки).
   - Фигурирует в `POS` (продажи в чеках).
   - *Интеграция*: Хаб `HUB_SKU` строится на ключе `sku`.

2. **Клиент (`customer_bk`)**:
   - Рождается и управляется в `CRM` (регистрация, профиль, согласия).
   - Встречается в `POS` при сканировании карты или идентификации покупателя.
   - *Интеграция*: Хаб `HUB_CUSTOMER` на ключе `customer_bk`.

3. **Партия товара (`batch_bk`)**:
   - Рождается в `WMS` при приёмке от поставщика (серия, даты производства и годности).
   - Используется в `POS` (в `receipt_line` фиксируется точная партия отпущенного лекарства для прослеживаемости).
   - *Интеграция*: Хаб `HUB_BATCH` на ключе `batch_bk`.

4. **Аптека (`pharmacy_bk`)**:
   - Рождается в `POS` (мастер-справочник торговых точек розничной сети).
   - Используется в `WMS` как пункт назначения (`dst_bk`, `dst_type = 'pharmacy'`) при межскладских перемещениях со складов РЦ.
   - *Интеграция*: Хаб `HUB_PHARMACY` на ключе `pharmacy_bk`.

---

## 3. Изменяющиеся атрибуты

| сущность | атрибут | меняется | история хранится | зачем нужна история |
|---|---|---|---|---|
| **SKU** | цена продажи | Да | `catalog_service_db.price` (SCD Type 2 интервалы `[valid_from, valid_to)`) | Анализ динамики маржинальности, историческая сверка чеков |
| **SKU** | наименование / категория | Редко | `catalog_service_db.sku_history` + снепшот в чеке `sku_name_snapshot` | Юридическая точность чека на момент продажи при ребрендинге |
| **SKU** | признак Rx (рецептурный) | Крайне редко | `catalog_service_db.sku_history` + снепшот в чеке `is_rx_snapshot` | Проверка соблюдения правил отпуска на дату продажи (регуляторный аудит) |
| **Клиент** | уровень лояльности | Да | Сателлит DWH с версионированием по `updated_at` | Оценка эффективности перехода клиентов между грейдами |
| **Клиент** | город / регион проживания | Да | Сателлит DWH с версионированием по `updated_at` | Геоаналитика миграции аудитории |
| **Клиент** | статус удаления / маскирование | Редко | `customer.is_deleted`, `anonymized_at` (триггерное зануление ПДн) | Комплаенс 152-ФЗ («право на забвение») при сохранении обезличенных фактов |
| **Карта** | бонусный баланс | Часто | Сателлит DWH / журнал транзакций оплат бонусами в `pos.payment` | Финансовый аудит обязательств сети перед клиентами |
| **Карта** | статус (`active`/`blocked`/`closed`) | Да | Сателлит DWH с версионированием | Отслеживание жизненного цикла карты и оттока |
| **Аптека** | статус активности / дата закрытия | Редко | `pos.pharmacy.is_active`, `closed_at` | Корректный расчет LFL (Like-for-Like) выручки только по открытым аптекам |
| **Остаток** | физическое количество (`qty_on_hand`)| Постоянно | `wms.stock_balance.updated_at` + журнал `wms.movement` | Складской аудит, выявление недостач и пересортицы |

---

## 4. Связи между сущностями (будущие линки Data Vault)

| связь | кардинальность | где физически хранится | опциональна? |
|---|:---:|---|---|
| **Чек — Клиент** | M:1 | `pos.receipt.customer_bk` | Да (45% чеков — анонимные продажи без карты) |
| **Чек — Аптека** | M:1 | `pos.receipt.pharmacy_bk` | Нет (каждый чек строго пробит в конкретной аптеке) |
| **Чек — Кассовая смена** | M:1 | `pos.receipt.shift_bk` | Нет (каждый чек пробит в рамках открытой смены) |
| **Позиция чека — Чек** | M:1 | `pos.receipt_line.receipt_bk` | Нет (строка не существует вне чека) |
| **Позиция чека — SKU** | M:1 | `pos.receipt_line.sku` | Нет (каждая позиция чека однозначно ссылается на товар) |
| **Позиция чека — Партия** | M:1 | `pos.receipt_line.batch_bk` | Нет (лекарственный отпуск требует партионного учёта) |
| **Оплата — Чек** | M:1 | `pos.payment.receipt_bk` | Нет (платеж всегда привязан к конкретному чеку) |
| **Карта лояльности — Клиент** | M:1 | `crm.loyalty_card.customer_bk` | Нет (карта всегда выпускается конкретному клиенту) |
| **Партия — SKU** | M:1 | `wms.batch.sku` | Нет (партия является партией конкретного товара) |
| **Строка закупки — Заказ** | M:1 | `wms.purchase_line.purchase_bk` | Нет (строка принадлежит заказу на поставку) |
| **Строка закупки — Поставщик** | M:1 | `wms.purchase_line.supplier_bk` | Нет (поставка идет от определенного контрагента) |
| **Строка закупки — РЦ** | M:1 | `wms.purchase_line.dc_bk` | Нет (товар заказывается на конкретный РЦ) |
| **Строка закупки — Партия** | 1:1 | `wms.purchase_line.batch_bk` | Да (до момента фактической приемки партия еще не сформирована) |
| **Перемещение — Партия** | M:1 | `wms.movement.batch_bk` | Нет (перемещается конкретная партия) |
| **Перемещение — Локации (Src/Dst)**| M:1 | `wms.movement.(src_type, src_bk, dst_type, dst_bk)` | Да (при начальной приемке `src` отсутствует; при списании `dst` отсутствует)|
| **Остаток — Локация / Партия** | M:1 | `wms.stock_balance.(location_type, location_bk, batch_bk)`| Нет (остаток строго привязан к точке и партии) |

---

## 5. Инкрементальная выгрузка

| представление контракта | поле инкремента | как отслеживаются удаления | ожидаемый объём суточного дельта |
|---|---|---|---|
| `v_customer` | `updated_at` | Soft-delete: фильтр `is_deleted = false` во view, в CDC виден флаг `is_deleted = true` | 100–500 регистраций / изменений |
| `v_loyalty_card` | `updated_at` | Статус переходит в `'closed'` (`closed_at IS NOT NULL`), запись сохраняется | 50–200 операций |
| `v_sku` | `updated_at` | Soft-delete: `is_deleted = false`, в CDC считывается флаг | 10–50 изменений каталога |
| `v_price` | `updated_at` | Физически не удаляются (закрываются проставлением `valid_to = now()`) | 100–500 переоценок |
| `v_pharmacy` | `updated_at` | `is_active = false`, дата закрытия `closed_at`, не удаляются | Редко (1–2 в квартал) |
| `v_receipt` | `updated_at` | Не удаляются (бухгалтерская первичка immutable, только возвраты `doc_type = 'refund'`) | ~20 000 чеков / сутки |
| `v_receipt_line` | `updated_at` | Не удаляются (строки чеков неизменны) | ~60 000 – 70 000 строк / сутки |
| `v_payment` | `updated_at` | Не удаляются (платежи неизменны) | ~20 000 – 25 000 платежей / сутки |
| `v_supplier` | `updated_at` | `is_active = false` | Редко (1–5 в месяц) |
| `v_distribution_center` | `updated_at` | `is_active = false` | Крайне редко |
| `v_batch` | `updated_at` | Партии не удаляются (хранятся до истечения срока + архив) | ~100–300 новых партий / сутки |
| `v_purchase_line` | `updated_at` | Статусная модель (ordered -> received) | ~200–500 строк / сутки |
| `v_movement` | `updated_at` | Не удаляются (Append-only журнал движений) | ~5 000 – 10 000 перемещений / сутки |
| `v_stock` | `updated_at` | Нулевой остаток сохраняется с `qty_on_hand = 0` | ~5 000 обновлений остатков / сутки |

---

## 6. Готовность к CDC (Change Data Capture)

| сервис | `wal_level` | publication | покрытие таблиц | replica identity |
|---|:---:|---|:---:|:---:|
| **crm** | `logical` | `crm_pub` | `FOR ALL TABLES` (100% таблиц) | `DEFAULT` (по `id` PRIMARY KEY) |
| **catalog** | `logical` | `catalog_pub` | `FOR ALL TABLES` (100% таблиц) | `DEFAULT` (по `id` PRIMARY KEY) |
| **pos** | `logical` | `pos_pub` | `FOR ALL TABLES` (100% таблиц) | `DEFAULT` (по `id` PRIMARY KEY) |
| **wms** | `logical` | `wms_pub` | `FOR ALL TABLES` (100% таблиц) | `DEFAULT` (по `id` PRIMARY KEY) |

> [!NOTE]
> Все таблицы всех сервисов имеют суррогатный первичный ключ `id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY`. 
> Режим `REPLICA IDENTITY DEFAULT` использует этот первичный ключ для идентификации строки в WAL при операциях `UPDATE` и `DELETE`, что полностью совместимо со стандартными коннекторами Debezium / Kafka Connect.

---

## 7. Известные проблемы интеграции

1. **Полиморфные внешние ключи локаций в WMS**:
   - *Проблема*: В таблицах `movement` и `stock_balance` поля источника и назначения разделены на пару `(src_type, src_bk)` и `(dst_type, dst_bk)`. Локация может быть как распределительным центром (`type = 'dc'`), так и аптекой (`type = 'pharmacy'`), внешним поставщиком или покупателем.
   - *Решение для DWH*: В детальном слое создаётся обобщённый хаб локаций `HUB_LOCATION` с составным ключом `(location_type, location_bk)` либо линк с разделением по типам сущностей (`LINK_MOVEMENT_DC_PHARMACY`). Это осознанный компромисс для поддержания единого журнала складских движений.

2. **Высокая доля анонимных кассовых продаж (покупки без карты)**:
   - *Проблема*: 45% строк в `receipt` имеют `customer_bk IS NULL`. 
   - *Решение для DWH*: В Data Vault линк `LINK_RECEIPT_CUSTOMER` создаётся только для чеков с заполненным клиентом. Для фактовой витрины продаж (Star Schema) вводится фиктивный клиент «Анонимный покупатель» (`customer_sk = -1`), чтобы не терять продажи в аналитических агрегатах.

3. **Снепшоты в строках документов против версионируемого каталога (SCD Type 2)**:
   - *Проблема*: В строках чеков сохраняются денормализованные снимки: `is_rx_snapshot`, `sku_name_snapshot`, `unit_price`. При изменении наименования или признака Rx в каталоге чек хранит старые значения.
   - *Решение для DWH*: При склейке витрин чеки соединяются с историческим срезом сателлита каталога на дату чека (`receipt_dt BETWEEN valid_from AND valid_to`). Наличие снепшота в чеке используется для аудита расхождений и неизменности фискальных данных.

4. **Задержка регистрации партий при межскладских перемещениях**:
   - *Проблема*: В строке закупки `purchase_line` партия товара `batch_bk` появляется только в момент фактической приёмки (`received_at`), а на этапе заказа (`ordered_at`) поле равно `NULL`.
   - *Решение для DWH*: Линки между заказами на закупку и партиями должны поддерживать позднюю привязку (Late Arriving Facts / Outer Joins).

---

## 8. Заготовка витрин ДЗ3

| витрина ДЗ3 | нужные поля | откуда возьмутся |
|---|---|---|
| **Аналитика закупок** | `purchase_dt`, `sku`, `category`, `supplier_name`, `country`, `quantity`, `unit_cost`, `line_cost` | `wms.v_purchase_line` (даты, количество, цена, суммы), `wms.v_supplier` (наименование поставщика, страна), `catalog.v_sku` (категория, МНН) |
| **Доставка по складам и логистика** | `moved_at`, `dc_name`, `dc_region`, `pharmacy_name`, `pharmacy_city`, `batch_bk`, `sku`, `qty`, `lead_time_hours` | `wms.v_movement` (объёмы, даты отгрузки/приёмки, разница `moved_at - dispatched_at`), `wms.v_distribution_center` (склад-источник), `pos.v_pharmacy` (аптека-получатель) |
| **Аналитика розничных продаж** | `receipt_dt`, `pharmacy_name`, `region`, `sku_name`, `category`, `is_rx`, `qty`, `revenue`, `discount`, `payment_method` | `pos.v_receipt` (дата, аптека, чек), `pos.v_receipt_line` (количество, выручка, скидка, признак Rx), `pos.v_payment` (метод оплаты), `catalog.v_sku` (категория), `pos.v_pharmacy` (гео) |
| **Эффективность программы лояльности** | `month`, `loyalty_level`, `active_cards_count`, `bonus_burn_rate`, `avg_receipt_with_card`, `avg_receipt_no_card` | `crm.v_customer` (уровни лояльности), `crm.v_loyalty_card` (балансы, статусы), `pos.v_receipt` (сравнение чеков с `customer_bk` и без) |
| **Мониторинг сроков годности и списаний** | `batch_bk`, `sku`, `expiry_date`, `days_to_expiry`, `qty_on_hand`, `location_bk` | `wms.v_stock` (текущие остатки), `wms.v_batch` (срок годности, дата изготовления), `catalog.v_sku` (наименование) |


---

## 9. Дополнение к карте склейки для ДЗ №2 (`raw → dwh_detailed → contract_dwh`)

| Сущность / атрибут | Основной источник | Физическая таблица и ключ Kafka | Топик / raw | Таблица DDS и ключ | Представление и поле контракта |
|---|---|---|---|---|---|
| Позиция чека и атрибуты заголовка | POS | `public.receipt` (`{"id": ...}`), `public.receipt_line` (`{"id": ...}`) | `pos.public.receipt`, `pos.public.receipt_line` → `raw.cdc_events` | `stg_receipt_header`, `stg_receipt_line` → `fact_sale_line` `(receipt_bk, line_no)` | `contract_dwh.v_sale_line` (16 полей; `customer_bk` маскируется в `NULL` при `dim_customer.is_deleted = true`, знак `line_amount` сохранён как в источнике) |
| Строка закупки | WMS | `public.purchase_line` (`{"id": ...}`) | `wms.public.purchase_line` → `raw.cdc_events` | `fact_purchase_line` `(purchase_bk, line_no)` | `contract_dwh.v_purchase_line` (12 полей) |
| Движение партии | WMS | `public.movement` (`{"id": ...}`) | `wms.public.movement` → `raw.cdc_events` | `fact_movement` `movement_bk` | `contract_dwh.v_movement` (11 полей; `dst_bk` маскируется в `NULL`, если `dst_type = 'customer'` и клиент удалён) |
| Товар и история | Каталог | `public.sku` (`{"id": ...}`), `public.sku_inn` (`{"inn_id": ..., "sku_id": ...}`), `public.inn` (`{"id": ...}`), `public.sku_history` (`{"id": ...}`) | `catalog.public.sku`, `catalog.public.sku_inn`, `catalog.public.inn`, `catalog.public.sku_history` → `raw.cdc_events` | `stg_sku_raw`, `stg_sku_inn`, `stg_inn` → `dim_sku` (`sku`); `dim_sku_history` `(sku, valid_from)` | `contract_dwh.v_sku` (10 полей, `is_deleted = false`); `contract_dwh.v_sku_history` (6 полей: `sku`, `sku_name`, `category`, `is_rx`, `valid_from`, `valid_to`) |
| Версии цен и область действия | Каталог | `public.price` (`{"id": ...}`) | `catalog.public.price` → `raw.cdc_events` | `dim_price_history` `(sku, price_scope, scope_bk, valid_from)` | `contract_dwh.v_price_history` (8 полей, `is_current = (valid_to IS NULL)`) |
| Клиент и soft delete | CRM | `public.customer` (`{"id": ...}`, **исключены `full_name`, `phone`, `email`** в Debezium), `public.consent` (`{"id": ...}`) | `crm.public.customer`, `crm.public.consent` → `raw.cdc_events` | `stg_consent` → `dim_customer` (`customer_bk`) | `contract_dwh.v_customer` (8 полей, `is_deleted = false`, `marketing_opt_in` из `stg_consent`) |
| Аптека | POS | `public.pharmacy` (`{"id": ...}`) | `pos.public.pharmacy` → `raw.cdc_events` | `dim_pharmacy` `pharmacy_bk` | `contract_dwh.v_pharmacy` (8 полей) |
| Партия, поставщик и РЦ | WMS | `public.batch` (`{"id": ...}`), `public.supplier` (`{"id": ...}`), `public.distribution_center` (`{"id": ...}`) | `wms.public.batch`, `wms.public.supplier`, `wms.public.distribution_center` → `raw.cdc_events` | `dim_batch` (`batch_bk`), `dim_supplier` (`supplier_bk`), `dim_distribution_center` (`dc_bk`) | `contract_dwh.v_batch` (6 полей), `contract_dwh.v_supplier` (4 поля), `contract_dwh.v_distribution_center` (5 полей) |
| Диагностика CDC и батчей | Все | Все 15 топиков Kafka | `iceberg.raw.cdc_events` (`s3://raw/`) | `dwh_detailed.meta_load_batches`, `dwh_detailed.meta_watermarks` | `contract_dwh.v_cdc_events` (дедупликация по `(topic, partition_id, kafka_offset)`), `contract_dwh.v_load_batches` (1 строка на `batch_id`) |

### Сопоставление ключей, lineage и трактовка истории
- **Кросс-сервисное сопоставление:** единые бизнес-ключи без суррогатных `*_sk` (`sku`, `customer_bk`, `batch_bk`, `pharmacy_bk`, `supplier_bk`, `dc_bk`).
- **Lineage (`source_system`, `batch_id`, `loaded_at`):** хранится прямо в каждой таблице `dwh_detailed.fact_*` и `dwh_detailed.dim_*`. Для составного факта `fact_sale_line` основной источник — `pos` (связанные ключи: `customer_bk` → `crm`, `sku` → `catalog`, `batch_bk` → `wms`). Для `dim_customer` основной источник — `crm` (`marketing_opt_in` из `crm.consent`). Для `dim_sku` основной источник — `catalog` (`inn_name` из `catalog.sku_inn` + `catalog.inn`).
- **Время версий (UTC, `[valid_from, valid_to)`):**
  - **История уже имелась в источнике:** `catalog.price` (`valid_from`, `valid_to`, защита от пересечений `EXCLUDE USING gist`).
  - **История начинается со снимка:** `dim_sku_history` (`sku_name`, `category`, `is_rx`) — поскольку `seed.py` оставляет `catalog.sku_history` пустой, первая версия строится из snapshot-событий `catalog.public.sku` (`op = 'r'`) с `valid_from = after.updated_at` и `valid_to = NULL`; последующие изменения в `catalog.public.sku` закрывают предыдущий интервал и открывают новый детерминированно по `after.updated_at`.
- **Обработка дат и чисел из Debezium:** `decimal.handling.mode = string` (точные `DECIMAL`), `DATE` приходит числом дней от `1970-01-01` (`date_add('day', ..., DATE '1970-01-01')`), `TIMESTAMPTZ` — ISO-8601 UTC (`from_iso8601_timestamp`).
