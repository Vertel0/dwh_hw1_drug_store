# ER-диаграмма складской системы (wms_service_db)

База данных: `wms_service_db`  
Зона ответственности: Поставщики, распределительные центры, партионный учет (серии, сроки годности), закупки, история перемещений товаров и неснижаемые складские остатки.

---

## Диаграмма связей (Mermaid)

```mermaid
erDiagram
    SUPPLIER ||--o{ PURCHASE_LINE : "поставляет по заказам"
    DISTRIBUTION_CENTER ||--o{ PURCHASE_LINE : "принимает закупки"
    BATCH ||--o{ PURCHASE_LINE : "оприходует партию"
    BATCH ||--o{ MOVEMENT : "перемещается партия"
    BATCH ||--o{ STOCK_BALANCE : "учитывается в остатках"

    SUPPLIER {
        bigint id PK "Суррогатный первичный ключ"
        text supplier_bk UK "Бизнес-ключ поставщика (SUP-001)"
        text supplier_name "Наименование поставщика"
        text country "Страна регистрации"
        boolean is_active "Флаг активности поставщика"
        timestamptz created_at
        timestamptz updated_at
    }

    DISTRIBUTION_CENTER {
        bigint id PK "Суррогатный первичный ключ"
        text dc_bk UK "Бизнес-ключ РЦ (DC-01)"
        text dc_name "Название склада/РЦ"
        text region "Регион нахождения"
        text city "Город"
        boolean is_active "Действует ли склад"
        timestamptz created_at
        timestamptz updated_at
    }

    BATCH {
        bigint id PK "Суррогатный первичный ключ"
        text batch_bk UK "Бизнес-ключ партии (BATCH-2026-04417)"
        text sku "Бизнес-ключ товара из каталога"
        text series_no "Номер производственной серии"
        date manufactured_date "Дата производства"
        date expiry_date "Срок годности"
        timestamptz received_at "Время первой приемки на склад"
        timestamptz created_at
        timestamptz updated_at
    }

    PURCHASE_LINE {
        bigint id PK "Суррогатный первичный ключ"
        text purchase_bk "Номер документа закупки"
        int line_no "Номер строки закупки (1, 2...)"
        bigint supplier_id FK "Ссылка на поставщика"
        bigint dc_id FK "Ссылка на РЦ назначения"
        text sku "Бизнес-ключ товара"
        bigint batch_id FK "Ссылка на партию (NULL до приемки)"
        numeric quantity "Заказанное количество"
        numeric unit_cost "Закупочная цена за единицу"
        numeric line_cost "Стоимость позиции (quantity * unit_cost)"
        char currency "Валюта закупки: RUB"
        timestamptz ordered_at "Время размещения заказа"
        timestamptz received_at "Время фактической приемки (NULL)"
        timestamptz updated_at
    }

    MOVEMENT {
        bigint id PK "Суррогатный первичный ключ"
        text movement_bk UK "Бизнес-ключ перемещения (MOV-000123)"
        bigint batch_id FK "Ссылка на партию"
        text sku "Бизнес-ключ товара"
        text movement_type "receipt | transfer | sale_writeoff | return | writeoff"
        text src_type "dc | pharmacy | supplier | NULL"
        text src_bk "Бизнес-ключ отправителя"
        text dst_type "dc | pharmacy | customer | NULL"
        text dst_bk "Бизнес-ключ получателя"
        numeric qty "Количество перемещенного товара"
        timestamptz dispatched_at "Время отгрузки со склада"
        timestamptz moved_at "Время фактической приемки получателем"
        timestamptz created_at
        timestamptz updated_at
    }

    STOCK_BALANCE {
        bigint id PK "Суррогатный первичный ключ"
        text location_type "Тип локации: dc | pharmacy"
        text location_bk "Бизнес-ключ склада или аптеки"
        text sku "Бизнес-ключ товара"
        bigint batch_id FK "Ссылка на партию"
        numeric qty_on_hand "Текущий фактический остаток"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Время последнего пересчета"
    }
```

---

## Особенности реализации бизнес-инвариантов

1. **Уникальность серии производителя**:
   - `UNIQUE (sku, series_no)` в таблице `batch`.
2. **Контроль срока годности**:
   - `CHECK (expiry_date > manufactured_date)`.
   - Просроченная партия (`expiry_date <= CURRENT_DATE`) блокируется от отгрузок и продаж.
3. **Неотрицательный остаток**:
   - В таблице `stock_balance` накладывается `CHECK (qty_on_hand >= 0)`.
   - Уникальность строки остатка: `UNIQUE (location_type, location_bk, batch_id)`.
4. **Контроль времени перемещений**:
   - Разница `moved_at - dispatched_at` фиксирует задержку транспортировки. `CHECK (moved_at >= dispatched_at)`.
