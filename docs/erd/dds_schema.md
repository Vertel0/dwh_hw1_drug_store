# ER-диаграмма детального слоя DDS (`dwh_detailed`)

Модель: **Dimensional Modeling (Star Schema)** поверх **Apache Iceberg (`format_version = 2`, Parquet)** в бакете `s3://warehouse/dwh_detailed/`.

- Бизнес-ключи (`sku`, `customer_bk`, `pharmacy_bk`, `batch_bk`, `supplier_bk`, `dc_bk`, `receipt_bk`, `purchase_bk`, `movement_bk`) используются вместо автоинкрементных `*_sk`, что делает `MERGE INTO` и идемпотентный `--replay` детерминированными в Iceberg/Trino.
- Каждая таблица `fact_*` и `dim_*` содержит поля lineage: `source_system`, `batch_id`, `loaded_at`.
- Физические `FOREIGN KEY` в Iceberg не поддерживаются; связи логические и проверяются авточекером.

```mermaid
erDiagram
    dim_sku ||--o{ fact_sale_line : "sku"
    dim_batch ||--o{ fact_sale_line : "batch_bk"
    dim_pharmacy ||--o{ fact_sale_line : "pharmacy_bk"
    dim_customer |o--o{ fact_sale_line : "customer_bk (nullable, masked on soft delete)"

    dim_sku ||--o{ dim_sku_history : "sku (SCD2)"
    dim_sku ||--o{ dim_price_history : "sku (SCD2)"

    dim_supplier ||--o{ fact_purchase_line : "supplier_bk"
    dim_distribution_center ||--o{ fact_purchase_line : "dc_bk"
    dim_sku ||--o{ fact_purchase_line : "sku"
    dim_batch |o--o{ fact_purchase_line : "batch_bk (nullable)"

    dim_batch ||--o{ fact_movement : "batch_bk"
    dim_sku ||--o{ fact_movement : "sku"
    dim_customer |o--o{ fact_movement : "dst_bk (if dst_type='customer')"
    dim_batch }o--|| dim_sku : "sku"

    fact_sale_line {
        varchar receipt_bk PK "grain: (receipt_bk, line_no)"
        int line_no PK
        varchar sku
        varchar batch_bk
        varchar pharmacy_bk
        varchar customer_bk "nullable"
        decimal quantity "DECIMAL(12,3)"
        decimal unit_price "DECIMAL(14,2)"
        decimal line_discount "DECIMAL(14,2)"
        decimal line_amount "DECIMAL(14,2), sign of source"
        boolean is_rx_snapshot
        varchar sku_name_snapshot
        timestamptz receipt_dt "UTC, partition month()"
        varchar doc_type "sale / refund"
        varchar parent_receipt_bk "nullable"
        varchar currency
        varchar source_system "pos"
        varchar batch_id
        timestamptz loaded_at
    }

    fact_purchase_line {
        varchar purchase_bk PK "grain: (purchase_bk, line_no)"
        int line_no PK
        varchar supplier_bk
        varchar dc_bk
        varchar sku
        varchar batch_bk "nullable"
        timestamptz ordered_at "UTC, partition month()"
        timestamptz received_at "nullable"
        decimal quantity "DECIMAL(12,3)"
        decimal unit_cost "DECIMAL(14,2)"
        decimal line_cost "DECIMAL(14,2)"
        varchar currency
        varchar source_system "wms"
        varchar batch_id
        timestamptz loaded_at
    }

    fact_movement {
        varchar movement_bk PK "grain: movement_bk"
        varchar batch_bk
        varchar sku
        varchar movement_type
        varchar src_type "nullable"
        varchar src_bk "nullable"
        varchar dst_type "nullable"
        varchar dst_bk "nullable"
        decimal qty "DECIMAL(12,3)"
        timestamptz dispatched_at "nullable"
        timestamptz moved_at "UTC, partition month()"
        varchar source_system "wms"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_sku {
        varchar sku PK
        varchar sku_name
        varchar inn_name "from stg_sku_inn + stg_inn"
        varchar manufacturer_name
        varchar drug_form
        varchar category
        boolean is_rx
        boolean is_vital
        decimal pack_qty "DECIMAL(10,2)"
        boolean is_active
        boolean is_deleted "filtered in v_sku"
        varchar source_system "catalog"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_sku_history {
        varchar sku PK
        timestamptz valid_from PK "deterministic from event"
        varchar sku_name
        varchar category
        boolean is_rx
        timestamptz valid_to "NULL = open"
        varchar source_system "catalog"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_price_history {
        varchar sku PK
        varchar price_scope PK
        varchar scope_bk PK
        timestamptz valid_from PK
        decimal price "DECIMAL(14,2)"
        varchar currency
        timestamptz valid_to "NULL = open"
        boolean is_current
        varchar source_system "catalog"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_customer {
        varchar customer_bk PK
        int birth_year
        varchar sex
        varchar city
        varchar region
        varchar loyalty_level
        boolean marketing_opt_in "from stg_consent"
        timestamptz registered_at
        boolean is_deleted "soft delete, no PII stored"
        timestamptz anonymized_at
        varchar source_system "crm"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_pharmacy {
        varchar pharmacy_bk PK
        varchar pharmacy_name
        varchar region
        varchar city
        varchar address
        date opened_at
        date closed_at
        boolean is_active
        varchar source_system "pos"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_batch {
        varchar batch_bk PK
        varchar sku
        varchar series_no
        date manufactured_date
        date expiry_date
        timestamptz received_at
        varchar source_system "wms"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_supplier {
        varchar supplier_bk PK
        varchar supplier_name
        varchar country
        boolean is_active
        varchar source_system "wms"
        varchar batch_id
        timestamptz loaded_at
    }

    dim_distribution_center {
        varchar dc_bk PK
        varchar dc_name
        varchar region
        varchar city
        boolean is_active
        varchar source_system "wms"
        varchar batch_id
        timestamptz loaded_at
    }
```

## Вспомогательные и служебные таблицы

- **Staging (`dwh_detailed.stg_*`):** `stg_receipt_header`, `stg_receipt_line`, `stg_consent`, `stg_inn`, `stg_sku_inn`, `stg_sku_raw` — хранят последнее состояние отдельных исходных таблиц для безопасной склейки составных сущностей при частичных инкрементальных батчах.
- **Контроль загрузок (`dwh_detailed.meta_*`):** `meta_load_batches` (1 строка на `batch_id`, `offsets_json`, `status`, `events_count`, `is_replay`), `meta_watermarks` (`topic`, `partition_id`, `next_offset`).
- **Raw (`raw.cdc_events`, `s3://raw/`):** сырые JSON-события Debezium с партиционированием `(source_system, day(ingested_at))`.
