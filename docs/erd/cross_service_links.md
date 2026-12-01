# Сквозные связи между сервисами по Business Keys

В архитектуре DWH физические внешние ключи (`FOREIGN KEY`) между четырьмя независимыми базами данных отсутствуют. Вся интеграция опирается на **логические ссылки по стабильным Business Keys**.

---

## Диаграмма кросс-сервисных связей (Mermaid)

```mermaid
erDiagram
    CATALOG_SKU ||..o{ POS_RECEIPT_LINE : "sku (артикул товара)"
    CATALOG_SKU ||..o{ WMS_BATCH : "sku (к какому товару партия)"
    CATALOG_SKU ||..o{ WMS_PURCHASE_LINE : "sku (заказываемый товар)"
    CATALOG_SKU ||..o{ WMS_MOVEMENT : "sku (перемещаемый товар)"
    CATALOG_SKU ||..o{ WMS_STOCK_BALANCE : "sku (товар в остатках)"

    WMS_BATCH ||..o{ POS_RECEIPT_LINE : "batch_bk (партия проданной пачки)"
    CRM_CUSTOMER ||..o{ POS_RECEIPT : "customer_bk (покупатель по карте)"
    POS_PHARMACY ||..o{ WMS_MOVEMENT : "dst_bk / src_bk (аптека как склад)"
    POS_PHARMACY ||..o{ WMS_STOCK_BALANCE : "location_bk (остатки в аптеке)"

    CATALOG_SKU {
        text sku PK "Бизнес-ключ товара (SKU-000148) в catalog_service_db"
    }

    POS_RECEIPT_LINE {
        text sku FK "Логическая ссылка на товар из каталога"
        text batch_bk FK "Логическая ссылка на партию со склада"
    }

    WMS_BATCH {
        text batch_bk PK "Бизнес-ключ партии (BATCH-2026-04417)"
        text sku FK "Логическая ссылка на товар из каталога"
    }

    CRM_CUSTOMER {
        text customer_bk PK "Бизнес-ключ клиента (CUST-000142) в crm_service_db"
    }

    POS_RECEIPT {
        text receipt_bk PK "Бизнес-ключ чека"
        text customer_bk FK "Логическая ссылка на клиента (NULL без карты)"
    }
```

---

## Реестр кросс-сервисных ссылок

| Бизнес-ключ | База-источник (владелец) | Где используется как логический внешний ключ | Зачем нужна эта ссылка |
|-------------|--------------------------|---------------------------------------------|------------------------|
| **`sku`** | `catalog_service_db` (`sku.sku`) | 1. `pos_service_db.receipt_line.sku`<br>2. `wms_service_db.batch.sku`<br>3. `wms_service_db.purchase_line.sku`<br>4. `wms_service_db.movement.sku`<br>5. `wms_service_db.stock_balance.sku` | Связывает физические движения товара на складе и продажи на кассах с описанием препарата в каталоге. |
| **`batch_bk`** | `wms_service_db` (`batch.batch_bk`) | `pos_service_db.receipt_line.batch_bk` | Требование фармнадзора: по пробитому чеку мгновенно находим конкретную серию со склада. |
| **`customer_bk`** | `crm_service_db` (`customer.customer_bk`) | `pos_service_db.receipt.customer_bk` | Привязка чека к клиенту при покупке с картой лояльности. |
| **`pharmacy_bk`** | `pos_service_db` (`pharmacy.pharmacy_bk`) | 1. `wms_service_db.movement.dst_bk`<br>2. `wms_service_db.stock_balance.location_bk`<br>3. `catalog_service_db.price.scope_bk` | Склад отгружает в аптеку и ведет там остатки; каталог назначает локальные цены для конкретной аптеки. |
