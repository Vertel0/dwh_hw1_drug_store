# ER-диаграмма сервиса продаж (pos_service_db)

База данных: `pos_service_db`  
Зона ответственности: Аптеки, кассовые узлы, смены кассиров, кассовые документы (продажи и возвраты), строки чеков с партионным учетом и снапшотами, сплит-оплаты.

---

## Диаграмма связей (Mermaid)

```mermaid
erDiagram
    PHARMACY ||--o{ CASH_REGISTER : "содержит кассы"
    CASH_REGISTER ||--o{ SHIFT : "проводит смены"
    SHIFT ||--o{ RECEIPT : "регистрирует чеки"
    PHARMACY ||--o{ RECEIPT : "место совершения"
    RECEIPT ||--o{ RECEIPT_LINE : "содержит позиции"
    RECEIPT ||--o{ PAYMENT : "оплачивается через"
    RECEIPT ||--o| RECEIPT : "ссылка на исходную продажу (возврат)"

    PHARMACY {
        bigint id PK "Суррогатный первичный ключ"
        text pharmacy_bk UK "Бизнес-ключ аптеки (PH-001)"
        text pharmacy_name "Название аптеки"
        text region "Код региона (RU-MOW)"
        text city "Город"
        text address "Фактический адрес"
        date opened_at "Дата открытия"
        date closed_at "Дата закрытия (NULL = работает)"
        boolean is_active "Признак действующей точки"
        timestamptz created_at
        timestamptz updated_at
    }

    CASH_REGISTER {
        bigint id PK "Суррогатный первичный ключ"
        bigint pharmacy_id FK "Ссылка на аптеку"
        text register_bk UK "Бизнес-ключ кассы (CR-001-01)"
        text serial_number "Заводской номер кассы"
        boolean is_active "Активна ли касса"
        timestamptz created_at
        timestamptz updated_at
    }

    SHIFT {
        bigint id PK "Суррогатный первичный ключ"
        bigint cash_register_id FK "Ссылка на кассу"
        text shift_bk UK "Бизнес-ключ смены (SHIFT-20261110-001)"
        text cashier_bk "Бизнес-ключ кассира"
        timestamptz opened_at "Время открытия смены"
        timestamptz closed_at "Время закрытия (NULL = открыта)"
        text status "Статус: open | closed"
        timestamptz created_at
        timestamptz updated_at
    }

    RECEIPT {
        bigint id PK "Суррогатный первичный ключ"
        text receipt_bk UK "Бизнес-ключ чека (RCPT-20261110-0001)"
        bigint pharmacy_id FK "Ссылка на аптеку"
        bigint shift_id FK "Ссылка на открытую смену"
        text cashier_bk "Бизнес-ключ кассира"
        text customer_bk "Бизнес-ключ покупателя (NULL без карты)"
        text doc_type "Тип: sale | refund"
        bigint parent_receipt_id FK "Ссылка на продажу (для возврата)"
        numeric total_amount "Итоговая сумма чека"
        numeric discount_amount "Сумма предоставленной скидки"
        char currency "Валюта ISO 4217 (RUB)"
        text prescription_bk "Номер рецепта (NULL, если нет Rx товаров)"
        timestamptz receipt_dt "Точное время пробития"
        timestamptz created_at
        timestamptz updated_at
    }

    RECEIPT_LINE {
        bigint id PK "Суррогатный первичный ключ"
        bigint receipt_id FK "Ссылка на чек"
        int line_no "Порядковый номер строки в чеке (1, 2...)"
        text sku "Бизнес-ключ товара из каталога"
        text batch_bk "Бизнес-ключ партии со склада (BATCH-2026-04417)"
        numeric quantity "Количество упаковок"
        numeric unit_price "Цена на момент продажи (снапшот)"
        numeric line_discount "Скидка по строке"
        numeric line_amount "Сумма строки (quantity * unit_price - discount)"
        text sku_name_snapshot "Название товара на момент продажи"
        boolean is_rx_snapshot "Признак рецептурности на момент продажи"
        date batch_expiry_date "Срок годности партии (для проверки I8)"
        text prescription_bk "Номер рецепта на строке (для проверки I10)"
        timestamptz created_at
        timestamptz updated_at
    }

    PAYMENT {
        bigint id PK "Суррогатный первичный ключ"
        bigint receipt_id FK "Ссылка на чек"
        int payment_no "Порядковый номер платежа (1, 2...)"
        text payment_method "Метод: cash | card | bonus | certificate"
        numeric amount "Сумма данного платежа"
        char currency "Валюта ISO 4217 (RUB)"
        timestamptz created_at
        timestamptz updated_at
    }
```

---

## Архитектурные особенности реализации

1. **Разделение шапки и строк чека**:
   - Шапка `receipt` хранит общие реквизиты документа и агрегированную сумму.
   - Позиции `receipt_line` хранят декомпозицию покупки по конкретным товарам и сериям производителей.

2. **Снапшоты данных (Data Snapshots)**:
   - В строке чека сохраняются `unit_price`, `sku_name_snapshot`, `is_rx_snapshot`.
   - Даже если в каталоге изменится название, категория или цена, исторические чеки никогда не исказятся.

3. **Партионный учет (Фармнадзор)**:
   - Поле `batch_bk` обязательно в каждой позиции `receipt_line`. Это позволяет мгновенно найти всех розничных покупателей и чеки в случае отзыва серии производителем.

4. **Сплит-оплаты**:
   - `payment` хранит строки разбивки платежа. Сумма оплат строго равна `receipt.total_amount` (контролируется `CONSTRAINT TRIGGER`).

5. **Возвраты**:
   - Документ `refund` ссылается на чек продажи через `parent_receipt_id`. Возврат не может превышать исходную сумму и количество позиций.
