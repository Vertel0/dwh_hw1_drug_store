# ER-диаграмма сервиса каталога (catalog_service_db)

База данных: `catalog_service_db`  
Зона ответственности: Товарная номенклатура (SKU), МНН (действующие вещества), производители, категории, признак ЖНВЛП, история изменений реквизитов и интервальные цены (SCD2).

---

## Диаграмма связей (Mermaid)

```mermaid
erDiagram
    SKU ||--o{ SKU_INN : "содержит МНН (M:N)"
    INN ||--o{ SKU_INN : "входит в состав"
    SKU ||--o{ SKU_HISTORY : "история реквизитов (SCD2)"
    SKU ||--o{ PRICE : "история тарифов (SCD2)"

    SKU {
        bigint id PK "Суррогатный первичный ключ"
        text sku UK "Бизнес-ключ товара (SKU-000148)"
        text sku_name "Торговое наименование"
        text manufacturer_name "Производитель"
        text drug_form "Лекарственная форма (таблетки, мазь)"
        text category "Категория: rx | otc | supplement | device | cosmetics"
        boolean is_rx "Признак рецептурности"
        boolean is_vital "Входит в перечень ЖНВЛП"
        numeric pack_qty "Количество единиц в упаковке"
        boolean is_active "Активен для продажи"
        boolean is_deleted "Soft delete"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }

    INN {
        bigint id PK "Суррогатный первичный ключ"
        text inn_bk UK "Бизнес-ключ МНН (INN-00021)"
        text inn_name "Действующее вещество"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }

    SKU_INN {
        bigint sku_id PK,FK "Ссылка на SKU"
        bigint inn_id PK,FK "Ссылка на МНН"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }

    SKU_HISTORY {
        bigint id PK "Суррогатный первичный ключ"
        bigint sku_id FK "Ссылка на товар"
        text sku "Бизнес-ключ товара"
        text sku_name "Историческое наименование"
        text category "Историческая категория"
        boolean is_rx "Исторический признак рецептурности"
        timestamptz valid_from "Начало действия версии"
        timestamptz valid_to "Конец действия (NULL = текущая)"
        timestamptz created_at "Момент фиксации версии"
        timestamptz updated_at "Техническое поле обновления"
    }

    PRICE {
        bigint id PK "Суррогатный первичный ключ"
        bigint sku_id FK "Ссылка на товар"
        text price_scope "Область: chain | region | pharmacy"
        text scope_bk "ALL (сеть) | код региона | pharmacy_bk"
        numeric price "Цена с фиксированной точкой"
        text currency "Валюта ISO 4217 (RUB)"
        timestamptz valid_from "Старт действия тарифа"
        timestamptz valid_to "Конец действия (NULL = актуален)"
        boolean is_current "Текущий тариф (valid_to IS NULL)"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }
```

---

## Описание таблиц и логики поиска

1. **`sku` (Товары)**:
   - Хранит актуальное состояние товара.
   - Первичный суррогатный ключ: `id` (`bigserial` / `bigint generated always as identity`).
   - Наружу отдается устойчивый бизнес-ключ `sku` (например, `SKU-000148`), по которому сервис логически связывается с продажами (`pos_service`) и складом (`wms_service`).

2. **`inn` и `sku_inn` (МНН / Действующие вещества)**:
   - Реализует отношение **Многие-ко-Многим (M:N)**.
   - Один препарат может содержать несколько активных веществ (комбинированные препараты), а одно вещество входит во множество разных аналогов SKU.
   - Первичный ключ `sku_inn`: составной `(sku_id, inn_id)`.

3. **`sku_history` (Архив изменений характеристик SKU)**:
   - Фиксирует изменение названия, категории и признака `is_rx`.
   - Поиск состояния на любой момент времени $T$:
     ```sql
     SELECT * FROM sku_history 
     WHERE sku_id = :sku_id 
       AND valid_from <= :timestamp 
       AND (valid_to > :timestamp OR valid_to IS NULL);
     ```

4. **`price` (Архив и актуальные тарифы / SCD2)**:
   - Области действия:
     - `chain` — действует по всей сети (`scope_bk = 'ALL'`);
     - `region` — региональная цена (`scope_bk = 'RU-MOW'`);
     - `pharmacy` — индивидуальная цена аптеки (`scope_bk = 'PH-001'`).
   - Приоритет при поиске: `pharmacy` > `region` > `chain`.
   - Ограничение целостности в PostgreSQL: исключение пересечений интервалов для одного товара и зоны через `EXCLUDE USING gist (sku_id WITH =, price_scope WITH =, scope_bk WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)`.
