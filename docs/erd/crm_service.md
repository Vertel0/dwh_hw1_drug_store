# ER-диаграмма сервиса клиентов и лояльности (crm_service_db)

База данных: `crm_service_db`  
Зона ответственности: Профиль клиентов, контакты, версионирование согласий на обработку ПДН и маркетинг, карты лояльности, бонусные балансы и обезличивание данных по 152-ФЗ / GDPR.

---

## Диаграмма связей (Mermaid)

```mermaid
erDiagram
    CUSTOMER ||--o{ LOYALTY_CARD : "владеет картами"
    CUSTOMER ||--o{ CONSENT : "выдает согласия"

    CUSTOMER {
        bigint id PK "Суррогатный первичный ключ"
        text customer_bk UK "Бизнес-ключ клиента (CUST-000142)"
        text full_name "ФИО (обезличивается при удалении)"
        text phone "Телефон (обезличивается при удалении)"
        text email "Email (обезличивается при удалении)"
        int birth_year "Год рождения"
        text sex "Пол ('M' | 'F' | NULL)"
        text city "Город проживания"
        text region "Код региона проживания"
        text loyalty_level "Уровень программы лояльности (Silver, Gold...)"
        boolean is_deleted "Флаг soft delete (скрытие из аналитики)"
        timestamptz anonymized_at "Момент обезличивания ПДН"
        timestamptz registered_at "Дата и время регистрации"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }

    LOYALTY_CARD {
        bigint id PK "Суррогатный первичный ключ"
        bigint customer_id FK "Ссылка на клиента"
        text card_bk UK "Бизнес-ключ карты (CARD-777001)"
        text status "Статус: active | blocked | closed"
        numeric bonus_balance "Текущий баланс бонусов"
        timestamptz issued_at "Дата выпуска карты"
        timestamptz closed_at "Дата блокировки/закрытия"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }

    CONSENT {
        bigint id PK "Суррогатный первичный ключ"
        bigint customer_id FK "Ссылка на клиента"
        text consent_type "Тип: personal_data | marketing"
        text status "Статус: granted | revoked"
        timestamptz granted_at "Дата выдачи согласия"
        timestamptz revoked_at "Дата отзыва согласия (NULL = действует)"
        timestamptz created_at "Техническое поле создания"
        timestamptz updated_at "Техническое поле обновления"
    }
```

---

## Особенности проектирования

1. **Правило одной активной карты**:
   - Клиент за жизнь может перевыпускать карты (утеря, износ), но активной может быть строго одна.
   - В PostgreSQL накладывается частичный уникальный индекс:
     ```sql
     CREATE UNIQUE INDEX uq_customer_single_active_card 
     ON loyalty_card (customer_id) 
     WHERE status = 'active';
     ```

2. **Версионирование согласий**:
   - На каждый тип согласия (`personal_data`, `marketing`) действует строго одно активное согласие:
     ```sql
     CREATE UNIQUE INDEX uq_customer_single_active_consent 
     ON consent (customer_id, consent_type) 
     WHERE status = 'granted';
     ```

3. **Обезличивание и Soft Delete (требование 152-ФЗ)**:
   - Физическое удаление `DELETE FROM customer` запрещено, чтобы не нарушать историческую целостность чеков в POS.
   - При отзыве персональных данных выставляется `is_deleted = true`, контакты заменяются на хеш/NULL (`anonymized_at = now()`), а контрактное представление `v_customer` фильтрует таких клиентов (`WHERE is_deleted = false`).
