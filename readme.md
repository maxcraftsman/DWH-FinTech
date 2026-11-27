# 🏦 FinTech Real-Time & Batch Data Platform (DWH + Anti-Fraud + Data Governance)

End-to-end дата-платформа для процессинга банковских транзакций, выявления фрода в реальном времени (near real-time) и формирования регуляторной и управленческой отчетности.

Архитектура спроектирована с опорой на лучшие практики финтеха и фреймворк **DAMA-DMBOK**: реализованы **CDC (Change Data Capture)**, **Exactly-Once семантика**, **SCD Type 2**, сквозной **Data Lineage**, автоматическая сверка балансов (**Reconciliation**) и защита персональных данных (**PII**).

---

## 🏗 Архитектура решения

```text
[Transaction Generator] 
        │
        ▼ (OLTP Writes)
  [PostgreSQL (Core)] ──(Debezium CDC)──► [Apache Kafka]
                                               │
                     ┌─────────────────────────┴─────────────────────────┐
                     ▼ (Streaming: Anti-Fraud)                           ▼ (Batch: DWH Ingestion)
         [PySpark Structured Streaming]                          [Apache Airflow 2.x]
                     │                                                   │
                     ▼ (Alerts & Metrics)                                ▼ (Raw / ODS Layer)
              [ClickHouse] ◄──────(dbt Core + DQ Tests)─────────── [PostgreSQL (DWH)]
                     │                                                   │
                     ▼                                                   │
             [Apache Superset]                                           │
                                                                         ▼
        ┌────────────────────────────────────────────────────────────────┴────┐
        │   [OpenMetadata] ◄── (Metadata, Data Lineage, Glossary, DQ Logs)    │
        └─────────────────────────────────────────────────────────────────────┘
```

### Потоки данных:
1. **Hot Path (Near Real-Time):** Генератор эмулирует поток карточных транзакций в OLTP-базу. **Debezium** захватывает изменения из WAL-логов PostgreSQL и отправляет в **Kafka**. **PySpark Streaming** читает события, применяет правила антифрода (например, *impossible travel* или всплеск транзакций за 1 минуту) и пишет алерты напрямую в **ClickHouse**.
2. **Cold Path (Batch DWH & Reconciliation):** **Airflow** по расписанию забирает батчи из Kafka/ODS, обеспечивает идемпотентную загрузку, запускает трансформации **dbt** (построение витрин, SCD2 для тарифов и лимитов клиентов) и проводит автоматическую сверку балансов.
3. **Governance Path (Metadata & Lineage):** **OpenMetadata** по расписанию парсит метаданные из PostgreSQL, ClickHouse, Airflow и манифесты `dbt`, строя сквозной граф происхождения данных (End-to-End Data Lineage) и бизнес-глоссарий.

---

## 🛠 Технологический стек

| Компонент | Технология | Роль в проекте и ценность для финтеха |
| :--- | :--- | :--- |
| **CDC (Захват изменений)** | **Debezium** | Чтение транзакций из WAL-логов без нагрузки на боевую БД. |
| **Брокер сообщений** | **Apache Kafka** | Буферизация потока транзакций, гарантия доставки событий. |
| **Потоковая обработка** | **PySpark Streaming** | Окна (windowing), дедупликация, anti-fraud правила в реальном времени. |
| **Оркестрация** | **Apache Airflow 2.x** | Управление батч-пайплайнами, ретраи, контроль SLA и алертинг. |
| **OLTP / DWH (ODS & DDS)** | **PostgreSQL** | Хранение транзакций (ACID), идемпотентный сырой слой, маскирование PII. |
| **Трансформация + DQ** | **dbt Core** | Моделирование (Kimball), SCD Type 2, тесты качества данных. |
| **OLAP / Витрины** | **ClickHouse** | Быстрые аналитические агрегаты по миллионам транзакций и фрод-алертам. |
| **Data Catalog & Lineage** | **OpenMetadata** | Каталог данных, сквозной Data Lineage, бизнес-глоссарий и тегирование PII. |
| **Визуализация** | **Apache Superset** | Операционные дашборды, мониторинг фрода и бизнес-метрик (GMV, Approval Rate). |
| **Инфраструктура** | **Docker Compose + Makefile** | Воспроизводимое локальное окружение, запуск одной командой. |

---

## 🏛 Соответствие практикам Data Governance (DAMA-DMBOK)

Инженерные решения в проекте напрямую закрывают ключевые области знаний (Knowledge Areas) фреймворка **DAMA-DMBOK**:

* **1. Data Quality (Управление качеством данных):**
  * Внедрен подход **DQ as Code** на базе `dbt tests`: проверка уникальности, отсутствия `NULL`, валидности кодов валют (ISO 4217) и свежести данных (*freshness*).
  * Реализован пайплайн **Data Reconciliation** (сверка данных): автоматический тест проверяет, что сумма успешных транзакций в OLTP-источнике с точностью до копейки совпадает с итоговыми витринами в ClickHouse (расхождение = `0.00`).
* **2. Metadata Management (Управление метаданными):**
  * Развернут **OpenMetadata** для централизованного каталога данных.
  * Настроен автоматический сбор **Column-Level Data Lineage** (от источника в PostgreSQL через dbt-модели до витрин ClickHouse).
  * Заведен **Business Glossary** для ключевых финтех-метрик (*GMV, Approval Rate, Fraud Rate, Chargeback*) с привязкой к владельцам данных (Data Owners).
* **3. Data Security (Безопасность данных — 152-ФЗ / PCI DSS):**
  * На уровне ETL настроено маскирование ФИО и хэширование номеров карт (PAN) при переливе данных из сырого слоя в ODS.
  * В OpenMetadata внедрено автоматическое тегирование колонок с чувствительными данными (`PII.Sensitive`, `PCI.CardData`).
  * В PostgreSQL и ClickHouse настроена ролевая модель доступа (RBAC) для разделения прав инженеров и аналитиков.
* **4. Data Integration & Interoperability (Интеграция данных):**
  * Использован паттерн **CDC (Debezium)** для неинвазивного захвата изменений.
  * Обеспечена **идемпотентность и Exactly-Once семантика** (дедупликация по `transaction_id` + watermarking в PySpark и `MERGE` / `DELETE-INSERT` в батчах).
* **5. Data Modeling & Design (Моделирование данных):**
  * Архитектура разделена на слои: `Raw (Staging) → ODS → DDS → Data Marts`.
  * Реализовано медленно меняющееся измерение **SCD Type 2** (через `dbt snapshots`) для хранения истории изменений кредитных лимитов и статусов KYC клиентов на любой момент времени в прошлом.

---

## 📊 Дашборды (Apache Superset)

В проекте преднастроены 2 дашборда:
1. **Risk & Anti-Fraud Monitor (Real-Time):** количество заблокированных транзакций в минуту, топ правил срабатывания фрода, география аномалий.
2. **Executive FinTech Overview (Batch):** динамика оборота (GMV), средний чек, конверсия в успешную оплату (Approval Rate) в разрезе МСС-кодов и типов карт.

---

## 🚀 Быстрый запуск

### Предварительные требования
* Docker & Docker Compose (рекомендуется выделить **12 GB RAM** с учетом OpenMetadata и Spark)
* `make`

### Инструкция

1. **Клонируйте репозиторий:**
   ```bash
   git clone https://github.com
   cd fintech-data-platform
   ```

2. **Установите локальные Python-зависимости:**
   ```bash
   python -m pip install -r requirements.txt
   ```

3. **Подготовьте секрет для OpenMetadata ingestion:**
   ```bash
   cp .env.example .env
   ```
   Задайте `OM_JWT_TOKEN` в `.env`, используя JWT service account/bot. Не коммитьте `.env`.

4. **Поднимите инфраструктуру и инициализируйте коннекторы:**
   ```bash
   make up
   ```
   *Команда ждёт готовности PostgreSQL и Debezium, идемпотентно регистрирует CDC-коннектор, выполняет миграции OpenMetadata и запускает сервисы по этапам. При первом запуске PostgreSQL init создаёт OLTP-таблицы и FDW-источники для dbt.*

5. **Запустите генератор транзакций (эмуляция нагрузки + фрод-атаки):**
   ```bash
   make generate-traffic
   ```
   Оставьте генератор работающим, пока строятся модели и собираются metadata.

6. **Постройте dbt-модели, snapshot, DQ-тесты и артефакты lineage:**
   ```bash
   make test-dq
   ```

7. **Запустите сбор метаданных и построение Data Lineage в OpenMetadata:**
   ```bash
   make ingest-metadata
   ```

8. **Доступ к интерфейсам:**
   * **OpenMetadata:** `http://localhost:8585` (`admin@open-metadata.org` / `admin`)
   * **Apache Airflow:** `http://localhost:18080` (`admin` / `admin`)
   * **Apache Superset:** `http://localhost:8088` (`admin` / `admin`)
   * **Kafka UI:** `http://localhost:8090`

9. **Остановка и очистка окружения:**
   ```bash
   make down
   ```
---

## 📂 Структура проекта

```text
fintech-data-platform/
├── .env.example                          # Шаблон переменных окружения
├── .gitignore                            # Исключения для Git
├── docker-compose.yml                    # Вся инфраструктура (11 сервисов + init-контейнеры)
├── makefile                              # Управление жизненным циклом платформы
├── requirements.txt                      # Зависимости для Python-генератора
├── README.md                             # Подробная документация с архитектурой и DAMA-DMBOK
├── airflow/
│   └── dags/
│       └── fintech_dwh_pipeline.py       # DAG с контролем SLA и запуском dbt
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── schema.yml                    # Документация и DQ-тесты
│   │   ├── staging/
│   │   │   ├── stg_clients.sql           # Маскирование PII и SHA-256
│   │   │   └── stg_transactions.sql
│   │   └── marts/
│   │       └── dm_daily_turnover.sql     # Витрина GMV и Approval Rate
│   ├── snapshots/
│   │   └── snp_clients.sql               # SCD Type 2
│   └── tests/
│       └── assert_reconciliation.sql     # Point-in-Time сверка OLTP vs DWH
├── debezium/
│   └── postgres-connector.json           # Конфигурация CDC
├── generator/
│   └── produce_transactions.py           # Генератор потока транзакций и фрод-атак
├── openmetadata/
│   ├── postgres_dwh.yaml                 # Ingestion метаданных DWH
│   └── dbt_lineage.yaml                  # Ingestion Data Lineage и тестов dbt
├── postgres/
│   └── init-databases.sql                # DDL инициализации баз и таблиц
├── spark/
│   └── antifraud_stream.py               # PySpark Structured Streaming -> ClickHouse
└── superset/
    ├── risk_antifraud_dashboard.zip      # Экспорт дашборда Real-Time Anti-Fraud
    └── executive_overview_dashboard.zip  # Экспорт дашборда Batch DWH
```
