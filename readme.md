# FinTech Data Platform — DWH + Streaming + Data Governance

Демонстрационная инженерная платформа на синтетических банковских данных. Не production-ready, не сертифицирована по PCI DSS/152-ФЗ. Реальные платёжные данные использовать нельзя.

## Архитектура

```mermaid
flowchart TD
    G[Генератор] --> P[PostgreSQL OLTP]
    P --> D[Debezium CDC]
    D --> K[Kafka]
    K --> S[Spark Structured Streaming]
    S --> C[ClickHouse: raw alerts]
    C --> V[Deduplicated view]
    P -->|postgres_fdw| W[PostgreSQL DWH]
    A[Airflow] --> B[dbt models / snapshots / tests]
    B --> W
    B --> M[OpenMetadata ingestion]
    W --> U[Superset]
    V --> U
```

- **Streaming:** CDC только транзакций; обработка insert/snapshot событий, пороговое правило amount > 100000 (в номинальных единицах валюты, без FX-нормализации). Это демонстрационное правило, не полноценный банковский антифрод.
- **Batch:** Airflow запускает dbt каждые 15 минут; источник — PostgreSQL FDW, не Kafka. Модели ODS и витрина дневных оборотов, SCD2 клиентских атрибутов, тесты качества и сверка агрегатов по валюте.
- **Governance:** конфигурации OpenMetadata для PostgreSQL и артефактов dbt; полнота lineage требует проверки запущенного окружения.
- **BI:** два экспортированных шаблона Superset, импорт через make. Требуется проверка подключения драйверов и схем.

## Надёжность и ограничения

Spark использует event time Debezium, watermark 10 минут, bounded deduplication по transaction_id и постоянный checkpoint. Пишет ограниченными порциями из executor partitions, без collect() на драйвере. Ошибки записи передаются Spark. Семантика доставки **at-least-once**: повторная отправка может создать физические дубликаты в raw-таблице. ReplacingMergeTree и представление FINAL дают логически дедуплицированное чтение по transaction_id. Это не Exactly-Once и не гарантия отсутствия потерь при произвольной задержке событий: поздние события за пределами watermark могут быть отброшены. Контракт предполагает неизменяемые транзакции; UPDATE/DELETE не обрабатываются. Повторный запуск требует сохранения Kafka, ClickHouse и checkpoint volumes.

dbt source freshness проверяет created_at транзакций (предупреждение 30 мин, ошибка 60 мин). Сверка OLTP/DWH использует cutoff; для изменяемых/запаздывающих данных нужна отдельная snapshot-consistency стратегия.

## Запуск

```bash
git clone https://github.com/maxcraftsman/DWH-FinTech.git && cd DWH-FinTech
```

Docker Compose v2, GNU Make, Python 3.10+, curl, около 12 GB RAM.

```bash
make setup
```
```bash
python -m pip install psycopg2-binary==2.9.9 Faker==25.2.0
```
```bash
make up
```
```bash
make generate-traffic
```
```bash
make test-dq
```

Подробности: [QUICKSTART](QUICKSTART.md). Не используйте старый .env с фиксированными паролями. Для старого демо-окружения сохраните нужные данные и выполните make reset только если разрешена полная потеря локальных томов. Затем создайте новые секреты.

## Безопасность

Порты привязаны к 127.0.0.1. make setup генерирует случайные пароли и ключи в игнорируемом .env. Для простоты локальной среды используется общий demo-пароль и технические admin-аккаунты. OpenMetadata может поставляться с заводским локальным входом — немедленно смените пароль перед использованием. Kafka без TLS/SASL, сервисы без production RBAC, маскирование/хэширование лишь демонстрационные. Не выставлять в интернет.

## Проверки и benchmark

```bash
make test
```
```bash
make benchmark
```

Benchmark вставляет 1000 синтетических транзакций и измеряет время от commit до наблюдения всех логически уникальных алертов в ClickHouse; печатает JSON и возвращает ошибку при таймауте. Это smoke/performance сценарий, не доказательство production throughput. Опубликованных измерений пока нет; результаты зависят от окружения. CI проверяет синтаксис Python, unit-тесты sink и Compose config. Полноценный интеграционный запуск требуется отдельно.
