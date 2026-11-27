## 🚀 Пошаговое руководство (Quickstart)

Ниже приведен полный воспроизводимый сценарий развертывания платформы с нуля до получения живых дашбордов в Superset и графа Data Lineage в OpenMetadata.

### Предварительные требования
* **Docker & Docker Compose v2** (выделить минимум **12 GB RAM** для контейнеров с учетом OpenMetadata, Elasticsearch и Spark)
* **Python 3.10+** и **GNU Make**
* Свободные порты на хосте: `5432`, `8083`, `8088`, `8090`, `8123`, `8585`, `9000`, `9092`, `18080`

---

### Шаг 1. Клонирование репозитория и подготовка окружения

```bash
git clone https://github.com
cd fintech-data-platform

# Создаем файл окружения из шаблона
cp .env.example .env

# Устанавливаем зависимости для локального генератора транзакций
pip install -r requirements.txt
```

---

### Шаг 2. Запуск инфраструктуры и CDC-пайплайна

```bash
make up
```
**Что сделает эта команда автоматически:**
1. Поэтапно поднимет все сервисы (`PostgreSQL`, `Kafka`, `ClickHouse`, `Debezium`, `PySpark`, `Airflow`, `OpenMetadata`, `Superset`).
2. Инициализирует базы `oltp_core`, `dwh`, `airflow`, `openmetadata`, создаст таблицы с `REPLICA IDENTITY FULL` и настроит FDW-связку в `dwh`.
3. Дождется готовности REST API Debezium и идемпотентно зарегистрирует CDC-коннектор.

---

### Шаг 3. Генерация транзакций и проверка Anti-Fraud (Hot Path)

Запустите эмулятор потока карточных платежей (включает периодический вброс фрод-аномалий на сумму `> 100 000`):

```bash
make generate-traffic
```
*Оставьте скрипт работать в отдельном окне терминала на 20–30 секунд (затем можно остановить через `Ctrl+C` или оставить в фоне для live-обновления графиков).*

**Проверка работы Real-Time контура:**
1. **Kafka UI** (`http://localhost:8090`): убедитесь, что появились топики `dbserver1.public.clients` и `dbserver1.public.transactions`.
2. **ClickHouse** (проверка пойманных PySpark фрод-алертов):
   ```bash
   docker exec -i fintech-clickhouse clickhouse-client --user admin --password admin --query "SELECT * FROM analytics.fraud_alerts LIMIT 5"
   ```

---

### Шаг 4. Сборка витрин DWH и запуск тестов качества данных (Cold Path)

Выполните батч-трансформации `dbt` (маскирование ФИО, хэширование карт SHA-256, историчность SCD Type 2), Point-in-Time сверку балансов (`Reconciliation`) и генерацию артефактов для каталога данных:

```bash
make test-dq
```
*(Опционально)* Вы также можете открыть **Apache Airflow** (`http://localhost:18080`, логин/пароль: `admin` / `admin`), перевести переключатель DAG `fintech_dwh_batch_and_dq_pipeline` в положение **ON** и запустить его вручную.

---

### Шаг 5. Наполнение Data Catalog и построение Data Lineage (OpenMetadata)

1. Откройте **OpenMetadata** (`http://localhost:8585`, логин/пароль: `admin` / `admin`).
2. Перейдите в **Settings → Bots → `ingestion-bot`**, нажмите **Generate New Token** и скопируйте JWT-токен.
3. Вставьте скопированный токен в переменную `OM_JWT_TOKEN` внутри файла `.env`.
4. Запустите сбор метаданных и графа зависимостей из `dbt`:
   ```bash
   make ingest-metadata
   ```
5. Перейдите в **Explore → Tables → `dm_daily_turnover` → вкладка Lineage**, чтобы увидеть сквозной граф происхождения данных от OLTP до витрины и статусы прохождения DQ-тестов.

---

### Шаг 6. Получение первых дашбордов (Apache Superset)

1. Откройте **Apache Superset** (`http://localhost:8088`, логин/пароль: `admin` / `admin`).
2. Перейдите в верхнее меню **Dashboards** и нажмите иконку **Import Dashboard** (стрелка вверх в правом верхнем углу).
3. Импортируйте подготовленные архивы автоматически:
   ```bash
   make import-dashboards
   ```
   Команда загружает оба ZIP из `superset/` и настраивает подключения к ClickHouse и PostgreSQL DWH.
4. Откройте любой из дашбордов — графики автоматически наполнятся сгенерированными данными.

---

### 🧹 Остановка и полная очистка окружения

```bash
make down
```