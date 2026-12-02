# Quickstart (локальный демонстрационный стенд)

Только синтетические данные. Docker Compose v2, Python 3.10+, GNU Make, curl, ~12 GB RAM.

```bash
git clone https://github.com/maxcraftsman/DWH-FinTech.git && cd DWH-FinTech && make setup
```
```bash
python -m pip install psycopg2-binary==2.9.9 Faker==25.2.0 && make up
```

Запустите генератор в отдельном терминале:
```bash
make generate-traffic
```

В другом терминале:
```bash
make test-dq
```

Сервисы доступны только на localhost: Kafka UI 8090, Airflow 18080, Superset 8088, OpenMetadata 8585, ClickHouse HTTP 8123. Для Airflow/Superset пользователь admin, пароль DEMO_DB_PASSWORD из .env. В OpenMetadata смените заводской пароль и создайте JWT ingestion bot; укажите OM_JWT_TOKEN в .env.

```bash
make ingest-metadata
```
```bash
make import-dashboards
```
```bash
make benchmark
```

Проверяйте статус CDC-коннектора и логи Spark/Airflow. Для старых версий требуется чистое демо-окружение или ручная миграция: новый пароль не обновляет существующие БД автоматически. Остановка с сохранением томов:
```bash
make down
```
Полное удаление локальных данных (необратимо):
```bash
make reset
```
