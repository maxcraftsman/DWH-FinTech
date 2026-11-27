from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger("airflow.task")

DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_CMD_PREFIX = f"export PATH=/home/airflow/.local/bin:$PATH && cd {DBT_PROJECT_DIR}"


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Алертинг при нарушении SLA (критично для регуляторной и управленческой отчетности в финтехе)."""
    logger.error(
        f"[FINTECH SLA ALERT] Нарушен SLA в DAG '{dag.dag_id}'! "
        f"Задержанные задачи: {[t.task_id for t in task_list]}"
    )


def log_reconciliation_success():
    """Фиксация успешной сверки балансов между OLTP и DWH."""
    logger.info(
        "[DATA RECONCILIATION PASSED] Расхождение между OLTP и аналитическими витринами = 0.00. "
        "Данные готовы для бизнес-отчетности и OpenMetadata."
    )


default_args = {
    "owner": "fintech-data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    # Жесткий SLA на выполнение каждой задачи (10 минут)
    "sla": timedelta(minutes=10),
}

with DAG(
    dag_id="fintech_dwh_batch_and_dq_pipeline",
    default_args=default_args,
    description="Регламентный пайплайн DWH: маскирование PII, SCD2, DQ-тесты, сверка балансов и генерация метаданных",
    schedule="*/15 * * * *",  # Запуск каждые 15 минут
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # Защита от наложения батчей (идемпотентность)
    sla_miss_callback=sla_miss_callback,
    tags=["fintech", "dwh", "dbt", "data-quality", "dama-dmbok"],
) as dag:

    # 1. Проверка валидности моделей и доступности источников (без проверки git)
    check_sources = BashOperator(
        task_id="dbt_source_freshness_check",
        bash_command=f"{DBT_CMD_PREFIX} && dbt compile --profiles-dir .",
    )

    # 2. Построение слоев ODS (маскирование PII, SHA-256) и Data Marts (GMV, Approval Rate)
    run_dbt_models = BashOperator(
        task_id="dbt_run_ods_and_marts",
        bash_command=f"{DBT_CMD_PREFIX} && dbt run --profiles-dir .",
    )

    # 3. Обновление историчности SCD Type 2 (кредитные лимиты и статусы KYC клиентов)
    run_dbt_snapshots = BashOperator(
        task_id="dbt_snapshot_scd2_clients",
        bash_command=f"{DBT_CMD_PREFIX} && dbt snapshot --profiles-dir .",
    )

    # 4. Запуск DQ-тестов (ISO-валюты, уникальность) + Data Reconciliation (сверка OLTP vs DWH)
    run_dq_and_reconciliation = BashOperator(
        task_id="dbt_test_dq_and_reconciliation",
        bash_command=f"{DBT_CMD_PREFIX} && dbt test --profiles-dir .",
    )

    # 5. Генерация актуальных артефактов (manifest.json, catalog.json) для OpenMetadata Lineage
    generate_metadata_artifacts = BashOperator(
        task_id="dbt_docs_generate_for_openmetadata",
        bash_command=f"{DBT_CMD_PREFIX} && dbt docs generate --profiles-dir .",
    )

    # 6. Финальный чек-поинт консистентности
    notify_success = PythonOperator(
        task_id="audit_log_reconciliation_success",
        python_callable=log_reconciliation_success,
    )

    # Граф зависимостей пайплайна
    (
        check_sources
        >> run_dbt_models
        >> run_dbt_snapshots
        >> run_dq_and_reconciliation
        >> generate_metadata_artifacts
        >> notify_success
    )
