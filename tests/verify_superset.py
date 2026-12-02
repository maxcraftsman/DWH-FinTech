"""Проверки внутри контейнера Superset после импорта."""
import os

from sqlalchemy import create_engine, text
from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db
    from superset.models.dashboard import Dashboard
    from superset.connectors.sqla.models import SqlaTable

    expected = {"Risk & Anti-Fraud Monitor (Real-Time)", "Executive FinTech Overview (Batch DWH)"}
    dashboards = [d for d in db.session.query(Dashboard).all() if d.dashboard_title.strip() in expected]
    assert {d.dashboard_title.strip() for d in dashboards} == expected
    assert all(d.published and d.slices for d in dashboards), "Дашборды не опубликованы или не содержат графиков"
    dataset = db.session.query(SqlaTable).filter_by(table_name="fraud_alerts").one()
    assert dataset.main_dttm_col == "event_time"
    assert any(c.column_name == "event_time" and c.is_dttm for c in dataset.columns)
    password = os.environ["DEMO_DB_PASSWORD"]
    queries = [
        (f"clickhousedb://admin:{password}@clickhouse:8123/analytics",
         "SELECT count(*) FROM analytics.fraud_alerts"),
        (f"postgresql+psycopg2://admin:{password}@postgres:5432/dwh",
         "SELECT count(*) FROM analytics_dm.dm_daily_turnover"),
    ]
    for uri, query in queries:
        engine = create_engine(uri)
        try:
            with engine.connect() as conn:
                assert conn.execute(text(query)).scalar() > 0
        finally:
            engine.dispose()
