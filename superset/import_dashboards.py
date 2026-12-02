#!/usr/bin/env python3
"""Prepare and import bundled Superset dashboards with local Compose DB credentials."""

from __future__ import annotations

import os
import tempfile
import zipfile
from pathlib import Path

from superset.app import create_app


BUNDLES = (
    ("/opt/superset/dashboards/risk_antifraud_dashboard.zip", os.environ["DEMO_DB_PASSWORD"]),
    ("/opt/superset/dashboards/executive_overview_dashboard.zip", os.environ["DEMO_DB_PASSWORD"]),
)
PLACEHOLDER = "XXXXXXXXXX"


def import_bundle(bundle_path: str, password: str) -> None:
    from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand
    from superset.commands.importers.v1.utils import get_contents_from_bundle
    with zipfile.ZipFile(bundle_path) as source_zip:
        files = {
            name: source_zip.read(name)
            for name in source_zip.namelist()
            if not name.endswith("/")
        }

    database_files = [
        name for name in files
        if "/databases/" in f"/{name}" and name.endswith((".yaml", ".yml"))
    ]
    if len(database_files) != 1:
        raise RuntimeError(f"Expected one database YAML in {bundle_path}, found {database_files}")

    db_path = database_files[0]
    db_yaml = files[db_path].decode("utf-8")
    if PLACEHOLDER not in db_yaml:
        raise RuntimeError(f"Expected credential placeholder is missing from {db_path}")
    files[db_path] = db_yaml.replace(PLACEHOLDER, password).encode("utf-8")

    fd, prepared_path = tempfile.mkstemp(suffix=".zip", prefix="superset-dashboard-")
    os.close(fd)
    try:
        with zipfile.ZipFile(prepared_path, "w", compression=zipfile.ZIP_DEFLATED) as target_zip:
            for name, content in files.items():
                target_zip.writestr(name, content)
        with zipfile.ZipFile(prepared_path) as prepared_zip:
            contents = get_contents_from_bundle(prepared_zip)
        ImportDashboardsCommand(contents, overwrite=True).run()
        print(f"Imported dashboard bundle {Path(bundle_path).name}")
    finally:
        Path(prepared_path).unlink(missing_ok=True)


def main() -> None:
    app = create_app()
    with app.app_context():
        from flask import g
        from superset import security_manager
        g.user = security_manager.find_user(username="admin")
        if g.user is None:
            raise RuntimeError("Superset admin user was not found")
        from superset import db
        from superset.models.core import Database

        for bundle_path, password in BUNDLES:
            if not Path(bundle_path).is_file():
                raise FileNotFoundError(f"Dashboard archive not found: {bundle_path}")
            import_bundle(bundle_path, password)

        # Always reset connection strings after import: existing datasource rows
        # are preserved by Superset and may retain stale or malformed URIs.
        uris = {
            "FinTech ClickHouse Real-Time": f"clickhousedb://admin:{os.environ['DEMO_DB_PASSWORD']}@clickhouse:8123/analytics",
            "FinTech PostgreSQL DWH": f"postgresql+psycopg2://admin:{os.environ['DEMO_DB_PASSWORD']}@postgres:5432/dwh",
        }
        for database_name, uri in uris.items():
            database = db.session.query(Database).filter_by(database_name=database_name).one_or_none()
            if database is None:
                raise RuntimeError(f"Imported database not found: {database_name}")
            database.sqlalchemy_uri = uri
        db.session.commit()
        from superset.models.dashboard import Dashboard
        dashboard_titles = {
            "Risk & Anti-Fraud Monitor (Real-Time)",
            "Executive FinTech Overview (Batch DWH)",
        }
        for dashboard in db.session.query(Dashboard).all():
            if dashboard.dashboard_title.strip() in dashboard_titles:
                dashboard.published = True

        # Superset's dashboard importer does not overwrite existing charts.
        # Align any existing chart configuration with the updated bundle fields.
        from superset.connectors.sqla.models import SqlaTable
        dataset = db.session.query(SqlaTable).filter_by(table_name="fraud_alerts").one_or_none()
        if dataset is None:
            raise RuntimeError("Imported ClickHouse dataset fraud_alerts was not found")
        for column in dataset.columns:
            if column.column_name == "detected_at":
                column.column_name = "event_time"
                column.is_dttm = True
            elif column.column_name == "event_time":
                column.is_dttm = True
        dataset.main_dttm_col = "event_time"

        from superset.models.slice import Slice
        for chart in db.session.query(Slice).all():
            params = chart.params
            changed = False
            if "detected_at" in params:
                params = params.replace("detected_at", "event_time")
                changed = True
            if changed:
                chart.params = params
        db.session.commit()
        print("Datasource URIs synchronized; dashboards published; chart time fields aligned")


if __name__ == "__main__":
    main()
