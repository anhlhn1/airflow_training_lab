"""Shared helpers for the lab test suites."""
import os
from datetime import datetime, timedelta
from pathlib import Path

import jinja2

LAB_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = LAB_DIR / "src" / "dags"
SQL_DIR = "sql/lab_gtpc_gtpu_stitching"
DSN = os.environ.get("LAB_DB_DSN", "postgresql://lab:lab@localhost:5433/labdw")


def render_sql(name: str, hour: datetime, sql_dir: str = SQL_DIR) -> str:
    """Render a DAG SQL file exactly like Airflow would for the hourly batch starting at `hour`."""
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(str(DAGS_DIR)), undefined=jinja2.StrictUndefined)
    end = hour + timedelta(hours=1)
    return env.get_template(f"{sql_dir}/{name}.sql").render(data_interval_start=hour, data_interval_end=end)
