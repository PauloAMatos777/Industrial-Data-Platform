"""
silver_gold_dag.py
==================
DAG Airflow: Silver → Gold (agregações e KPIs)
Executa após batch_bronze_silver ter concluído com sucesso.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.trigger_rule import TriggerRule

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email": ["data-alerts@industrial.company.com"],
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=1),
}


def run_silver_to_gold(**context):
    import sys, os
    sys.path.insert(0, "/opt/airflow/dags/../../processing/batch")
    from silver_to_gold import SilverToGoldPipeline

    execution_date = context["data_interval_start"].date()
    pipeline = SilverToGoldPipeline(
        silver_path=os.getenv("SILVER_PATH", "/data/lake/silver"),
        gold_path=os.getenv("GOLD_PATH", "/data/lake/gold"),
    )
    metrics = pipeline.run(target_date=execution_date)
    context["ti"].xcom_push(key="gold_metrics", value=metrics)

    if metrics.get("status") != "success":
        raise ValueError(f"Pipeline Silver→Gold falhou: {metrics}")
    return metrics


def load_to_postgres(**context):
    """Carrega dados Gold no PostgreSQL para servir a API."""
    import os
    from datetime import date
    from pathlib import Path
    import pandas as pd
    from sqlalchemy import create_engine, text

    execution_date = context["data_interval_start"].date()
    gold_path = Path(os.getenv("GOLD_PATH", "/data/lake/gold"))
    db_url = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres/industrial")

    engine = create_engine(db_url)

    # Carrega gold_equipment_daily
    daily_path = gold_path / "gold_equipment_daily" / f"date={execution_date}" / "data.parquet"
    if daily_path.exists():
        df = pd.read_parquet(daily_path)

        # Upsert via staging table
        with engine.begin() as conn:
            df.to_sql("_staging_equipment_daily", conn, schema="industrial",
                      if_exists="replace", index=False)
            conn.execute(text("""
                INSERT INTO industrial.fact_equipment_daily
                    (availability, quality_rate, oee, total_readings,
                     anomaly_count, anomaly_rate, bad_quality_count,
                     offline_count, spike_count, drift_count, processed_at)
                SELECT availability, quality_rate, oee, total_readings,
                       anomaly_count, anomaly_rate, bad_quality_count,
                       offline_count, spike_count, drift_count,
                       NOW()
                FROM industrial._staging_equipment_daily
                ON CONFLICT (date_sk, equipment_sk) DO UPDATE
                    SET oee = EXCLUDED.oee,
                        processed_at = NOW()
            """))

    import logging
    logging.getLogger("airflow.task").info(f"Gold carregado no PostgreSQL para {execution_date}")


def run_pipeline_monitor(**context):
    """Executa health checks da pipeline após execução."""
    import sys
    sys.path.insert(0, "/opt/airflow/dags/../../monitoring")
    from pipeline_monitor import PipelineMonitor
    import json, logging

    monitor = PipelineMonitor()
    checks = monitor.run_all_checks()
    result = monitor.to_dict()

    logging.getLogger("airflow.task").info(
        f"Monitor: {json.dumps(result, indent=2)}"
    )

    critical = [c for c in checks if c.status == "CRITICAL"]
    if critical:
        raise ValueError(f"Pipeline monitor: {len(critical)} checks CRITICAL")
    return result


with DAG(
    dag_id="silver_to_gold",
    description="Agregação Silver → Gold com KPIs industriais e carga no PostgreSQL",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 4 * * *",    # 04:00 UTC (após Bronze→Silver das 02:00)
    catchup=False,
    max_active_runs=1,
    tags=["industrial", "silver", "gold", "batch", "kpi"],
) as dag:

    start = EmptyOperator(task_id="start")

    # Aguarda DAG upstream concluir
    wait_for_silver = ExternalTaskSensor(
        task_id="wait_for_bronze_silver",
        external_dag_id="batch_bronze_silver",
        external_task_id="notify_success",
        timeout=7200,
        poke_interval=60,
        mode="reschedule",
    )

    aggregate = PythonOperator(
        task_id="run_silver_to_gold",
        python_callable=run_silver_to_gold,
    )

    load_pg = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    monitor = PythonOperator(
        task_id="run_pipeline_monitor",
        python_callable=run_pipeline_monitor,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    end = EmptyOperator(task_id="end")

    start >> wait_for_silver >> aggregate >> load_pg >> monitor >> end
