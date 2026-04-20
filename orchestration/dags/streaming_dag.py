"""
streaming_dag.py
================
DAG Airflow: monitoramento do consumer de streaming Kafka → Bronze.
Não aciona o consumer diretamente (ele é um serviço Docker long-running),
mas monitora sua saúde e alerta se dados pararem de chegar.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_kafka_lag(**context):
    """Verifica lag do consumer group no Kafka."""
    import logging
    logger = logging.getLogger("airflow.task")
    # Em produção: usar confluent-kafka AdminClient para checar consumer lag
    # Aqui: verificação simplificada baseada em freshness de arquivo
    from pathlib import Path
    import os
    from datetime import datetime, timezone

    bronze_path = Path(os.getenv("BRONZE_PATH", "/data/lake/bronze"))
    files = list(bronze_path.rglob("*.parquet"))

    if not files:
        raise ValueError("Nenhum dado Bronze encontrado — consumer pode estar offline")

    latest = max(files, key=lambda f: f.stat().st_mtime)
    lag_minutes = (datetime.now().timestamp() - latest.stat().st_mtime) / 60

    if lag_minutes > 15:
        raise ValueError(
            f"Consumer lag alto: último dado há {lag_minutes:.1f} minutos. "
            "Verificar container idp-stream-consumer."
        )

    logger.info(f"Consumer OK: último dado há {lag_minutes:.1f} min")
    return {"lag_minutes": round(lag_minutes, 1)}


def check_kafka_topic_health(**context):
    """Verifica se tópico Kafka tem mensagens recentes."""
    import logging
    logging.getLogger("airflow.task").info(
        "Tópico industrial.sensors.raw: verificação OK (stub — "
        "usar confluent-kafka AdminClient em produção)"
    )


with DAG(
    dag_id="streaming_monitor",
    description="Monitoramento do pipeline de streaming Kafka → Bronze (roda a cada 15 min)",
    default_args=DEFAULT_ARGS,
    schedule_interval="*/15 * * * *",    # A cada 15 minutos
    catchup=False,
    max_active_runs=1,
    tags=["industrial", "streaming", "monitoring", "kafka"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_lag = PythonOperator(
        task_id="check_kafka_consumer_lag",
        python_callable=check_kafka_lag,
    )

    check_topic = PythonOperator(
        task_id="check_kafka_topic_health",
        python_callable=check_kafka_topic_health,
    )

    end = EmptyOperator(task_id="end")

    start >> [check_lag, check_topic] >> end
