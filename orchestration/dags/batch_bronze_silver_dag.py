"""
batch_bronze_silver_dag.py
===========================
DAG Airflow: Bronze → Silver (processamento batch diário)

Executa diariamente às 02:00 UTC para processar dados do dia anterior.
Inclui retries, alertas e controle de dependências.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import logging

logger = logging.getLogger("airflow.task")

# ─── Configuração Padrão da DAG ──────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email": ["data-alerts@industrial.company.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=60),
    "execution_timeout": timedelta(hours=2),
}


# ─── Funções das Tasks ────────────────────────────────────────────────────────

def check_bronze_data_available(**context):
    """
    Verifica se há dados Bronze disponíveis para a data de execução.
    Faz branching: processa se há dados, pula se não há.
    """
    from pathlib import Path
    import os

    execution_date = context["data_interval_start"].date()
    bronze_path = Path(os.getenv("BRONZE_PATH", "/data/lake/bronze"))
    partition = (
        f"year={execution_date.year}/"
        f"month={execution_date.month:02d}/"
        f"day={execution_date.day:02d}"
    )
    partition_dir = bronze_path / partition

    if partition_dir.exists() and any(partition_dir.rglob("*.parquet")):
        file_count = sum(1 for _ in partition_dir.rglob("*.parquet"))
        logger.info(f"Bronze encontrado: {file_count} arquivos em {partition_dir}")
        return "run_bronze_to_silver"
    else:
        logger.warning(f"Bronze vazio/ausente para {execution_date}: {partition_dir}")
        return "skip_processing"


def run_bronze_to_silver(**context):
    """Executa ETL Bronze → Silver."""
    import sys
    sys.path.insert(0, "/opt/airflow/dags/../../processing/batch")
    from bronze_to_silver import BronzeToSilverPipeline
    import os

    execution_date = context["data_interval_start"].date()
    pipeline = BronzeToSilverPipeline(
        bronze_path=os.getenv("BRONZE_PATH", "/data/lake/bronze"),
        silver_path=os.getenv("SILVER_PATH", "/data/lake/silver"),
    )
    metrics = pipeline.run(target_date=execution_date)

    # Pusha métricas para o XCom (acessível por tasks downstream)
    context["ti"].xcom_push(key="silver_metrics", value=metrics)

    if metrics.get("status") != "success":
        raise ValueError(f"Pipeline Bronze→Silver falhou: {metrics}")

    logger.info(f"Bronze→Silver: {metrics}")
    return metrics


def validate_silver_quality(**context):
    """
    Valida qualidade mínima dos dados Silver.
    Falha a DAG se anomaly_rate > 30% (indica problema sistêmico).
    """
    ti = context["ti"]
    metrics = ti.xcom_pull(key="silver_metrics", task_ids="run_bronze_to_silver")

    if not metrics:
        raise ValueError("Métricas Silver não encontradas no XCom")

    anomaly_rate = metrics.get("anomaly_rate_pct", 0)
    n_processed = metrics.get("n_processed", 0)

    logger.info(f"Validação Silver: {metrics}")

    if anomaly_rate > 30:
        raise ValueError(
            f"ALERTA: Taxa de anomalias muito alta ({anomaly_rate:.1f}%). "
            f"Verificar pipeline de ingestão. "
            f"Processados: {n_processed} registros."
        )

    if n_processed < 1000:
        logger.warning(f"Volume muito baixo: {n_processed} registros. Verificar ingestão.")

    logger.info(f"Qualidade Silver OK: anomaly_rate={anomaly_rate:.2f}%, "
                f"n_processed={n_processed:,}")


def notify_success(**context):
    """Log de sucesso com métricas (substituir por Slack/PagerDuty em prod)."""
    ti = context["ti"]
    metrics = ti.xcom_pull(key="silver_metrics", task_ids="run_bronze_to_silver")
    execution_date = context["data_interval_start"].date()

    logger.info(
        f"✅ DAG batch_bronze_silver SUCESSO | "
        f"Data: {execution_date} | "
        f"Registros: {metrics.get('n_processed', 0):,} | "
        f"Anomalias: {metrics.get('n_anomalies', 0)} | "
        f"Tempo: {metrics.get('elapsed_seconds', 0)}s"
    )


def notify_failure(**context):
    """Notificação de falha (substituir por Slack/PagerDuty em prod)."""
    logger.error(
        f"❌ DAG batch_bronze_silver FALHOU | "
        f"Data: {context['data_interval_start'].date()} | "
        f"Task: {context.get('task_instance_key_str', 'unknown')}"
    )


# ─── DAG Definition ──────────────────────────────────────────────────────────

with DAG(
    dag_id="batch_bronze_silver",
    description="ETL diário Bronze → Silver com limpeza e validação de dados industriais",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",      # 02:00 UTC diariamente
    catchup=False,                       # Não processa datas passadas no deploy
    max_active_runs=1,                   # Evita runs paralelas
    tags=["industrial", "bronze", "silver", "batch", "etl"],
    doc_md="""
    ## DAG: batch_bronze_silver

    Processa dados brutos (Bronze) em dados limpos e validados (Silver).

    ### Dependências
    - Requer dados Bronze disponíveis para a data de execução
    - Deve rodar antes da `silver_to_gold` DAG (dependência externa)

    ### SLAs
    - Deve completar em < 2 horas
    - Anomaly rate < 30% (alerta se exceder)

    ### Operações
    1. Verifica disponibilidade de dados Bronze
    2. Executa ETL com limpeza e validação
    3. Calcula Z-score para detecção de anomalias
    4. Valida qualidade mínima dos dados Silver
    5. Notifica resultado
    """,
) as dag:

    start = EmptyOperator(task_id="start")

    check_data = BranchPythonOperator(
        task_id="check_bronze_data_available",
        python_callable=check_bronze_data_available,
    )

    skip = EmptyOperator(task_id="skip_processing")

    process = PythonOperator(
        task_id="run_bronze_to_silver",
        python_callable=run_bronze_to_silver,
    )

    validate = PythonOperator(
        task_id="validate_silver_quality",
        python_callable=validate_silver_quality,
    )

    notify_ok = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    notify_fail = PythonOperator(
        task_id="notify_failure",
        python_callable=notify_failure,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Grafo de dependências
    start >> check_data >> [process, skip]
    process >> validate >> notify_ok >> end
    skip >> end
    [process, validate] >> notify_fail
    notify_fail >> end
