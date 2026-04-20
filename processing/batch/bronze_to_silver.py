"""
bronze_to_silver.py
===================
Pipeline ETL: Bronze → Silver

Responsabilidades:
- Ler dados brutos da camada Bronze (Parquet)
- Validar schema e tipos de dados
- Limpar registros inválidos
- Enriquecer com métricas industriais calculadas
- Detectar anomalias simples
- Escrever na camada Silver (Parquet particionado)

Estratégia de execução: batch diário (triggered pelo Airflow)
"""

import logging
import hashlib
from datetime import datetime, date, timezone, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger("bronze_to_silver")

# ─── Schemas ────────────────────────────────────────────────────────────────

SILVER_SCHEMA = pa.schema([
    # Campos originais validados
    pa.field("event_id",            pa.string()),
    pa.field("timestamp",           pa.timestamp("us", tz="UTC")),
    pa.field("date",                pa.date32()),
    pa.field("hour",                pa.int8()),
    pa.field("production_line",     pa.string()),
    pa.field("equipment_id",        pa.string()),
    pa.field("equipment_type",      pa.string()),
    pa.field("tag",                 pa.string()),
    pa.field("sensor_type",         pa.string()),
    pa.field("value",               pa.float64()),
    pa.field("value_clean",         pa.float64()),  # Valor após limpeza
    pa.field("unit",                pa.string()),
    pa.field("quality",             pa.string()),
    pa.field("failure_mode",        pa.string()),
    pa.field("status",              pa.string()),
    pa.field("shift",               pa.string()),
    # Campos calculados / enriquecidos
    pa.field("is_anomaly",          pa.bool_()),
    pa.field("anomaly_score",       pa.float32()),  # Z-score
    pa.field("rolling_avg_1h",      pa.float64()),
    pa.field("rolling_std_1h",      pa.float64()),
    pa.field("is_within_spec",      pa.bool_()),
    pa.field("spec_lower",          pa.float64()),
    pa.field("spec_upper",          pa.float64()),
    # Metadados de linhagem
    pa.field("_bronze_path",        pa.string()),
    pa.field("_processed_at",       pa.string()),
    pa.field("_pipeline_version",   pa.string()),
    pa.field("_record_hash",        pa.string()),
])

PIPELINE_VERSION = "1.2.0"

# Limites de operação normal por tipo de sensor e equipamento
OPERATIONAL_SPECS = {
    "temperatura": {
        "default":    (20.0, 100.0),
        "REFINER":    (50.0, 110.0),
        "DRYER":      (80.0, 200.0),
        "MOTOR":      (30.0, 90.0),
        "PUMP":       (20.0, 80.0),
        "COMPRESSOR": (30.0, 95.0),
    },
    "vibracao": {
        "default": (0.0, 10.0),
        "REFINER": (0.5, 12.0),
        "MOTOR":   (0.1, 8.0),
    },
    "pressao": {
        "default": (0.5, 10.0),
        "PUMP":    (2.0, 12.0),
        "COMPRESSOR": (1.0, 11.0),
    },
    "energia": {
        "default": (0.0, 200.0),
    },
    "fluxo": {
        "default": (0.0, 300.0),
    },
}


# ─── Funções de Validação ────────────────────────────────────────────────────

class DataQualityEngine:
    """Motor de qualidade de dados para leituras industriais."""

    @staticmethod
    def get_spec(sensor_type: str, equipment_type: str) -> tuple[float, float]:
        specs = OPERATIONAL_SPECS.get(sensor_type, {})
        return specs.get(equipment_type, specs.get("default", (-1e9, 1e9)))

    @staticmethod
    def compute_record_hash(row: pd.Series) -> str:
        """Hash determinístico para deduplicação."""
        key = f"{row['event_id']}:{row['timestamp']}:{row['tag']}:{row['value']}"
        return hashlib.md5(key.encode()).hexdigest()

    @staticmethod
    def validate_schema(df: pd.DataFrame) -> pd.DataFrame:
        """Corrige tipos de dados e preenche campos obrigatórios."""
        required_cols = [
            "event_id", "timestamp", "production_line", "equipment_id",
            "equipment_type", "sensor_type", "value", "unit", "quality"
        ]
        missing = [c for c in required_cols if c not in df.columns]
        if missing:
            raise ValueError(f"Colunas obrigatórias ausentes: {missing}")

        # Conversão de tipos
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df["quality"] = df["quality"].fillna("BAD").str.upper()
        df["failure_mode"] = df["failure_mode"].fillna("none")
        df["status"] = df["status"].fillna("unknown")
        df["shift"] = df["shift"].fillna("unknown")

        # Remove registros sem timestamp válido
        n_before = len(df)
        df = df.dropna(subset=["timestamp", "equipment_id", "sensor_type"])
        n_dropped = n_before - len(df)
        if n_dropped > 0:
            logger.warning(f"Removidos {n_dropped} registros com campos obrigatórios nulos")

        return df

    @staticmethod
    def clean_values(df: pd.DataFrame) -> pd.DataFrame:
        """
        Limpeza de valores:
        - Mantém valor original em 'value'
        - Cria 'value_clean' com substituições inteligentes
        """
        df["value_clean"] = df["value"].copy()

        # Para sensores offline (null) → mantém null
        # Para spikes conhecidos → substitui por NaN (será interpolado)
        mask_bad = (df["quality"] == "BAD") & (df["failure_mode"] == "spike")
        df.loc[mask_bad, "value_clean"] = np.nan

        # Para stuck values → marca como incerto mas mantém valor
        mask_stuck = df["failure_mode"] == "stuck"
        df.loc[mask_stuck, "quality"] = df.loc[mask_stuck, "quality"].replace(
            "GOOD", "UNCERTAIN"
        )

        # Interpola valores nulos dentro de séries temporais do mesmo equipamento
        # (apenas para sensores contínuos como temperatura)
        continuous_sensors = ["temperatura", "pressao", "energia", "fluxo"]
        mask_continuous = df["sensor_type"].isin(continuous_sensors)

        df.loc[mask_continuous, "value_clean"] = (
            df[mask_continuous]
            .groupby(["equipment_id", "sensor_type"])["value_clean"]
            .transform(lambda s: s.interpolate(method="linear", limit=5))
        )

        return df

    @classmethod
    def check_specs(cls, df: pd.DataFrame) -> pd.DataFrame:
        """Verifica se valores estão dentro das especificações operacionais."""
        spec_lower = np.nan
        spec_upper = np.nan

        # Vetorizado por tipo de sensor e equipamento
        specs = []
        for _, row in df.iterrows():
            lo, hi = cls.get_spec(row["sensor_type"], row["equipment_type"])
            specs.append((lo, hi))

        df["spec_lower"] = [s[0] for s in specs]
        df["spec_upper"] = [s[1] for s in specs]
        df["is_within_spec"] = (
            (df["value_clean"] >= df["spec_lower"]) &
            (df["value_clean"] <= df["spec_upper"])
        )
        # Nulls são considerados fora de spec
        df["is_within_spec"] = df["is_within_spec"].fillna(False)
        return df

    @staticmethod
    def detect_anomalies(df: pd.DataFrame, window: str = "1h",
                         z_threshold: float = 3.0) -> pd.DataFrame:
        """
        Detecção de anomalias por Z-score rolante.
        Janela de 1 hora por equipamento/sensor.
        """
        df = df.sort_values("timestamp")

        df["rolling_avg_1h"] = np.nan
        df["rolling_std_1h"] = np.nan
        df["anomaly_score"] = 0.0
        df["is_anomaly"] = False

        for (eq_id, sensor), group in df.groupby(["equipment_id", "sensor_type"]):
            idx = group.index
            series = group.set_index("timestamp")["value_clean"]

            rolling_mean = series.rolling(window, min_periods=3).mean()
            rolling_std = series.rolling(window, min_periods=3).std().fillna(1e-6)

            z_scores = ((series - rolling_mean) / rolling_std).abs()

            df.loc[idx, "rolling_avg_1h"] = rolling_mean.values
            df.loc[idx, "rolling_std_1h"] = rolling_std.values
            df.loc[idx, "anomaly_score"] = z_scores.values.astype(np.float32)
            df.loc[idx, "is_anomaly"] = (z_scores > z_threshold).values

        return df


# ─── Pipeline Principal ──────────────────────────────────────────────────────

class BronzeToSilverPipeline:
    """
    Executa o ETL Bronze → Silver para uma data de processamento.
    Idempotente: re-execuções produzem o mesmo resultado.
    """

    def __init__(self, bronze_path: str = "/data/lake/bronze",
                 silver_path: str = "/data/lake/silver"):
        self.bronze_path = Path(bronze_path)
        self.silver_path = Path(silver_path)
        self.silver_path.mkdir(parents=True, exist_ok=True)
        self.dq = DataQualityEngine()

    def _read_bronze(self, target_date: date) -> pd.DataFrame:
        """Lê todos os arquivos Parquet da camada Bronze para a data."""
        pattern = f"year={target_date.year}/month={target_date.month:02d}/day={target_date.day:02d}"
        bronze_dir = self.bronze_path / pattern

        if not bronze_dir.exists():
            logger.warning(f"Partição Bronze não encontrada: {bronze_dir}")
            return pd.DataFrame()

        dfs = []
        for parquet_file in bronze_dir.rglob("*.parquet"):
            try:
                df_part = pd.read_parquet(parquet_file)
                df_part["_bronze_path"] = str(parquet_file)
                dfs.append(df_part)
            except Exception as e:
                logger.error(f"Erro ao ler {parquet_file}: {e}")

        if not dfs:
            return pd.DataFrame()

        df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Bronze lido: {len(df):,} registros de {len(dfs)} arquivos")
        return df

    def _write_silver(self, df: pd.DataFrame, target_date: date):
        """Escreve DataFrame na camada Silver, particionado por linha."""
        for line in df["production_line"].unique():
            partition_path = (
                self.silver_path /
                f"year={target_date.year}" /
                f"month={target_date.month:02d}" /
                f"day={target_date.day:02d}" /
                f"line={line}"
            )
            partition_path.mkdir(parents=True, exist_ok=True)

            df_line = df[df["production_line"] == line].copy()
            filepath = partition_path / "data.parquet"

            # Garante schema antes de escrever
            table = pa.Table.from_pandas(df_line, preserve_index=False)
            pq.write_table(
                table, filepath,
                compression="snappy",
                write_statistics=True,
                row_group_size=50000,
            )
            logger.info(f"Silver escrito: {len(df_line):,} registros → {filepath}")

    def run(self, target_date: Optional[date] = None) -> dict:
        """
        Executa pipeline para a data especificada (ou ontem se None).
        Retorna métricas de qualidade da execução.
        """
        if target_date is None:
            target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()

        logger.info(f"Pipeline Bronze→Silver iniciado para {target_date}")
        start = datetime.now()

        # 1. Leitura
        df = self._read_bronze(target_date)
        if df.empty:
            logger.warning(f"Nenhum dado Bronze para {target_date}")
            return {"status": "empty", "date": str(target_date)}

        n_raw = len(df)

        # 2. Validação de schema
        df = self.dq.validate_schema(df)

        # 3. Deduplicação
        df = df.drop_duplicates(subset=["event_id"])
        n_after_dedup = len(df)
        n_dupes = n_raw - n_after_dedup

        # 4. Limpeza de valores
        df = self.dq.clean_values(df)

        # 5. Verificação de specs
        df = self.dq.check_specs(df)

        # 6. Detecção de anomalias
        df = self.dq.detect_anomalies(df)

        # 7. Campos adicionais Silver
        df["date"] = df["timestamp"].dt.date
        df["hour"] = df["timestamp"].dt.hour.astype("int8")
        df["_processed_at"] = datetime.now(timezone.utc).isoformat()
        df["_pipeline_version"] = PIPELINE_VERSION
        df["_record_hash"] = df.apply(self.dq.compute_record_hash, axis=1)

        # 8. Escrita
        self._write_silver(df, target_date)

        elapsed = (datetime.now() - start).total_seconds()
        n_anomalies = df["is_anomaly"].sum()
        n_out_of_spec = (~df["is_within_spec"]).sum()
        n_nulls = df["value"].isna().sum()

        metrics = {
            "status": "success",
            "date": str(target_date),
            "n_raw": n_raw,
            "n_processed": len(df),
            "n_duplicates_removed": n_dupes,
            "n_nulls": int(n_nulls),
            "n_anomalies": int(n_anomalies),
            "n_out_of_spec": int(n_out_of_spec),
            "anomaly_rate_pct": round(n_anomalies / max(len(df), 1) * 100, 2),
            "elapsed_seconds": round(elapsed, 1),
        }

        logger.info(f"Pipeline concluído: {metrics}")
        return metrics


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    pipeline = BronzeToSilverPipeline()
    metrics = pipeline.run()
    print(f"\n✅ Resultado: {metrics}")
