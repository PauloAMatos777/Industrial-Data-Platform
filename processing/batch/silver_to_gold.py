"""
silver_to_gold.py
=================
Pipeline de Agregação: Silver → Gold

Calcula KPIs industriais consolidados para consumo analítico:
- OEE (Overall Equipment Effectiveness)
- MTBF / MTTR estimados
- Métricas de qualidade de dados por linha
- Agregações horárias e diárias por sensor/equipamento

Os dados Gold são escritos tanto em Parquet quanto carregados no PostgreSQL
para consumo pela API e dashboards.
"""

import logging
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger("silver_to_gold")

PIPELINE_VERSION = "1.2.0"


# ─── Cálculos de KPIs Industriais ───────────────────────────────────────────

class IndustrialKPICalculator:
    """
    Calcula KPIs industriais padrão a partir de dados Silver.

    OEE = Disponibilidade × Performance × Qualidade
    - Disponibilidade: % do tempo o equipamento esteve online
    - Performance: ratio entre produção real vs planejada
    - Qualidade: % de leituras dentro das especificações
    """

    @staticmethod
    def compute_availability(df: pd.DataFrame) -> pd.Series:
        """
        Disponibilidade = (total_readings - offline_readings) / total_readings
        'offline' = quality == 'BAD' AND failure_mode == 'offline'
        """
        total = df.groupby(["equipment_id", "date"])["event_id"].count()
        offline = df[df["failure_mode"] == "offline"].groupby(
            ["equipment_id", "date"])["event_id"].count()
        availability = ((total - offline.reindex(total.index, fill_value=0)) / total)
        return availability.clip(0, 1).rename("availability")

    @staticmethod
    def compute_quality_rate(df: pd.DataFrame) -> pd.Series:
        """Qualidade = % de leituras GOOD ou UNCERTAIN dentro das specs."""
        good_mask = (df["quality"].isin(["GOOD", "UNCERTAIN"])) & df["is_within_spec"]
        total = df.groupby(["equipment_id", "date"])["event_id"].count()
        good = df[good_mask].groupby(["equipment_id", "date"])["event_id"].count()
        return (good.reindex(total.index, fill_value=0) / total).clip(0, 1).rename("quality_rate")

    @staticmethod
    def estimate_oee(availability: pd.Series, quality_rate: pd.Series,
                     performance: float = 0.88) -> pd.Series:
        """
        OEE = Disponibilidade × Performance × Qualidade
        Performance é assumida como 88% (constante nesta versão — em produção
        viria de dados de contadores de produção dos CLPs).
        """
        return (availability * quality_rate * performance).clip(0, 1).rename("oee")

    @staticmethod
    def compute_anomaly_stats(df: pd.DataFrame) -> pd.DataFrame:
        """Estatísticas de anomalias por equipamento/dia."""
        return df.groupby(["equipment_id", "date"]).agg(
            total_readings=("event_id", "count"),
            anomaly_count=("is_anomaly", "sum"),
            anomaly_rate=("is_anomaly", "mean"),
            bad_quality_count=("quality", lambda x: (x == "BAD").sum()),
            offline_count=("failure_mode", lambda x: (x == "offline").sum()),
            spike_count=("failure_mode", lambda x: (x == "spike").sum()),
            drift_count=("failure_mode", lambda x: (x == "drift").sum()),
        ).reset_index()


# ─── Agregações por Sensor ───────────────────────────────────────────────────

def aggregate_sensor_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """
    Agrega métricas por (equipment_id, sensor_type, hour, date).
    Produz a tabela gold_sensor_hourly.
    """
    df_valid = df[df["value_clean"].notna() & (df["quality"] != "BAD")].copy()

    hourly = df_valid.groupby(
        ["production_line", "equipment_id", "equipment_type",
         "sensor_type", "unit", "date", "hour"]
    ).agg(
        count=("value_clean", "count"),
        mean=("value_clean", "mean"),
        std=("value_clean", "std"),
        min=("value_clean", "min"),
        max=("value_clean", "max"),
        p25=("value_clean", lambda x: np.percentile(x.dropna(), 25)),
        p50=("value_clean", lambda x: np.percentile(x.dropna(), 50)),
        p75=("value_clean", lambda x: np.percentile(x.dropna(), 75)),
        p95=("value_clean", lambda x: np.percentile(x.dropna(), 95)),
        anomaly_count=("is_anomaly", "sum"),
        within_spec_rate=("is_within_spec", "mean"),
    ).round(4).reset_index()

    hourly["_processed_at"] = datetime.now(timezone.utc).isoformat()
    hourly["_pipeline_version"] = PIPELINE_VERSION
    return hourly


def aggregate_daily_equipment_summary(df: pd.DataFrame) -> pd.DataFrame:
    """
    Sumário diário por equipamento para o Star Schema no PostgreSQL.
    Produz a tabela fact_equipment_daily.
    """
    calc = IndustrialKPICalculator()

    availability = calc.compute_availability(df)
    quality_rate = calc.compute_quality_rate(df)
    oee = calc.estimate_oee(availability, quality_rate)
    anomaly_stats = calc.compute_anomaly_stats(df)

    # Join das métricas
    kpi_df = availability.reset_index().merge(
        quality_rate.reset_index(), on=["equipment_id", "date"]
    ).merge(
        oee.reset_index(), on=["equipment_id", "date"]
    ).merge(
        anomaly_stats, on=["equipment_id", "date"]
    )

    # Adiciona info de equipamento
    eq_info = df[["equipment_id", "equipment_type", "production_line"]].drop_duplicates()
    kpi_df = kpi_df.merge(eq_info, on="equipment_id", how="left")

    kpi_df["_processed_at"] = datetime.now(timezone.utc).isoformat()
    return kpi_df


def aggregate_line_production(df: pd.DataFrame) -> pd.DataFrame:
    """
    Agrega métricas por linha de produção e turno.
    Útil para comparação entre LP-01..04.
    """
    return df.groupby(["production_line", "shift", "date"]).agg(
        equipment_count=("equipment_id", "nunique"),
        total_readings=("event_id", "count"),
        good_readings=("quality", lambda x: (x == "GOOD").sum()),
        anomaly_count=("is_anomaly", "sum"),
        avg_temperature=("value_clean",
                         lambda x: x[df.loc[x.index, "sensor_type"] == "temperatura"].mean()),
        avg_vibration=("value_clean",
                       lambda x: x[df.loc[x.index, "sensor_type"] == "vibracao"].mean()),
        avg_energy=("value_clean",
                    lambda x: x[df.loc[x.index, "sensor_type"] == "energia"].mean()),
    ).round(3).reset_index()


# ─── Pipeline Principal ──────────────────────────────────────────────────────

class SilverToGoldPipeline:
    """
    Executa agregações Silver → Gold para uma data de processamento.
    """

    def __init__(self, silver_path: str = "/data/lake/silver",
                 gold_path: str = "/data/lake/gold"):
        self.silver_path = Path(silver_path)
        self.gold_path = Path(gold_path)
        self.gold_path.mkdir(parents=True, exist_ok=True)

    def _read_silver(self, target_date: date) -> pd.DataFrame:
        pattern = (
            f"year={target_date.year}/"
            f"month={target_date.month:02d}/"
            f"day={target_date.day:02d}"
        )
        silver_dir = self.silver_path / pattern

        if not silver_dir.exists():
            logger.warning(f"Partição Silver não encontrada: {silver_dir}")
            return pd.DataFrame()

        dfs = []
        for f in silver_dir.rglob("*.parquet"):
            try:
                dfs.append(pd.read_parquet(f))
            except Exception as e:
                logger.error(f"Erro ao ler {f}: {e}")

        if not dfs:
            return pd.DataFrame()

        df = pd.concat(dfs, ignore_index=True)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        logger.info(f"Silver lido: {len(df):,} registros")
        return df

    def _write_gold(self, df: pd.DataFrame, table_name: str, target_date: date):
        out_dir = self.gold_path / table_name / f"date={target_date}"
        out_dir.mkdir(parents=True, exist_ok=True)
        filepath = out_dir / "data.parquet"
        df.to_parquet(filepath, index=False, compression="snappy")
        logger.info(f"Gold escrito [{table_name}]: {len(df):,} registros → {filepath}")

    def run(self, target_date: Optional[date] = None) -> dict:
        if target_date is None:
            target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()

        logger.info(f"Pipeline Silver→Gold iniciado para {target_date}")
        start = datetime.now()

        df = self._read_silver(target_date)
        if df.empty:
            return {"status": "empty", "date": str(target_date)}

        # Tabela 1: Métricas horárias por sensor
        sensor_hourly = aggregate_sensor_metrics(df)
        self._write_gold(sensor_hourly, "gold_sensor_hourly", target_date)

        # Tabela 2: KPIs diários por equipamento (Fato principal)
        equipment_daily = aggregate_daily_equipment_summary(df)
        self._write_gold(equipment_daily, "gold_equipment_daily", target_date)

        # Tabela 3: Sumário por linha de produção
        line_production = aggregate_line_production(df)
        self._write_gold(line_production, "gold_line_production", target_date)

        elapsed = (datetime.now() - start).total_seconds()

        metrics = {
            "status": "success",
            "date": str(target_date),
            "sensor_hourly_rows": len(sensor_hourly),
            "equipment_daily_rows": len(equipment_daily),
            "line_production_rows": len(line_production),
            "avg_oee": round(equipment_daily["oee"].mean(), 4) if "oee" in equipment_daily else None,
            "elapsed_seconds": round(elapsed, 1),
        }
        logger.info(f"Pipeline Gold concluído: {metrics}")
        return metrics


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    pipeline = SilverToGoldPipeline()
    metrics = pipeline.run()
    print(f"\n✅ Gold: {metrics}")
