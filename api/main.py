"""
main.py — FastAPI Industrial Data API
======================================
API de serving para dados industriais.
Expõe métricas, status de equipamentos e dados históricos
processados pela plataforma.

Endpoints principais:
  GET /api/v1/equipment              → Lista equipamentos
  GET /api/v1/equipment/{id}/status  → Status atual
  GET /api/v1/metrics/oee            → OEE por linha/período
  GET /api/v1/metrics/alerts         → Alertas ativos
  GET /api/v1/metrics/sensor         → Série temporal de sensor
  GET /api/v1/health                 → Health check da pipeline
"""

import os
import logging
from datetime import date, datetime, timedelta
from typing import Optional, Literal

from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import pandas as pd
import numpy as np
from pathlib import Path
import pyarrow.parquet as pq
import pyarrow as pa

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api")

# ─── App Setup ───────────────────────────────────────────────────────────────

app = FastAPI(
    title="Industrial Data Platform API",
    description="""
    API de dados para plataforma de monitoramento industrial.

    Fornece acesso a:
    - **Métricas de equipamentos** (OEE, disponibilidade, qualidade)
    - **Dados de sensores** (temperatura, vibração, pressão, energia)
    - **Alertas e anomalias** detectadas pela pipeline
    - **Status da pipeline** de dados (data freshness, SLAs)
    """,
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

GOLD_PATH = Path(os.getenv("GOLD_PATH", "/data/lake/gold"))
SILVER_PATH = Path(os.getenv("SILVER_PATH", "/data/lake/silver"))


# ─── Modelos de Resposta ──────────────────────────────────────────────────────

class EquipmentStatus(BaseModel):
    equipment_id: str
    equipment_type: str
    production_line: str
    status: str
    oee_today: Optional[float] = None
    availability_today: Optional[float] = None
    anomaly_count_today: int = 0
    last_reading_at: Optional[str] = None
    alert_level: Literal["OK", "WARNING", "CRITICAL", "UNKNOWN"] = "UNKNOWN"


class OEESummary(BaseModel):
    production_line: str
    period_start: date
    period_end: date
    avg_oee_pct: float
    avg_availability_pct: float
    avg_quality_rate_pct: float
    total_anomalies: int
    total_offline_events: int


class SensorDataPoint(BaseModel):
    timestamp: str
    value: Optional[float]
    value_clean: Optional[float]
    quality: str
    is_anomaly: bool
    anomaly_score: Optional[float]


class Alert(BaseModel):
    equipment_id: str
    equipment_type: str
    production_line: str
    sensor_type: str
    alert_level: str
    current_value: Optional[float]
    threshold_warning: float
    threshold_critical: float
    detected_at: str
    anomaly_count: int


class PipelineHealth(BaseModel):
    status: str
    bronze_last_updated: Optional[str]
    silver_last_updated: Optional[str]
    gold_last_updated: Optional[str]
    data_freshness_hours: Optional[float]
    total_equipment: int
    active_alerts: int


# ─── Helpers de Leitura ───────────────────────────────────────────────────────

def read_gold_table(table_name: str, days_back: int = 1) -> pd.DataFrame:
    """Lê tabela Gold para os últimos N dias."""
    dfs = []
    for i in range(days_back):
        d = (datetime.now() - timedelta(days=i)).date()
        path = GOLD_PATH / table_name / f"date={d}" / "data.parquet"
        if path.exists():
            try:
                dfs.append(pd.read_parquet(path))
            except Exception as e:
                logger.warning(f"Erro ao ler {path}: {e}")
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def read_silver_sensor(equipment_id: str, sensor_type: str,
                       start: date, end: date) -> pd.DataFrame:
    """Lê série temporal de sensor da camada Silver."""
    dfs = []
    current = start
    while current <= end:
        for line in ["LP-01", "LP-02", "LP-03", "LP-04"]:
            path = (SILVER_PATH /
                    f"year={current.year}" /
                    f"month={current.month:02d}" /
                    f"day={current.day:02d}" /
                    f"line={line}" / "data.parquet")
            if path.exists():
                try:
                    df = pd.read_parquet(path)
                    filtered = df[
                        (df["equipment_id"] == equipment_id) &
                        (df["sensor_type"] == sensor_type)
                    ]
                    dfs.append(filtered)
                except Exception:
                    pass
        current += timedelta(days=1)
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.get("/api/v1/health", response_model=PipelineHealth, tags=["Monitoramento"])
async def health_check():
    """Verifica saúde da pipeline e freshness dos dados."""
    df_daily = read_gold_table("gold_equipment_daily", days_back=1)

    if df_daily.empty:
        return PipelineHealth(
            status="degraded",
            total_equipment=0,
            active_alerts=0,
            data_freshness_hours=None,
        )

    processed_at = pd.to_datetime(df_daily["_processed_at"].max())
    freshness_h = (datetime.now() - processed_at.replace(tzinfo=None)).total_seconds() / 3600

    status = "healthy"
    if freshness_h > 26:
        status = "stale"
    elif freshness_h > 2:
        status = "delayed"

    return PipelineHealth(
        status=status,
        gold_last_updated=processed_at.isoformat(),
        data_freshness_hours=round(freshness_h, 2),
        total_equipment=df_daily["equipment_id"].nunique() if "equipment_id" in df_daily else 0,
        active_alerts=0,  # Calculado via vw_sensor_alerts_today no PostgreSQL
    )


@app.get("/api/v1/equipment", tags=["Equipamentos"])
async def list_equipment(
    production_line: Optional[str] = Query(None, description="Filtrar por linha (LP-01..LP-04)"),
    equipment_type: Optional[str] = Query(None, description="Filtrar por tipo"),
):
    """Lista todos os equipamentos com status resumido do dia."""
    df = read_gold_table("gold_equipment_daily", days_back=1)
    if df.empty:
        return {"equipment": [], "total": 0}

    if production_line:
        df = df[df["production_line"] == production_line]
    if equipment_type:
        df = df[df["equipment_type"] == equipment_type]

    result = []
    for _, row in df.iterrows():
        oee = row.get("oee", None)
        alert = "OK"
        if row.get("anomaly_rate", 0) > 0.1:
            alert = "WARNING"
        if row.get("anomaly_rate", 0) > 0.25:
            alert = "CRITICAL"

        result.append(EquipmentStatus(
            equipment_id=row["equipment_id"],
            equipment_type=row.get("equipment_type", "UNKNOWN"),
            production_line=row.get("production_line", "UNKNOWN"),
            status="running" if row.get("availability", 0) > 0.1 else "stopped",
            oee_today=round(float(oee), 4) if oee is not None else None,
            availability_today=round(float(row.get("availability", 0)), 4),
            anomaly_count_today=int(row.get("anomaly_count", 0)),
            alert_level=alert,
        ))

    return {
        "equipment": [e.model_dump() for e in result],
        "total": len(result),
        "generated_at": datetime.now().isoformat(),
    }


@app.get("/api/v1/metrics/oee", tags=["Métricas"])
async def get_oee(
    production_line: Optional[str] = Query(None),
    days: int = Query(7, ge=1, le=90, description="Período em dias"),
):
    """Retorna métricas de OEE agregadas por linha de produção."""
    df = read_gold_table("gold_equipment_daily", days_back=days)

    if df.empty:
        raise HTTPException(status_code=404, detail="Dados OEE não disponíveis")

    if production_line:
        df = df[df["production_line"] == production_line]
    if df.empty:
        raise HTTPException(status_code=404, detail=f"Linha {production_line} não encontrada")

    result = df.groupby("production_line").agg(
        avg_oee=("oee", "mean"),
        avg_availability=("availability", "mean"),
        avg_quality_rate=("quality_rate", "mean"),
        total_anomalies=("anomaly_count", "sum"),
        total_offline=("offline_count", "sum"),
    ).reset_index()

    return {
        "period_days": days,
        "data": [
            {
                "production_line": row["production_line"],
                "avg_oee_pct": round(row["avg_oee"] * 100, 2),
                "avg_availability_pct": round(row["avg_availability"] * 100, 2),
                "avg_quality_rate_pct": round(row["avg_quality_rate"] * 100, 2),
                "total_anomalies": int(row["total_anomalies"]),
                "total_offline_events": int(row["total_offline"]),
            }
            for _, row in result.iterrows()
        ],
        "generated_at": datetime.now().isoformat(),
    }


@app.get("/api/v1/metrics/sensor/{equipment_id}", tags=["Métricas"])
async def get_sensor_history(
    equipment_id: str,
    sensor_type: str = Query(..., description="Tipo: temperatura|vibracao|pressao|energia|fluxo"),
    start_date: date = Query(default_factory=lambda: (datetime.now() - timedelta(days=1)).date()),
    end_date: date = Query(default_factory=lambda: datetime.now().date()),
    limit: int = Query(1000, ge=1, le=10000),
):
    """Retorna série temporal de sensor para um equipamento."""
    df = read_silver_sensor(equipment_id, sensor_type, start_date, end_date)

    if df.empty:
        raise HTTPException(
            status_code=404,
            detail=f"Dados não encontrados para {equipment_id}/{sensor_type}"
        )

    df = df.sort_values("timestamp").head(limit)

    return {
        "equipment_id": equipment_id,
        "sensor_type": sensor_type,
        "start_date": str(start_date),
        "end_date": str(end_date),
        "count": len(df),
        "data": [
            SensorDataPoint(
                timestamp=str(row.get("timestamp", "")),
                value=row.get("value"),
                value_clean=row.get("value_clean"),
                quality=str(row.get("quality", "UNKNOWN")),
                is_anomaly=bool(row.get("is_anomaly", False)),
                anomaly_score=row.get("anomaly_score"),
            ).model_dump()
            for _, row in df.iterrows()
        ],
        "generated_at": datetime.now().isoformat(),
    }


@app.get("/api/v1/metrics/production-line-summary", tags=["Métricas"])
async def get_production_summary(days: int = Query(7, ge=1, le=30)):
    """Sumário executivo por linha de produção para os últimos N dias."""
    df = read_gold_table("gold_line_production", days_back=days)

    if df.empty:
        raise HTTPException(status_code=404, detail="Dados de produção não disponíveis")

    summary = df.groupby("production_line").agg(
        total_readings=("total_readings", "sum"),
        total_anomalies=("anomaly_count", "sum"),
        avg_equipment_count=("equipment_count", "mean"),
        avg_temp=("avg_temperature", "mean"),
        avg_vibration=("avg_vibration", "mean"),
        avg_energy=("avg_energy", "mean"),
    ).round(3).reset_index()

    return {
        "period_days": days,
        "lines": summary.to_dict(orient="records"),
        "generated_at": datetime.now().isoformat(),
    }


# ─── Startup ──────────────────────────────────────────────────────────────────

@app.on_event("startup")
async def startup_event():
    logger.info("Industrial Data API iniciada")
    logger.info(f"Gold path: {GOLD_PATH}")
    logger.info(f"Silver path: {SILVER_PATH}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
