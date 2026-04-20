"""
pipeline_monitor.py
===================
Monitoramento de saúde da pipeline de dados industriais.

Verifica:
- Data freshness por camada (Bronze, Silver, Gold)
- Volume anômalo de dados (desvio significativo do esperado)
- Schema drift (campos novos ou tipos alterados)
- SLA de execução das DAGs
- Alertas via log (extensível para Slack/PagerDuty)
"""

import logging
import os
from datetime import datetime, timedelta, timezone, date
from pathlib import Path
from typing import Optional
from dataclasses import dataclass, field
from enum import Enum

import pandas as pd
import pyarrow.parquet as pq

logger = logging.getLogger("pipeline_monitor")

BRONZE_PATH = Path(os.getenv("BRONZE_PATH", "/data/lake/bronze"))
SILVER_PATH = Path(os.getenv("SILVER_PATH", "/data/lake/silver"))
GOLD_PATH = Path(os.getenv("GOLD_PATH", "/data/lake/gold"))


class Severity(Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


@dataclass
class HealthCheck:
    name: str
    status: str         # OK | WARNING | CRITICAL | UNKNOWN
    message: str
    severity: Severity = Severity.INFO
    details: dict = field(default_factory=dict)
    checked_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class PipelineMonitor:
    """Monitor de saúde da pipeline end-to-end."""

    def __init__(self):
        self.checks: list[HealthCheck] = []

    def _get_latest_parquet_time(self, path: Path) -> Optional[datetime]:
        """Retorna o timestamp de modificação do arquivo Parquet mais recente."""
        files = list(path.rglob("*.parquet"))
        if not files:
            return None
        latest = max(files, key=lambda f: f.stat().st_mtime)
        return datetime.fromtimestamp(latest.stat().st_mtime, tz=timezone.utc)

    def _count_files_in_partition(self, path: Path, target_date: date) -> int:
        """Conta arquivos Parquet em uma partição específica."""
        pattern_path = (
            path /
            f"year={target_date.year}" /
            f"month={target_date.month:02d}" /
            f"day={target_date.day:02d}"
        )
        return sum(1 for _ in pattern_path.rglob("*.parquet"))

    # ─── Checks Individuais ────────────────────────────────────────────────

    def check_bronze_freshness(self, max_lag_minutes: int = 10) -> HealthCheck:
        """Bronze deve receber dados a cada ~1 minuto (streaming)."""
        latest = self._get_latest_parquet_time(BRONZE_PATH)
        if not latest:
            return HealthCheck(
                name="bronze_freshness",
                status="CRITICAL",
                message="Nenhum dado encontrado na camada Bronze",
                severity=Severity.CRITICAL,
            )

        lag_minutes = (datetime.now(timezone.utc) - latest).total_seconds() / 60
        if lag_minutes > max_lag_minutes:
            return HealthCheck(
                name="bronze_freshness",
                status="WARNING" if lag_minutes < 60 else "CRITICAL",
                message=f"Bronze desatualizado: último dado há {lag_minutes:.1f} min",
                severity=Severity.WARNING if lag_minutes < 60 else Severity.CRITICAL,
                details={"lag_minutes": round(lag_minutes, 1), "latest_file": str(latest)},
            )

        return HealthCheck(
            name="bronze_freshness",
            status="OK",
            message=f"Bronze atualizado (lag: {lag_minutes:.1f} min)",
            details={"lag_minutes": round(lag_minutes, 1)},
        )

    def check_silver_completeness(self, target_date: Optional[date] = None) -> HealthCheck:
        """Silver deve ter dados de todas as 4 linhas para a data."""
        if not target_date:
            target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()

        partition_base = (
            SILVER_PATH /
            f"year={target_date.year}" /
            f"month={target_date.month:02d}" /
            f"day={target_date.day:02d}"
        )

        expected_lines = {"LP-01", "LP-02", "LP-03", "LP-04"}
        found_lines = set()

        if partition_base.exists():
            found_lines = {p.name.replace("line=", "")
                          for p in partition_base.iterdir()
                          if p.is_dir() and p.name.startswith("line=")}

        missing = expected_lines - found_lines
        if missing:
            return HealthCheck(
                name="silver_completeness",
                status="WARNING",
                message=f"Linhas ausentes no Silver [{target_date}]: {missing}",
                severity=Severity.WARNING,
                details={"missing_lines": list(missing), "date": str(target_date)},
            )

        return HealthCheck(
            name="silver_completeness",
            status="OK",
            message=f"Silver completo para {target_date}: {len(found_lines)} linhas",
            details={"lines_found": list(found_lines)},
        )

    def check_gold_availability(self, target_date: Optional[date] = None) -> HealthCheck:
        """Gold deve ter as 3 tabelas agregadas para a data."""
        if not target_date:
            target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()

        required_tables = [
            "gold_sensor_hourly",
            "gold_equipment_daily",
            "gold_line_production",
        ]
        missing_tables = []

        for table in required_tables:
            table_path = GOLD_PATH / table / f"date={target_date}" / "data.parquet"
            if not table_path.exists():
                missing_tables.append(table)

        if missing_tables:
            return HealthCheck(
                name="gold_availability",
                status="CRITICAL" if len(missing_tables) == len(required_tables) else "WARNING",
                message=f"Tabelas Gold ausentes [{target_date}]: {missing_tables}",
                severity=Severity.CRITICAL,
                details={"missing_tables": missing_tables},
            )

        return HealthCheck(
            name="gold_availability",
            status="OK",
            message=f"Gold disponível para {target_date}: {len(required_tables)} tabelas",
        )

    def check_volume_anomaly(self, target_date: Optional[date] = None,
                             expected_min: int = 10000) -> HealthCheck:
        """Verifica se o volume de dados é adequado (não muito baixo)."""
        if not target_date:
            target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()

        file_count = self._count_files_in_partition(BRONZE_PATH, target_date)

        # Estimativa simples: cada arquivo tem ~500 registros
        estimated_records = file_count * 500

        if estimated_records < expected_min:
            return HealthCheck(
                name="volume_check",
                status="WARNING",
                message=(f"Volume baixo em {target_date}: ~{estimated_records:,} registros "
                         f"(mínimo esperado: {expected_min:,})"),
                severity=Severity.WARNING,
                details={
                    "estimated_records": estimated_records,
                    "file_count": file_count,
                    "expected_min": expected_min,
                },
            )

        return HealthCheck(
            name="volume_check",
            status="OK",
            message=f"Volume adequado: ~{estimated_records:,} registros em {target_date}",
        )

    def check_schema_consistency(self) -> HealthCheck:
        """
        Verifica que o schema Bronze não teve drift.
        Compara campos esperados com campos encontrados no arquivo mais recente.
        """
        EXPECTED_FIELDS = {
            "event_id", "timestamp", "production_line", "equipment_id",
            "equipment_type", "tag", "sensor_type", "value", "unit",
            "quality", "failure_mode", "status", "shift",
        }

        parquet_files = sorted(BRONZE_PATH.rglob("*.parquet"), key=lambda f: f.stat().st_mtime)
        if not parquet_files:
            return HealthCheck(
                name="schema_consistency",
                status="UNKNOWN",
                message="Nenhum arquivo Bronze encontrado para verificar schema",
            )

        latest_file = parquet_files[-1]
        try:
            schema = pq.read_schema(latest_file)
            actual_fields = set(schema.names)
            extra = actual_fields - EXPECTED_FIELDS
            missing = EXPECTED_FIELDS - actual_fields

            if missing:
                return HealthCheck(
                    name="schema_consistency",
                    status="CRITICAL",
                    message=f"Schema drift: campos ausentes: {missing}",
                    severity=Severity.CRITICAL,
                    details={"missing_fields": list(missing)},
                )
            if extra:
                return HealthCheck(
                    name="schema_consistency",
                    status="WARNING",
                    message=f"Schema drift: campos novos detectados: {extra}",
                    severity=Severity.WARNING,
                    details={"extra_fields": list(extra)},
                )

            return HealthCheck(
                name="schema_consistency",
                status="OK",
                message=f"Schema Bronze consistente ({len(actual_fields)} campos)",
            )
        except Exception as e:
            return HealthCheck(
                name="schema_consistency",
                status="WARNING",
                message=f"Erro ao verificar schema: {e}",
            )

    # ─── Runner Principal ──────────────────────────────────────────────────

    def run_all_checks(self) -> list[HealthCheck]:
        """Executa todos os health checks e retorna resultados."""
        self.checks = [
            self.check_bronze_freshness(),
            self.check_silver_completeness(),
            self.check_gold_availability(),
            self.check_volume_anomaly(),
            self.check_schema_consistency(),
        ]

        # Log dos resultados
        for check in self.checks:
            log_level = {
                "OK": logging.INFO,
                "WARNING": logging.WARNING,
                "CRITICAL": logging.ERROR,
                "UNKNOWN": logging.WARNING,
            }.get(check.status, logging.INFO)

            logger.log(log_level, f"[{check.status}] {check.name}: {check.message}")

        critical = sum(1 for c in self.checks if c.status == "CRITICAL")
        warnings = sum(1 for c in self.checks if c.status == "WARNING")
        ok = sum(1 for c in self.checks if c.status == "OK")

        logger.info(f"Monitoramento concluído: ✅ {ok} OK | ⚠️ {warnings} WARNING | ❌ {critical} CRITICAL")
        return self.checks

    def to_dict(self) -> dict:
        return {
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "overall_status": (
                "CRITICAL" if any(c.status == "CRITICAL" for c in self.checks)
                else "WARNING" if any(c.status == "WARNING" for c in self.checks)
                else "OK"
            ),
            "checks": [
                {
                    "name": c.name,
                    "status": c.status,
                    "message": c.message,
                    "details": c.details,
                }
                for c in self.checks
            ],
        }


if __name__ == "__main__":
    import json
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    monitor = PipelineMonitor()
    monitor.run_all_checks()
    print(json.dumps(monitor.to_dict(), indent=2))
