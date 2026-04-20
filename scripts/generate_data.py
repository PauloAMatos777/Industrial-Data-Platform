#!/usr/bin/env python3
"""
generate_data.py
================
Gera dados históricos para o Data Lake (Bronze e Silver).
Útil para popular o ambiente e demonstrar capacidades analíticas.

Uso:
  python scripts/generate_data.py --days 30 --interval 5
  python scripts/generate_data.py --days 7  --interval 60  # Mais rápido, menos granular
"""

import sys
import os
import logging
import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Adiciona paths dos módulos
sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.plc_simulator import PLCSimulator
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from collections import defaultdict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("generate_data")


def generate_historical_data(days: int = 7, interval_seconds: int = 5,
                              output_path: str = "./data/lake/bronze"):
    """
    Gera N dias de dados históricos e salva na camada Bronze.

    Args:
        days: Número de dias para gerar (retroativo a partir de hoje)
        interval_seconds: Intervalo entre leituras (menor = mais granular)
        output_path: Caminho da camada Bronze
    """
    sim = PLCSimulator(seed=2024)
    base_path = Path(output_path)

    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=days)

    logger.info(f"Gerando dados: {start.date()} → {end.date()}")
    logger.info(f"Intervalo: {interval_seconds}s | Equipamentos: {len(sim.equipments)}")

    estimated_records = int((end - start).total_seconds() / interval_seconds) * len(sim.equipments) * 4
    logger.info(f"Estimativa: ~{estimated_records/1_000_000:.1f}M registros")

    # Buffer por partição
    buffers: dict[str, list[dict]] = defaultdict(list)
    total_written = 0
    batch_num = 0

    for batch in sim.generate_historical(start, end, interval_seconds=interval_seconds):
        for reading in batch:
            record = reading.to_dict()
            # Metadados Bronze
            record["_ingested_at"] = datetime.now(timezone.utc).isoformat()
            record["_kafka_offset"] = batch_num
            record["_kafka_partition"] = 0
            record["_source"] = "historical-generator"

            ts_str = record.get("timestamp", "")
            try:
                ts = datetime.fromisoformat(ts_str)
            except Exception:
                ts = datetime.now(timezone.utc)

            line = record.get("production_line", "UNKNOWN")
            key = f"{ts.year}/{ts.month:02d}/{ts.day:02d}/{line}"
            buffers[key].append(record)

        batch_num += 1

        # Flush a cada 5000 batches ou quando buffer fica grande
        total_buffered = sum(len(v) for v in buffers.values())
        if total_buffered >= 50000:
            total_written += _flush_buffers(buffers, base_path)
            buffers.clear()

        if batch_num % 500 == 0:
            pct = (batch_num / (int((end - start).total_seconds() / interval_seconds))) * 100
            logger.info(f"Progresso: {pct:.1f}% | Escrito: {total_written:,} registros")

    # Flush final
    total_written += _flush_buffers(buffers, base_path)
    logger.info(f"✅ Geração concluída: {total_written:,} registros em {days} dias")
    return total_written


def _flush_buffers(buffers: dict, base_path: Path) -> int:
    """Persiste buffers em Parquet."""
    total = 0
    for key, records in buffers.items():
        if not records:
            continue
        parts = key.split("/")
        year, month, day, line = parts[0], parts[1], parts[2], parts[3]
        partition_path = (
            base_path /
            f"year={year}" / f"month={month}" / f"day={day}" / f"line={line}"
        )
        partition_path.mkdir(parents=True, exist_ok=True)

        ts_suffix = datetime.now().strftime("%H%M%S_%f")
        filepath = partition_path / f"data_{ts_suffix}.parquet"

        df = pd.DataFrame(records)
        # Converte value para float
        df["value"] = pd.to_numeric(df["value"], errors="coerce")

        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, filepath, compression="snappy")
        total += len(records)

    return total


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Industrial Historical Data Generator")
    parser.add_argument("--days", type=int, default=7,
                        help="Número de dias para gerar (padrão: 7)")
    parser.add_argument("--interval", type=int, default=5,
                        help="Intervalo entre leituras em segundos (padrão: 5)")
    parser.add_argument("--output", type=str, default="./data/lake/bronze",
                        help="Caminho da camada Bronze")
    args = parser.parse_args()

    n = generate_historical_data(
        days=args.days,
        interval_seconds=args.interval,
        output_path=args.output,
    )
    print(f"\n🏭 {n:,} registros gerados com sucesso!")
    print(f"📁 Bronze: {args.output}")
    print("\nPróximo passo: execute o pipeline batch para processar Silver e Gold:")
    print("  python processing/batch/bronze_to_silver.py")
    print("  python processing/batch/silver_to_gold.py")
