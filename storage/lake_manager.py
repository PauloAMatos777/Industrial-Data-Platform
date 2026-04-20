"""
lake_manager.py
===============
Utilitário para gerenciamento do Data Lake.

Funcionalidades:
- Listar partições por camada e data
- Compactar pequenos arquivos Parquet (file compaction)
- Calcular tamanho das camadas
- Expirar dados antigos (retention policy)
- Verificar integridade de partições
"""

import logging
import shutil
from datetime import datetime, timedelta, date
from pathlib import Path
from typing import Optional
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger("lake_manager")

LAYER_RETENTION_DAYS = {
    "bronze": 90,
    "silver": 365,
    "gold":   -1,   # Indefinido
}


class DataLakeManager:
    """Gerencia operações de manutenção do Data Lake."""

    def __init__(self, base_path: str = "/data/lake"):
        self.base_path = Path(base_path)

    def get_layer_path(self, layer: str) -> Path:
        return self.base_path / layer

    # ─── Inventário ────────────────────────────────────────────────────────

    def inventory(self, layer: str) -> dict:
        """Retorna inventário completo de uma camada."""
        layer_path = self.get_layer_path(layer)
        if not layer_path.exists():
            return {"layer": layer, "exists": False}

        files = list(layer_path.rglob("*.parquet"))
        total_size_mb = sum(f.stat().st_size for f in files) / (1024 ** 2)

        # Conta partições únicas (ano/mês/dia)
        partitions = set()
        for f in files:
            parts = f.parts
            date_parts = [p for p in parts if p.startswith(("year=", "month=", "day="))]
            if date_parts:
                partitions.add("/".join(date_parts))

        return {
            "layer": layer,
            "exists": True,
            "file_count": len(files),
            "total_size_mb": round(total_size_mb, 2),
            "partition_count": len(partitions),
            "path": str(layer_path),
        }

    def full_inventory(self) -> dict:
        """Inventário de todas as camadas."""
        return {
            layer: self.inventory(layer)
            for layer in ["bronze", "silver", "gold"]
        }

    # ─── Compactação ───────────────────────────────────────────────────────

    def compact_partition(self, layer: str, partition_path: Path,
                          min_files: int = 5) -> int:
        """
        Compacta múltiplos arquivos Parquet pequenos em um único arquivo.
        Reduz overhead de leitura em queries analíticas.

        Retorna número de arquivos compactados.
        """
        parquet_files = list(partition_path.rglob("*.parquet"))
        if len(parquet_files) < min_files:
            return 0

        logger.info(f"Compactando {len(parquet_files)} arquivos em {partition_path}")

        # Lê todos os arquivos
        dfs = []
        for f in parquet_files:
            try:
                dfs.append(pd.read_parquet(f))
            except Exception as e:
                logger.warning(f"Erro ao ler {f}: {e}")

        if not dfs:
            return 0

        merged = pd.concat(dfs, ignore_index=True)
        output_path = partition_path / "data_compacted.parquet"

        table = pa.Table.from_pandas(merged, preserve_index=False)
        pq.write_table(table, output_path, compression="snappy",
                       row_group_size=100000)

        # Remove arquivos originais
        for f in parquet_files:
            f.unlink()

        logger.info(f"Compactação: {len(parquet_files)} → 1 arquivo | "
                    f"{len(merged):,} registros")
        return len(parquet_files)

    def compact_layer(self, layer: str, min_files_per_partition: int = 5) -> dict:
        """Compacta todas as partições de uma camada."""
        layer_path = self.get_layer_path(layer)
        total_compacted = 0
        partitions_processed = 0

        # Encontra partições folha (contêm arquivos diretamente)
        for partition_dir in layer_path.rglob("*/"):
            files = list(partition_dir.glob("*.parquet"))
            if len(files) >= min_files_per_partition:
                compacted = self.compact_partition(layer, partition_dir, min_files_per_partition)
                total_compacted += compacted
                if compacted > 0:
                    partitions_processed += 1

        return {
            "layer": layer,
            "files_compacted": total_compacted,
            "partitions_processed": partitions_processed,
        }

    # ─── Retenção ─────────────────────────────────────────────────────────

    def apply_retention_policy(self, dry_run: bool = True) -> dict:
        """
        Remove partições mais antigas que a política de retenção.
        dry_run=True apenas lista o que seria removido.
        """
        removed = []
        total_freed_mb = 0

        for layer, retention_days in LAYER_RETENTION_DAYS.items():
            if retention_days < 0:
                continue  # Retenção indefinida

            cutoff_date = datetime.now().date() - timedelta(days=retention_days)
            layer_path = self.get_layer_path(layer)

            if not layer_path.exists():
                continue

            for year_dir in layer_path.iterdir():
                if not year_dir.name.startswith("year="):
                    continue
                year = int(year_dir.name.split("=")[1])

                for month_dir in year_dir.iterdir():
                    if not month_dir.name.startswith("month="):
                        continue
                    month = int(month_dir.name.split("=")[1])

                    for day_dir in month_dir.iterdir():
                        if not day_dir.name.startswith("day="):
                            continue
                        day = int(day_dir.name.split("=")[1])

                        try:
                            partition_date = date(year, month, day)
                        except ValueError:
                            continue

                        if partition_date < cutoff_date:
                            size_mb = sum(
                                f.stat().st_size for f in day_dir.rglob("*")
                                if f.is_file()
                            ) / (1024 ** 2)

                            removed.append({
                                "layer": layer,
                                "path": str(day_dir),
                                "date": str(partition_date),
                                "size_mb": round(size_mb, 2),
                            })
                            total_freed_mb += size_mb

                            if not dry_run:
                                shutil.rmtree(day_dir)
                                logger.info(f"Removido: {day_dir} ({size_mb:.1f} MB)")

        action = "dry_run" if dry_run else "executed"
        logger.info(f"Retenção [{action}]: {len(removed)} partições | "
                    f"{total_freed_mb:.1f} MB a liberar")

        return {
            "action": action,
            "partitions_to_remove": len(removed),
            "total_freed_mb": round(total_freed_mb, 2),
            "details": removed[:20],  # Primeiros 20 para não poluir o log
        }

    # ─── Relatório Geral ───────────────────────────────────────────────────

    def health_report(self) -> dict:
        """Gera relatório de saúde e tamanho do Data Lake."""
        inv = self.full_inventory()
        total_mb = sum(
            v.get("total_size_mb", 0) for v in inv.values() if isinstance(v, dict)
        )
        return {
            "generated_at": datetime.now().isoformat(),
            "total_size_mb": round(total_mb, 2),
            "total_size_gb": round(total_mb / 1024, 3),
            "layers": inv,
        }


if __name__ == "__main__":
    import json
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    manager = DataLakeManager()
    report = manager.health_report()
    print(json.dumps(report, indent=2))
