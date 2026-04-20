"""
stream_consumer.py
==================
Consome mensagens Kafka e persiste na camada Bronze do Data Lake.

Responsabilidades:
- Consumir tópico de sensores brutos
- Serializar em Parquet particionado por data/linha
- Registrar metadados de ingestão (lineage)
- Checkpoint de offset para tolerância a falhas
"""

import json
import logging
import os
import io
from datetime import datetime, timezone
from pathlib import Path
from collections import defaultdict
from typing import Optional

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, KafkaException

logger = logging.getLogger("stream_consumer")

# ─── Schema Arrow da Camada Bronze ──────────────────────────────────────────

BRONZE_SCHEMA = pa.schema([
    pa.field("event_id",        pa.string()),
    pa.field("timestamp",       pa.string()),
    pa.field("production_line", pa.string()),
    pa.field("equipment_id",    pa.string()),
    pa.field("equipment_type",  pa.string()),
    pa.field("tag",             pa.string()),
    pa.field("sensor_type",     pa.string()),
    pa.field("value",           pa.float64()),
    pa.field("unit",            pa.string()),
    pa.field("quality",         pa.string()),
    pa.field("failure_mode",    pa.string()),
    pa.field("status",          pa.string()),
    pa.field("shift",           pa.string()),
    pa.field("raw_bytes",       pa.string()),
    # Metadados de ingestão (lineage)
    pa.field("_ingested_at",    pa.string()),
    pa.field("_kafka_offset",   pa.int64()),
    pa.field("_kafka_partition",pa.int32()),
    pa.field("_source",         pa.string()),
])


class BronzeWriter:
    """
    Escreve batches em Parquet particionado na camada Bronze.

    Particionamento: ano/mês/dia/linha_producao
    Ex: bronze/year=2024/month=01/day=15/line=LP-01/data.parquet
    """

    def __init__(self, base_path: str = "/data/lake/bronze"):
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)
        self._buffer: dict[str, list[dict]] = defaultdict(list)
        self._flush_threshold = 1000  # registros antes do flush
        self._total_written = 0

    def _partition_key(self, record: dict) -> str:
        """Deriva chave de particionamento do timestamp."""
        try:
            ts = datetime.fromisoformat(record["timestamp"])
        except Exception:
            ts = datetime.now(timezone.utc)
        line = record.get("production_line", "UNKNOWN")
        return f"year={ts.year}/month={ts.month:02d}/day={ts.day:02d}/line={line}"

    def add(self, record: dict):
        key = self._partition_key(record)
        self._buffer[key].append(record)
        if sum(len(v) for v in self._buffer.values()) >= self._flush_threshold:
            self.flush()

    def flush(self):
        """Persiste buffer em Parquet."""
        total = 0
        for partition_key, records in self._buffer.items():
            if not records:
                continue
            partition_path = self.base_path / partition_key
            partition_path.mkdir(parents=True, exist_ok=True)

            # Usa timestamp no nome para permitir múltiplos arquivos por partição
            filename = f"data_{datetime.now().strftime('%H%M%S_%f')}.parquet"
            filepath = partition_path / filename

            table = pa.Table.from_pylist(records, schema=BRONZE_SCHEMA)
            pq.write_table(
                table, filepath,
                compression="snappy",
                write_statistics=True,
            )
            total += len(records)
            logger.debug(f"Bronze flush: {len(records)} registros → {filepath}")

        self._total_written += total
        self._buffer.clear()
        if total > 0:
            logger.info(f"Bronze: {total} registros escritos | total={self._total_written:,}")


class StreamConsumer:
    """
    Consumidor Kafka com escrita na camada Bronze.
    Suporta at-least-once delivery com checkpointing manual de offsets.
    """

    CONSUMER_CONFIG = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": "industrial-bronze-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,    # Commit manual após flush bem-sucedido
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 45000,
    }

    def __init__(self, topic: str = "industrial.sensors.raw",
                 bronze_path: str = "/data/lake/bronze"):
        self.topic = topic
        self.consumer = Consumer(self.CONSUMER_CONFIG)
        self.writer = BronzeWriter(bronze_path)
        self._running = False

    def _enrich_for_bronze(self, msg, record: dict) -> dict:
        """Adiciona metadados de ingestão ao registro."""
        record["_ingested_at"] = datetime.now(timezone.utc).isoformat()
        record["_kafka_offset"] = msg.offset()
        record["_kafka_partition"] = msg.partition()
        record["_source"] = "kafka:industrial.sensors.raw"

        # Garante que value seja float ou None (schema enforcement mínimo no bronze)
        if record.get("value") is not None:
            try:
                record["value"] = float(record["value"])
            except (TypeError, ValueError):
                record["value"] = None
                record["quality"] = "BAD"

        return record

    def run(self, poll_timeout: float = 1.0, flush_interval_seconds: int = 30):
        """Loop principal de consumo."""
        self.consumer.subscribe([self.topic])
        self._running = True
        last_flush = datetime.now()

        logger.info(f"Consumer iniciado | topic={self.topic} | "
                    f"group={self.CONSUMER_CONFIG['group.id']}")
        try:
            while self._running:
                msg = self.consumer.poll(timeout=poll_timeout)

                if msg is None:
                    pass  # Sem mensagens no momento
                elif msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Fim da partição {msg.partition()}")
                    else:
                        raise KafkaException(msg.error())
                else:
                    try:
                        record = json.loads(msg.value().decode("utf-8"))
                        enriched = self._enrich_for_bronze(msg, record)
                        self.writer.add(enriched)
                    except (json.JSONDecodeError, UnicodeDecodeError) as e:
                        logger.warning(f"Mensagem inválida offset={msg.offset()}: {e}")

                # Flush e commit periódico
                elapsed = (datetime.now() - last_flush).total_seconds()
                if elapsed >= flush_interval_seconds:
                    self.writer.flush()
                    self.consumer.commit(asynchronous=False)
                    last_flush = datetime.now()

        except KeyboardInterrupt:
            logger.info("Consumer interrompido")
        finally:
            self.writer.flush()
            self.consumer.commit(asynchronous=False)
            self.consumer.close()
            logger.info(f"Consumer encerrado | total escrito: {self.writer._total_written:,}")

    def stop(self):
        self._running = False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    consumer = StreamConsumer()
    consumer.run()
