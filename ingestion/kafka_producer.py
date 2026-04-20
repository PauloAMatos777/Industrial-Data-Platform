"""
kafka_producer.py
=================
Produtor Kafka para dados de sensores industriais.
Serializa leituras do simulador PLC em JSON e publica no tópico configurado.

Features:
- Batching para throughput otimizado
- Particionamento por linha de produção
- Dead letter queue para mensagens com falha
- Métricas de produção expostas
"""

import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional
from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from plc_simulator import PLCSimulator, SensorReading

logger = logging.getLogger("kafka_producer")

# ─── Configuração ────────────────────────────────────────────────────────────

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    "client.id": "industrial-plc-producer",
    "acks": "all",                    # Garantia de entrega
    "retries": 5,
    "retry.backoff.ms": 500,
    "compression.type": "lz4",       # Compressão para reduzir banda
    "linger.ms": 50,                  # Agrupa mensagens (throughput)
    "batch.size": 65536,              # 64KB por batch
    "queue.buffering.max.messages": 100000,
}

TOPIC_SENSOR_RAW     = "industrial.sensors.raw"
TOPIC_SENSOR_ALERTS  = "industrial.sensors.alerts"
TOPIC_DEAD_LETTER    = "industrial.sensors.dlq"

ALERT_THRESHOLDS = {
    "temperatura": {"warning": 90.0, "critical": 105.0},
    "vibracao":    {"warning": 8.0,  "critical": 12.0},
    "pressao":     {"warning": 9.0,  "critical": 11.0},
    "energia":     {"warning": 120.0,"critical": 140.0},
}


# ─── Gerenciamento de Tópicos ────────────────────────────────────────────────

def ensure_topics(bootstrap_servers: str):
    """Cria tópicos se não existirem."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    topics = [
        NewTopic(TOPIC_SENSOR_RAW,    num_partitions=4,  replication_factor=1),
        NewTopic(TOPIC_SENSOR_ALERTS, num_partitions=2,  replication_factor=1),
        NewTopic(TOPIC_DEAD_LETTER,   num_partitions=1,  replication_factor=1),
    ]
    futures = admin.create_topics(topics)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info(f"Tópico criado: {topic}")
        except Exception as e:
            if "already exists" in str(e).lower():
                logger.debug(f"Tópico já existe: {topic}")
            else:
                logger.error(f"Erro ao criar tópico {topic}: {e}")


# ─── Producer Principal ──────────────────────────────────────────────────────

class IndustrialKafkaProducer:
    """
    Produtor Kafka com particionamento por linha de produção.
    Cada linha mapeia para uma partition, garantindo ordering.
    """

    # Mapeamento LP → partition
    LINE_PARTITION_MAP = {"LP-01": 0, "LP-02": 1, "LP-03": 2, "LP-04": 3}

    def __init__(self, config: Optional[dict] = None):
        self.config = config or KAFKA_CONFIG
        self.producer = Producer(self.config)
        self._sent = 0
        self._errors = 0
        self._alerts = 0

    def _delivery_callback(self, err, msg):
        """Callback assíncrono de entrega — log de erros e métricas."""
        if err:
            self._errors += 1
            logger.error(f"Falha na entrega: {err} | topic={msg.topic()} "
                         f"partition={msg.partition()}")
        else:
            self._sent += 1

    def _should_alert(self, reading: SensorReading) -> Optional[str]:
        """Verifica se leitura ultrapassa thresholds de alerta."""
        if reading.value is None or reading.quality == "GOOD":
            return None
        thresholds = ALERT_THRESHOLDS.get(reading.sensor_type)
        if not thresholds:
            return None
        if reading.value >= thresholds["critical"]:
            return "CRITICAL"
        if reading.value >= thresholds["warning"]:
            return "WARNING"
        return None

    def publish_reading(self, reading: SensorReading):
        """Publica uma leitura de sensor no tópico principal."""
        partition = self.LINE_PARTITION_MAP.get(reading.production_line, 0)
        payload = json.dumps(reading.to_dict()).encode("utf-8")
        key = reading.tag.encode("utf-8")

        try:
            self.producer.produce(
                topic=TOPIC_SENSOR_RAW,
                value=payload,
                key=key,
                partition=partition,
                callback=self._delivery_callback,
                headers={"source": "plc-simulator", "version": "1.0"},
            )

            # Verifica alertas
            alert_level = self._should_alert(reading)
            if alert_level:
                self._publish_alert(reading, alert_level)

        except BufferError:
            logger.warning("Buffer Kafka cheio — aguardando flush...")
            self.producer.flush(timeout=10)
            self.producer.produce(
                topic=TOPIC_DEAD_LETTER,
                value=payload,
                key=key,
            )

    def _publish_alert(self, reading: SensorReading, level: str):
        """Publica alertas em tópico separado para consumo prioritário."""
        alert = {
            "alert_id": reading.event_id,
            "timestamp": reading.timestamp,
            "level": level,
            "equipment_id": reading.equipment_id,
            "sensor_type": reading.sensor_type,
            "value": reading.value,
            "unit": reading.unit,
            "tag": reading.tag,
            "failure_mode": reading.failure_mode,
        }
        self.producer.produce(
            topic=TOPIC_SENSOR_ALERTS,
            value=json.dumps(alert).encode("utf-8"),
            key=reading.equipment_id.encode("utf-8"),
        )
        self._alerts += 1

    def publish_batch(self, readings: list[SensorReading]):
        """Publica um batch de leituras com flush periódico."""
        for reading in readings:
            self.publish_reading(reading)
        # Poll para processar callbacks de entrega
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0):
        """Garante entrega de todas as mensagens pendentes."""
        remaining = self.producer.flush(timeout=timeout)
        if remaining > 0:
            logger.warning(f"{remaining} mensagens não entregues após flush")
        return remaining

    def stats(self) -> dict:
        return {
            "sent": self._sent,
            "errors": self._errors,
            "alerts": self._alerts,
            "error_rate": self._errors / max(self._sent, 1),
        }


# ─── Loop Principal de Produção ──────────────────────────────────────────────

def run_producer(interval_seconds: float = 1.0, max_batches: Optional[int] = None):
    """
    Loop principal: simula → serializa → publica.
    Executa indefinidamente ou até max_batches.
    """
    bootstrap = KAFKA_CONFIG["bootstrap.servers"]
    ensure_topics(bootstrap)

    simulator = PLCSimulator()
    producer = IndustrialKafkaProducer()

    logger.info(f"Produtor iniciado | broker={bootstrap} | intervalo={interval_seconds}s")
    start_time = time.time()
    batch_count = 0

    try:
        for batch in simulator.stream(interval_seconds=interval_seconds):
            producer.publish_batch(batch)
            batch_count += 1

            if batch_count % 60 == 0:  # Log a cada minuto
                stats = producer.stats()
                elapsed = time.time() - start_time
                throughput = stats["sent"] / elapsed
                logger.info(
                    f"[{batch_count} batches] enviadas={stats['sent']:,} | "
                    f"erros={stats['errors']} | alertas={stats['alerts']} | "
                    f"throughput={throughput:.0f} msg/s"
                )

            if max_batches and batch_count >= max_batches:
                logger.info(f"Limite de {max_batches} batches atingido")
                break

    except KeyboardInterrupt:
        logger.info("Interrompido pelo usuário")
    finally:
        producer.flush()
        stats = producer.stats()
        logger.info(f"Produção encerrada: {stats}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Industrial Kafka Producer")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="Intervalo entre batches (segundos)")
    parser.add_argument("--max-batches", type=int, default=None,
                        help="Número máximo de batches (None = infinito)")
    args = parser.parse_args()
    run_producer(interval_seconds=args.interval, max_batches=args.max_batches)
