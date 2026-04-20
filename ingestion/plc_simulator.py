"""
plc_simulator.py
================
Simula dados de Controladores Lógicos Programáveis (CLPs) para uma fábrica
de papel e celulose com 4 linhas de produção.

Características:
- Dados contínuos com variação realista (ruído gaussiano)
- Falhas simuladas: sensor offline, spike, deriva gradual, stuck value
- Múltiplos equipamentos com comportamentos distintos
- Geração de dados históricos ou streaming contínuo
"""

import random
import time
import math
import uuid
import logging
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict
from typing import Optional, Generator
from enum import Enum

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("plc_simulator")


# ─── Enums e Constantes ────────────────────────────────────────────────────

class FailureMode(Enum):
    NONE = "none"
    OFFLINE = "offline"          # Sensor sem sinal
    SPIKE = "spike"              # Pico abrupto de valor
    DRIFT = "drift"              # Deriva gradual fora do range
    STUCK = "stuck"              # Valor fixo (sensor travado)
    NOISE = "noise"              # Ruído excessivo
    OUT_OF_RANGE = "out_of_range"  # Valor fisicamente impossível


class EquipmentStatus(Enum):
    RUNNING = "running"
    STOPPED = "stopped"
    MAINTENANCE = "maintenance"
    FAULT = "fault"


PRODUCTION_LINES = ["LP-01", "LP-02", "LP-03", "LP-04"]

EQUIPMENT_CATALOG = {
    "REFINER":    {"prefix": "REF", "count": 2},
    "PUMP":       {"prefix": "PMP", "count": 3},
    "MOTOR":      {"prefix": "MOT", "count": 4},
    "COMPRESSOR": {"prefix": "CMP", "count": 1},
    "DRYER":      {"prefix": "DRY", "count": 2},
}

# Probabilidades de falha por minuto de operação
FAILURE_PROBABILITIES = {
    FailureMode.NONE:         0.920,
    FailureMode.SPIKE:        0.030,
    FailureMode.NOISE:        0.020,
    FailureMode.DRIFT:        0.015,
    FailureMode.STUCK:        0.008,
    FailureMode.OFFLINE:      0.005,
    FailureMode.OUT_OF_RANGE: 0.002,
}


# ─── Dataclasses ────────────────────────────────────────────────────────────

@dataclass
class SensorReading:
    """Leitura individual de sensor — unidade básica da plataforma."""
    event_id:         str
    timestamp:        str
    production_line:  str
    equipment_id:     str
    equipment_type:   str
    tag:              str           # Ex: "LP-01.REF-001.TEMP"
    sensor_type:      str           # temperatura, vibracao, pressao, etc.
    value:            Optional[float]
    unit:             str
    quality:          str           # GOOD | BAD | UNCERTAIN
    failure_mode:     str
    status:           str           # equipment status
    shift:            str           # A / B / C
    raw_bytes:        Optional[str] = None  # Simula dado bruto do CLP

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class EquipmentConfig:
    """Configuração de comportamento de um equipamento."""
    equipment_id:   str
    equipment_type: str
    production_line: str

    # Ranges normais de operação
    temp_nominal:   float = 75.0
    temp_std:       float = 3.0
    temp_min:       float = 40.0
    temp_max:       float = 120.0

    vibration_nominal: float = 2.5
    vibration_std:     float = 0.3
    vibration_min:     float = 0.1
    vibration_max:     float = 15.0

    pressure_nominal: float = 6.0
    pressure_std:     float = 0.4
    pressure_min:     float = 0.5
    pressure_max:     float = 12.0

    energy_nominal:  float = 45.0
    energy_std:      float = 5.0
    energy_min:      float = 5.0
    energy_max:      float = 150.0

    flow_nominal:    float = 120.0
    flow_std:        float = 8.0

    # Estado interno
    current_failure: FailureMode = FailureMode.NONE
    failure_duration: int = 0
    drift_offset:    float = 0.0
    stuck_value:     Optional[float] = None
    status:          EquipmentStatus = EquipmentStatus.RUNNING


# ─── Simulador Principal ─────────────────────────────────────────────────────

class PLCSimulator:
    """
    Simula uma planta industrial com múltiplas linhas de produção e equipamentos.

    Cada equipamento tem comportamento independente com probabilidades
    realistas de falha baseadas em dados históricos de manutenção preditiva.
    """

    def __init__(self, seed: Optional[int] = None):
        if seed:
            random.seed(seed)
        self.equipments: list[EquipmentConfig] = []
        self._build_plant()
        self._reading_counter = 0

    def _build_plant(self):
        """Instancia todos os equipamentos da planta."""
        for line in PRODUCTION_LINES:
            for eq_type, cfg in EQUIPMENT_CATALOG.items():
                for i in range(1, cfg["count"] + 1):
                    eq_id = f"{cfg['prefix']}-{i:03d}"
                    equipment = EquipmentConfig(
                        equipment_id=f"{line}.{eq_id}",
                        equipment_type=eq_type,
                        production_line=line,
                    )
                    # Variação entre equipamentos (envelhecimento diferente)
                    age_factor = random.uniform(0.8, 1.4)
                    equipment.temp_nominal *= random.uniform(0.9, 1.1)
                    equipment.vibration_nominal *= age_factor
                    equipment.pressure_nominal *= random.uniform(0.95, 1.05)
                    self.equipments.append(equipment)

        logger.info(f"Planta construída: {len(self.equipments)} equipamentos em "
                    f"{len(PRODUCTION_LINES)} linhas de produção")

    def _get_shift(self, dt: datetime) -> str:
        hour = dt.hour
        if 6 <= hour < 14:
            return "A"
        elif 14 <= hour < 22:
            return "B"
        return "C"

    def _pick_failure(self) -> FailureMode:
        r = random.random()
        cumulative = 0.0
        for mode, prob in FAILURE_PROBABILITIES.items():
            cumulative += prob
            if r < cumulative:
                return mode
        return FailureMode.NONE

    def _apply_failure(self, eq: EquipmentConfig, nominal: float) -> tuple[Optional[float], str, str]:
        """
        Aplica o modo de falha ao valor nominal.
        Retorna (value, quality, failure_mode_str)
        """
        # Decide novo modo de falha ou mantém o atual
        if eq.failure_duration <= 0:
            eq.current_failure = self._pick_failure()
            eq.failure_duration = random.randint(1, 20)  # ticks de duração
            if eq.current_failure == FailureMode.STUCK:
                eq.stuck_value = nominal
            if eq.current_failure == FailureMode.DRIFT:
                eq.drift_offset = 0.0

        eq.failure_duration -= 1

        mode = eq.current_failure

        if mode == FailureMode.NONE:
            return nominal, "GOOD", mode.value

        elif mode == FailureMode.OFFLINE:
            return None, "BAD", mode.value

        elif mode == FailureMode.SPIKE:
            spike = nominal * random.uniform(2.0, 4.0) * random.choice([-1, 1])
            return round(spike, 4), "BAD", mode.value

        elif mode == FailureMode.DRIFT:
            eq.drift_offset += random.uniform(0.5, 2.0)
            drifted = nominal + eq.drift_offset
            quality = "UNCERTAIN" if eq.drift_offset < 10 else "BAD"
            return round(drifted, 4), quality, mode.value

        elif mode == FailureMode.STUCK:
            return round(eq.stuck_value, 4), "UNCERTAIN", mode.value

        elif mode == FailureMode.NOISE:
            noisy = nominal + random.gauss(0, nominal * 0.15)
            return round(noisy, 4), "UNCERTAIN", mode.value

        elif mode == FailureMode.OUT_OF_RANGE:
            impossible = nominal * random.uniform(5.0, 10.0)
            return round(impossible, 4), "BAD", mode.value

        return nominal, "GOOD", mode.value

    def _generate_reading(self, eq: EquipmentConfig, sensor_type: str,
                          nominal: float, std: float, unit: str,
                          ts: datetime) -> SensorReading:
        """Gera uma leitura individual com ruído gaussiano e possível falha."""
        base_value = round(nominal + random.gauss(0, std), 4)

        # Variação circadiana (equipamentos aquecem durante o dia)
        hour_factor = 1.0 + 0.05 * math.sin(2 * math.pi * ts.hour / 24)
        base_value *= hour_factor

        value, quality, failure_mode = self._apply_failure(eq, base_value)

        tag = f"{eq.production_line}.{eq.equipment_id}.{sensor_type[:4].upper()}"

        return SensorReading(
            event_id=str(uuid.uuid4()),
            timestamp=ts.isoformat(),
            production_line=eq.production_line,
            equipment_id=eq.equipment_id,
            equipment_type=eq.equipment_type,
            tag=tag,
            sensor_type=sensor_type,
            value=value,
            unit=unit,
            quality=quality,
            failure_mode=failure_mode,
            status=eq.status.value,
            shift=self._get_shift(ts),
            raw_bytes=f"0x{random.randint(0, 65535):04X}" if value is not None else None,
        )

    def generate_batch(self, timestamp: Optional[datetime] = None,
                       equipment_filter: Optional[list[str]] = None) -> list[SensorReading]:
        """
        Gera um batch de leituras de todos (ou filtro) os equipamentos.
        Simula uma varredura completa do CLP (~100ms na prática).
        """
        ts = timestamp or datetime.now(timezone.utc)
        readings = []
        equipments = self.equipments

        if equipment_filter:
            equipments = [e for e in equipments if e.production_line in equipment_filter]

        for eq in equipments:
            if eq.status == EquipmentStatus.STOPPED:
                continue

            # Temperatura
            readings.append(self._generate_reading(
                eq, "temperatura", eq.temp_nominal, eq.temp_std, "°C", ts))

            # Vibração
            readings.append(self._generate_reading(
                eq, "vibracao", eq.vibration_nominal, eq.vibration_std, "mm/s", ts))

            # Pressão (apenas para pumps e compressores)
            if eq.equipment_type in ("PUMP", "COMPRESSOR"):
                readings.append(self._generate_reading(
                    eq, "pressao", eq.pressure_nominal, eq.pressure_std, "bar", ts))

            # Consumo energético
            readings.append(self._generate_reading(
                eq, "energia", eq.energy_nominal, eq.energy_std, "kWh", ts))

            # Fluxo (refiners e secadores)
            if eq.equipment_type in ("REFINER", "DRYER"):
                readings.append(self._generate_reading(
                    eq, "fluxo", eq.flow_nominal, eq.flow_std, "m³/h", ts))

        self._reading_counter += len(readings)
        return readings

    def stream(self, interval_seconds: float = 1.0) -> Generator[list[SensorReading], None, None]:
        """
        Gera leituras continuamente com intervalo configurável.
        Uso: for batch in simulator.stream(interval=1.0): process(batch)
        """
        logger.info(f"Iniciando streaming — intervalo: {interval_seconds}s, "
                    f"equipamentos: {len(self.equipments)}")
        while True:
            ts = datetime.now(timezone.utc)
            batch = self.generate_batch(timestamp=ts)
            yield batch
            logger.debug(f"Batch gerado: {len(batch)} leituras | "
                         f"Total: {self._reading_counter:,}")
            time.sleep(interval_seconds)

    def generate_historical(self, start: datetime, end: datetime,
                            interval_seconds: int = 5) -> Generator[list[SensorReading], None, None]:
        """
        Gera dados históricos entre duas datas.
        Útil para popular o data lake com dados de treinamento.
        """
        current = start
        total_batches = int((end - start).total_seconds() / interval_seconds)
        batch_num = 0

        logger.info(f"Gerando histórico: {start.date()} → {end.date()} | "
                    f"~{total_batches:,} batches")

        while current < end:
            batch = self.generate_batch(timestamp=current)
            yield batch
            current = current.replace(
                second=current.second + interval_seconds
            ) if current.second + interval_seconds < 60 else \
                current.replace(
                    minute=current.minute + (current.second + interval_seconds) // 60,
                    second=(current.second + interval_seconds) % 60
                )
            batch_num += 1
            if batch_num % 1000 == 0:
                pct = (batch_num / total_batches) * 100
                logger.info(f"Progresso: {pct:.1f}% | {self._reading_counter:,} leituras geradas")


# ─── CLI / Demo ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import json

    sim = PLCSimulator(seed=42)
    print("\n🏭 Industrial PLC Simulator — Demo\n" + "=" * 45)

    batch = sim.generate_batch()
    print(f"Batch gerado: {len(batch)} leituras\n")

    # Mostra exemplos de cada tipo de qualidade
    by_quality = {}
    for r in batch:
        q = r.quality
        if q not in by_quality:
            by_quality[q] = r

    for q, reading in by_quality.items():
        print(f"[{q}] {reading.tag}: {reading.value} {reading.unit} "
              f"(falha: {reading.failure_mode})")

    print(f"\n📊 Resumo do batch:")
    qualities = [r.quality for r in batch]
    print(f"  GOOD:      {qualities.count('GOOD'):3d} ({qualities.count('GOOD')/len(batch)*100:.1f}%)")
    print(f"  UNCERTAIN: {qualities.count('UNCERTAIN'):3d} ({qualities.count('UNCERTAIN')/len(batch)*100:.1f}%)")
    print(f"  BAD:       {qualities.count('BAD'):3d} ({qualities.count('BAD')/len(batch)*100:.1f}%)")
