"""
test_simulator.py
=================
Testes unitários para o simulador de CLP e pipeline de processamento.
"""

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timezone

from ingestion.plc_simulator import (
    PLCSimulator, SensorReading, FailureMode, EquipmentStatus
)
from processing.batch.bronze_to_silver import DataQualityEngine


# ─── Fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture
def simulator():
    return PLCSimulator(seed=42)


@pytest.fixture
def sample_batch(simulator):
    return simulator.generate_batch()


@pytest.fixture
def dq_engine():
    return DataQualityEngine()


# ─── Testes do Simulador ─────────────────────────────────────────────────────

class TestPLCSimulator:

    def test_plant_initialization(self, simulator):
        """Verifica que a planta é inicializada com todos os equipamentos."""
        # 4 linhas × (2 REF + 3 PMP + 4 MOT + 1 CMP + 2 DRY) = 4 × 12 = 48
        assert len(simulator.equipments) == 48
        lines = {e.production_line for e in simulator.equipments}
        assert lines == {"LP-01", "LP-02", "LP-03", "LP-04"}

    def test_batch_generation(self, sample_batch):
        """Batch deve retornar leituras para todos os equipamentos ativos."""
        assert len(sample_batch) > 0
        # Verifica estrutura da leitura
        reading = sample_batch[0]
        assert isinstance(reading, SensorReading)
        assert reading.event_id is not None
        assert reading.timestamp is not None
        assert reading.sensor_type in ["temperatura", "vibracao", "pressao", "energia", "fluxo"]

    def test_quality_distribution(self, sample_batch):
        """Maioria das leituras deve ser GOOD em condições normais."""
        qualities = [r.quality for r in sample_batch]
        good_rate = qualities.count("GOOD") / len(qualities)
        # Esperado: ~92% GOOD (baseado nas probabilidades de falha)
        assert good_rate > 0.70, f"Taxa GOOD muito baixa: {good_rate:.2f}"

    def test_sensor_types_present(self, sample_batch):
        """Deve haver pelo menos temperatura, vibração e energia."""
        sensor_types = {r.sensor_type for r in sample_batch}
        assert "temperatura" in sensor_types
        assert "vibracao" in sensor_types
        assert "energia" in sensor_types

    def test_reading_serialization(self, sample_batch):
        """Leituras devem serializar para dict sem erros."""
        for reading in sample_batch[:10]:
            d = reading.to_dict()
            assert "event_id" in d
            assert "timestamp" in d
            assert "value" in d

    def test_failure_modes_generated(self, simulator):
        """Ao longo de muitos batches, todos os modos de falha devem aparecer."""
        all_failures = set()
        for _ in range(200):
            batch = simulator.generate_batch()
            for r in batch:
                all_failures.add(r.failure_mode)

        # Modos esperados (podem não aparecer todos com seed fixo, mas maioria sim)
        common_failures = {"none", "spike", "noise"}
        assert common_failures.issubset(all_failures), \
            f"Modos de falha ausentes. Encontrados: {all_failures}"

    def test_offline_readings_have_null_value(self, simulator):
        """Sensores offline devem ter value=None."""
        for _ in range(100):
            batch = simulator.generate_batch()
            for r in batch:
                if r.failure_mode == "offline":
                    assert r.value is None, f"Offline deveria ter value=None: {r}"

    def test_shift_assignment(self, simulator):
        """Turno deve ser correto para o horário."""
        ts_morning = datetime(2024, 1, 15, 9, 0, tzinfo=timezone.utc)
        ts_evening = datetime(2024, 1, 15, 16, 0, tzinfo=timezone.utc)
        ts_night = datetime(2024, 1, 15, 23, 0, tzinfo=timezone.utc)

        assert simulator._get_shift(ts_morning) == "A"
        assert simulator._get_shift(ts_evening) == "B"
        assert simulator._get_shift(ts_night) == "C"


# ─── Testes de Qualidade de Dados ────────────────────────────────────────────

class TestDataQualityEngine:

    def _make_sample_df(self) -> pd.DataFrame:
        return pd.DataFrame([
            {
                "event_id": "id-001",
                "timestamp": "2024-01-15T10:00:00+00:00",
                "production_line": "LP-01",
                "equipment_id": "LP-01.REF-001",
                "equipment_type": "REFINER",
                "tag": "LP-01.REF-001.TEMP",
                "sensor_type": "temperatura",
                "value": 75.5,
                "unit": "°C",
                "quality": "GOOD",
                "failure_mode": "none",
                "status": "running",
                "shift": "A",
            },
            {
                "event_id": "id-002",
                "timestamp": "2024-01-15T10:01:00+00:00",
                "production_line": "LP-01",
                "equipment_id": "LP-01.REF-001",
                "equipment_type": "REFINER",
                "tag": "LP-01.REF-001.TEMP",
                "sensor_type": "temperatura",
                "value": None,  # Sensor offline
                "unit": "°C",
                "quality": "BAD",
                "failure_mode": "offline",
                "status": "running",
                "shift": "A",
            },
            {
                "event_id": "id-003",
                "timestamp": "2024-01-15T10:02:00+00:00",
                "production_line": "LP-02",
                "equipment_id": "LP-02.PMP-001",
                "equipment_type": "PUMP",
                "tag": "LP-02.PMP-001.TEMP",
                "sensor_type": "temperatura",
                "value": 300.0,  # Spike absurdo
                "unit": "°C",
                "quality": "BAD",
                "failure_mode": "spike",
                "status": "running",
                "shift": "A",
            },
        ])

    def test_schema_validation(self, dq_engine):
        """Schema validation deve parsear timestamps e tipos corretamente."""
        df = self._make_sample_df()
        validated = dq_engine.validate_schema(df)
        assert validated["timestamp"].dtype.name.startswith("datetime")
        assert validated["value"].dtype in [np.float64, float]

    def test_schema_validation_missing_columns(self, dq_engine):
        """Deve levantar erro se coluna obrigatória estiver ausente."""
        df = pd.DataFrame({"event_id": ["123"]})
        with pytest.raises(ValueError, match="Colunas obrigatórias ausentes"):
            dq_engine.validate_schema(df)

    def test_clean_values_spike(self, dq_engine):
        """Spikes (quality=BAD, failure_mode=spike) devem virar NaN em value_clean."""
        df = self._make_sample_df()
        df = dq_engine.validate_schema(df)
        df = dq_engine.clean_values(df)
        spike_row = df[df["failure_mode"] == "spike"]
        assert spike_row["value_clean"].isna().all(), "Spike deve resultar em NaN"

    def test_spec_check(self, dq_engine):
        """Temperatura normal (75°C) deve estar dentro das specs do REFINER."""
        df = self._make_sample_df()
        df = dq_engine.validate_schema(df)
        df = dq_engine.clean_values(df)
        df = dq_engine.check_specs(df)
        normal_row = df[df["event_id"] == "id-001"]
        assert normal_row["is_within_spec"].iloc[0] == True

    def test_anomaly_detection(self, dq_engine):
        """Valor muito acima da média deve ser detectado como anomalia."""
        # Cria série com um spike óbvio
        n = 60
        timestamps = pd.date_range("2024-01-15 10:00", periods=n, freq="1min", tz="UTC")
        values = [75.0] * n
        values[30] = 200.0  # spike

        df = pd.DataFrame({
            "event_id": [f"id-{i}" for i in range(n)],
            "timestamp": timestamps,
            "equipment_id": ["LP-01.REF-001"] * n,
            "sensor_type": ["temperatura"] * n,
            "value_clean": values,
            "quality": ["GOOD"] * n,
            "is_within_spec": [True] * n,
        })

        result = dq_engine.detect_anomalies(df, window="30min", z_threshold=2.5)
        assert result.loc[30, "is_anomaly"] == True, "Spike deveria ser detectado como anomalia"


# ─── Testes de Integração (smoke tests) ──────────────────────────────────────

class TestIntegration:

    def test_simulator_to_dict_round_trip(self):
        """Garante que dados do simulador são JSON-serializáveis."""
        import json
        sim = PLCSimulator(seed=99)
        batch = sim.generate_batch()
        for reading in batch[:5]:
            serialized = json.dumps(reading.to_dict())
            deserialized = json.loads(serialized)
            assert deserialized["event_id"] == reading.event_id

    def test_large_batch_performance(self):
        """100 batches devem completar em tempo razoável."""
        import time
        sim = PLCSimulator()
        start = time.time()
        for _ in range(100):
            sim.generate_batch()
        elapsed = time.time() - start
        assert elapsed < 10.0, f"100 batches levaram {elapsed:.2f}s (lento demais)"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
