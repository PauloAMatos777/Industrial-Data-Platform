"""
schemas.py
==========
Definição de schemas para validação de mensagens Kafka.
Compatível com Avro (para uso com Schema Registry) e JSON Schema.
"""

# ─── Schema JSON dos eventos de sensor ──────────────────────────────────────

SENSOR_READING_JSON_SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "SensorReading",
    "description": "Leitura de sensor industrial proveniente de CLP",
    "type": "object",
    "required": [
        "event_id", "timestamp", "production_line", "equipment_id",
        "equipment_type", "tag", "sensor_type", "unit", "quality",
        "failure_mode", "status", "shift"
    ],
    "properties": {
        "event_id":        {"type": "string", "format": "uuid"},
        "timestamp":       {"type": "string", "format": "date-time"},
        "production_line": {"type": "string", "enum": ["LP-01", "LP-02", "LP-03", "LP-04"]},
        "equipment_id":    {"type": "string", "maxLength": 50},
        "equipment_type":  {"type": "string", "enum": ["REFINER", "PUMP", "MOTOR", "COMPRESSOR", "DRYER"]},
        "tag":             {"type": "string"},
        "sensor_type":     {"type": "string", "enum": ["temperatura", "vibracao", "pressao", "energia", "fluxo"]},
        "value":           {"type": ["number", "null"]},
        "unit":            {"type": "string"},
        "quality":         {"type": "string", "enum": ["GOOD", "UNCERTAIN", "BAD"]},
        "failure_mode":    {"type": "string"},
        "status":          {"type": "string"},
        "shift":           {"type": "string", "enum": ["A", "B", "C", "unknown"]},
        "raw_bytes":       {"type": ["string", "null"]},
    },
    "additionalProperties": False,
}

# ─── Schema Avro (para uso com Confluent Schema Registry) ───────────────────

SENSOR_READING_AVRO_SCHEMA = {
    "type": "record",
    "name": "SensorReading",
    "namespace": "com.industrial.platform.sensors",
    "doc": "Leitura de sensor industrial de CLP",
    "fields": [
        {"name": "event_id",        "type": "string"},
        {"name": "timestamp",       "type": "string"},
        {"name": "production_line", "type": "string"},
        {"name": "equipment_id",    "type": "string"},
        {"name": "equipment_type",  "type": "string"},
        {"name": "tag",             "type": "string"},
        {"name": "sensor_type",     "type": "string"},
        {"name": "value",           "type": ["null", "double"], "default": None},
        {"name": "unit",            "type": "string"},
        {"name": "quality",         "type": {"type": "enum", "name": "Quality",
                                             "symbols": ["GOOD", "UNCERTAIN", "BAD"]}},
        {"name": "failure_mode",    "type": "string", "default": "none"},
        {"name": "status",          "type": "string"},
        {"name": "shift",           "type": "string"},
        {"name": "raw_bytes",       "type": ["null", "string"], "default": None},
    ],
}

# Unidades por tipo de sensor
SENSOR_UNITS = {
    "temperatura": "°C",
    "vibracao":    "mm/s",
    "pressao":     "bar",
    "energia":     "kWh",
    "fluxo":       "m³/h",
}

# Tipos de equipamentos e sensores associados
EQUIPMENT_SENSORS = {
    "REFINER":    ["temperatura", "vibracao", "energia", "fluxo"],
    "PUMP":       ["temperatura", "vibracao", "pressao", "energia"],
    "MOTOR":      ["temperatura", "vibracao", "energia"],
    "COMPRESSOR": ["temperatura", "vibracao", "pressao", "energia"],
    "DRYER":      ["temperatura", "energia", "fluxo"],
}
