# 🏭 Industrial Data Platform

> Plataforma de dados industriais end-to-end simulando ambiente de produção real — manufatura, CLP/IoT, papel e celulose.

---

## Visão Geral

Esta plataforma processa dados de sensores industriais (temperatura, vibração, pressão, consumo energético) em tempo real e batch, seguindo uma arquitetura moderna de Data Lakehouse com camadas Bronze → Silver → Gold.

**Cenário simulado:** Fábrica de papel e celulose com 4 linhas de produção, cada uma com 8–12 equipamentos monitorados por CLPs (Controladores Lógicos Programáveis).

---

## Arquitetura

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          INDUSTRIAL DATA PLATFORM                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌──────────────┐    ┌─────────────┐    ┌──────────────────────────────┐  │
│  │  CLP / IoT   │    │   Apache    │    │         DATA LAKE            │  │
│  │  Simulators  │───▶│    Kafka    │───▶│  Bronze │ Silver │   Gold   │  │
│  │              │    │  (Streaming)│    │ (Parquet)│(Parquet)│(Parquet) │  │
│  │ • Temp       │    └─────────────┘    └──────────────────────────────┘  │
│  │ • Vibração   │           │                        │                    │
│  │ • Pressão    │           │                        ▼                    │
│  │ • Energia    │           │            ┌──────────────────────┐         │
│  └──────────────┘           │            │     PostgreSQL        │         │
│                             │            │   (Star Schema)       │         │
│  ┌──────────────────────────▼──────────┐ └──────────┬───────────┘         │
│  │           Apache Airflow            │            │                     │
│  │   ┌─────────────────────────────┐   │            ▼                     │
│  │   │  DAG: streaming_ingestion   │   │ ┌──────────────────────┐         │
│  │   │  DAG: batch_bronze_silver   │   │ │     FastAPI           │         │
│  │   │  DAG: silver_gold_agg       │   │ │  /metrics /equipment  │         │
│  │   │  DAG: pipeline_monitor      │   │ └──────────┬───────────┘         │
│  │   └─────────────────────────────┘   │            │                     │
│  └─────────────────────────────────────┘            ▼                     │
│                                          ┌──────────────────────┐         │
│                                          │  Streamlit Dashboard  │         │
│                                          │  Real-time | Alerts   │         │
│                                          └──────────────────────┘         │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Camadas do Data Lake

| Camada | Descrição | Formato | Retenção |
|--------|-----------|---------|----------|
| **Bronze** | Dados brutos, imutáveis, como chegam do sensor | Parquet | 90 dias |
| **Silver** | Dados limpos, validados, enriquecidos | Parquet particionado | 1 ano |
| **Gold** | Agregações, KPIs, prontos para consumo analítico | Parquet + PostgreSQL | Indefinido |

---

## Stack Tecnológica

| Componente | Tecnologia | Justificativa |
|-----------|------------|---------------|
| Ingestão Streaming | Apache Kafka | Alta throughput, replay de mensagens, tolerância a falhas |
| Processamento ETL | Python (Pandas, PyArrow) | Flexibilidade e rico ecossistema industrial |
| Armazenamento | Parquet + PostgreSQL | Columnar para analytics, relacional para serving |
| Orquestração | Apache Airflow | Padrão de mercado, retry nativo, UI de monitoramento |
| API | FastAPI | Performance, tipagem, documentação automática |
| Dashboard | Streamlit | Rápido protótipo para times de engenharia e OT |
| Containerização | Docker + Compose | Reprodutibilidade e portabilidade |

---

## Estrutura do Projeto

```
industrial-data-platform/
├── ingestion/
│   ├── plc_simulator.py         # Simula dados de CLP com ruído e falhas
│   ├── kafka_producer.py        # Envia dados ao Kafka
│   └── schemas.py               # Schemas Avro/JSON dos sensores
├── processing/
│   ├── streaming/
│   │   └── stream_consumer.py   # Consome Kafka → Bronze
│   └── batch/
│       ├── bronze_to_silver.py  # ETL com limpeza e validação
│       └── silver_to_gold.py    # Agregações e KPIs industriais
├── storage/
│   ├── lake_manager.py          # Gerencia camadas do data lake
│   └── postgres_loader.py       # Carga no PostgreSQL
├── orchestration/
│   └── dags/
│       ├── streaming_dag.py
│       ├── batch_bronze_silver_dag.py
│       ├── silver_gold_dag.py
│       └── monitor_dag.py
├── modeling/
│   ├── schema.sql               # DDL Star Schema
│   └── queries.sql              # Queries analíticas exemplo
├── api/
│   ├── main.py                  # FastAPI app
│   └── routers/
│       ├── metrics.py
│       └── equipment.py
├── dashboard/
│   └── app.py                   # Streamlit dashboard
├── monitoring/
│   └── pipeline_monitor.py      # Health checks da pipeline
├── docker/
│   ├── docker-compose.yml
│   └── Dockerfiles/
├── scripts/
│   ├── setup.sh                 # Setup inicial
│   └── generate_data.sh         # Gera dados históricos
└── tests/
    ├── test_simulator.py
    └── test_processing.py
```

---

## Como Executar

### Pré-requisitos
- Docker 24+
- Docker Compose 2.x
- Python 3.11+ (para desenvolvimento local)

### 1. Setup Inicial

```bash
git clone https://github.com/your-org/industrial-data-platform
cd industrial-data-platform
chmod +x scripts/setup.sh
./scripts/setup.sh
```

### 2. Subir a Infraestrutura

```bash
docker-compose -f docker/docker-compose.yml up -d
```

Serviços disponíveis:
- **Kafka UI**: http://localhost:8080
- **Airflow**: http://localhost:8081 (admin/admin)
- **FastAPI Docs**: http://localhost:8000/docs
- **Streamlit Dashboard**: http://localhost:8501
- **PostgreSQL**: localhost:5432

### 3. Gerar Dados Históricos

```bash
./scripts/generate_data.sh --days 30 --lines 4
```

### 4. Iniciar Simulação em Tempo Real

```bash
docker-compose exec ingestion python ingestion/kafka_producer.py
```

---

## Decisões Técnicas e Trade-offs

### Por que Parquet em vez de Delta Lake / Iceberg?
Para este projeto, Parquet vanilla reduz a complexidade de setup. Em produção, **Apache Iceberg** seria a escolha — oferece time travel, schema evolution e ACID transactions sem depender de uma plataforma específica (como Delta requer Databricks/Spark).

### Por que PostgreSQL e não um Data Warehouse?
PostgreSQL serve bem volumes de até ~100M registros com particionamento. Para escala maior, a migração natural seria **AWS Redshift** ou **BigQuery**, mantendo a mesma camada Gold como fonte de verdade.

### Por que Airflow e não Prefect/Dagster?
Airflow tem o maior ecossistema de operadores industriais (SCADA, PI System, OPC-UA). Em ambientes novos, **Prefect 2.x** ou **Dagster** são alternativas mais modernas com menor overhead operacional.

### Streaming Simplificado
O consumer Kafka aqui é simples (Python puro). Em produção com volume real (>10k mensagens/s), usaríamos **Apache Flink** ou **Kafka Streams** para processamento stateful com janelas temporais.

---

## Evolução Sugerida

```
Fase 1 (Atual)    → Fase 2              → Fase 3
─────────────────────────────────────────────────
Python ETL        → Apache Spark        → Flink Streaming
Parquet local     → Apache Iceberg S3   → Real-time OLAP (ClickHouse)
PostgreSQL        → Redshift/BigQuery   → Semantic Layer (dbt)
Airflow local     → Airflow Cloud/MWAA  → Event-driven triggers
Streamlit         → Grafana + Superset  → Embedded Analytics
```

---

## Monitoramento

A pipeline inclui verificações automáticas de:
- **Data freshness**: alertas se dados param de chegar
- **Volume anomalies**: desvio > 2σ no volume por janela
- **Schema drift**: detecção de novos campos ou tipo incorreto
- **SLA breach**: DAGs que excedem tempo esperado

---

## Contribuindo

Ver [CONTRIBUTING.md](docs/CONTRIBUTING.md) para guia de desenvolvimento.

---

*Projeto desenvolvido para simular ambiente industrial real. Para integração com sistemas SCADA/PI System, ver [docs/integrations.md](docs/integrations.md).*
