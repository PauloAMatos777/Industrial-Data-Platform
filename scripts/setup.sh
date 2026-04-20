#!/bin/bash
# setup.sh — Setup inicial da Industrial Data Platform
# =======================================================
set -euo pipefail

BOLD="\033[1m"
GREEN="\033[32m"
YELLOW="\033[33m"
BLUE="\033[34m"
RESET="\033[0m"

echo -e "${BOLD}${BLUE}"
echo "╔══════════════════════════════════════════════════╗"
echo "║       Industrial Data Platform — Setup           ║"
echo "╚══════════════════════════════════════════════════╝"
echo -e "${RESET}"

# ─── Verificações de Pré-requisitos ──────────────────────────────────────────

check_command() {
    if ! command -v "$1" &>/dev/null; then
        echo -e "${YELLOW}⚠️  $1 não encontrado. Instale antes de continuar.${RESET}"
        exit 1
    fi
    echo -e "${GREEN}✅ $1 encontrado$(RESET)"
}

echo -e "${BOLD}Verificando pré-requisitos...${RESET}"
check_command docker
check_command docker-compose || check_command "docker compose"
check_command python3
echo ""

# ─── Ambiente Python ─────────────────────────────────────────────────────────

echo -e "${BOLD}Criando ambiente Python...${RESET}"
python3 -m venv .venv
source .venv/bin/activate
pip install --quiet --upgrade pip
pip install --quiet -r requirements.txt
echo -e "${GREEN}✅ Ambiente Python configurado${RESET}"

# ─── Variáveis de Ambiente ───────────────────────────────────────────────────

if [ ! -f .env ]; then
    echo -e "${BOLD}Criando arquivo .env...${RESET}"
    cat > .env << 'EOF'
# Industrial Data Platform — Environment Variables

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9093

# Data Lake paths
BRONZE_PATH=./data/lake/bronze
SILVER_PATH=./data/lake/silver
GOLD_PATH=./data/lake/gold

# Database
DATABASE_URL=postgresql://postgres:postgres@localhost:5432/industrial

# API
API_BASE_URL=http://localhost:8000/api/v1

# Airflow
AIRFLOW_UID=50000
EOF
    echo -e "${GREEN}✅ .env criado${RESET}"
else
    echo -e "${YELLOW}ℹ️  .env já existe, mantendo configurações atuais${RESET}"
fi

# ─── Diretórios do Data Lake ─────────────────────────────────────────────────

echo -e "${BOLD}Criando estrutura do Data Lake...${RESET}"
mkdir -p data/lake/{bronze,silver,gold}
mkdir -p data/lake/gold/{gold_sensor_hourly,gold_equipment_daily,gold_line_production}
echo -e "${GREEN}✅ Estrutura de diretórios criada${RESET}"

# ─── Docker ──────────────────────────────────────────────────────────────────

echo ""
echo -e "${BOLD}Iniciando serviços Docker...${RESET}"
echo "Isso pode levar alguns minutos na primeira execução."

docker-compose -f docker/docker-compose.yml up -d postgres zookeeper kafka

echo "Aguardando Kafka inicializar..."
sleep 15

docker-compose -f docker/docker-compose.yml up -d

echo ""
echo -e "${GREEN}${BOLD}✅ Setup concluído!${RESET}"
echo ""
echo -e "${BOLD}Serviços disponíveis:${RESET}"
echo "  🌐 Kafka UI:        http://localhost:8080"
echo "  🔄 Airflow:         http://localhost:8081  (admin/admin)"
echo "  🔌 API (Swagger):   http://localhost:8000/docs"
echo "  📊 Dashboard:       http://localhost:8501"
echo "  🗄️  PostgreSQL:      localhost:5432"
echo ""
echo -e "${BOLD}Próximos passos:${RESET}"
echo "  1. Gere dados históricos: ./scripts/generate_data.sh --days 7"
echo "  2. Acesse o dashboard em http://localhost:8501"
echo "  3. Ative as DAGs no Airflow em http://localhost:8081"
echo ""
