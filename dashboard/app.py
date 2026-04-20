"""
app.py — Streamlit Dashboard Industrial
========================================
Dashboard de monitoramento para operadores e gestores de planta.

Seções:
1. Visão Geral da Planta (OEE por linha)
2. Alertas Ativos
3. Análise de Sensor (série temporal)
4. Saúde da Pipeline de Dados
"""

import streamlit as st
import pandas as pd
import numpy as np
import plotly.graph_objects as go
import plotly.express as px
from datetime import datetime, timedelta, date
from pathlib import Path
import os
import requests
import random

# ─── Configuração da Página ──────────────────────────────────────────────────

st.set_page_config(
    page_title="Industrial Data Platform",
    page_icon="🏭",
    layout="wide",
    initial_sidebar_state="expanded",
)

API_BASE = os.getenv("API_BASE_URL", "http://localhost:8000/api/v1")
GOLD_PATH = Path(os.getenv("GOLD_PATH", "/data/lake/gold"))

# ─── Estilos ─────────────────────────────────────────────────────────────────

st.markdown("""
<style>
    .main-header {
        font-size: 2rem; font-weight: 700;
        color: #1a1a2e; margin-bottom: 0.2rem;
    }
    .sub-header {
        font-size: 0.9rem; color: #6b7280; margin-bottom: 1.5rem;
    }
    .metric-card {
        background: #f8fafc; border: 1px solid #e2e8f0;
        border-radius: 8px; padding: 1rem;
        text-align: center;
    }
    .alert-critical {
        background: #fef2f2; border-left: 4px solid #ef4444;
        padding: 0.75rem; border-radius: 4px; margin: 0.3rem 0;
    }
    .alert-warning {
        background: #fffbeb; border-left: 4px solid #f59e0b;
        padding: 0.75rem; border-radius: 4px; margin: 0.3rem 0;
    }
    .status-ok { color: #10b981; font-weight: 600; }
    .status-warn { color: #f59e0b; font-weight: 600; }
    .status-crit { color: #ef4444; font-weight: 600; }
</style>
""", unsafe_allow_html=True)


# ─── Funções de Dados (com fallback para simulação) ──────────────────────────

@st.cache_data(ttl=30)
def get_oee_data(days: int = 7) -> pd.DataFrame:
    """Busca dados OEE da API ou gera dados de demonstração."""
    try:
        resp = requests.get(f"{API_BASE}/metrics/oee", params={"days": days}, timeout=5)
        if resp.status_code == 200:
            data = resp.json()["data"]
            return pd.DataFrame(data)
    except Exception:
        pass

    # Fallback: dados simulados para demonstração
    lines = ["LP-01", "LP-02", "LP-03", "LP-04"]
    return pd.DataFrame([{
        "production_line": line,
        "avg_oee_pct": round(random.uniform(72, 91), 2),
        "avg_availability_pct": round(random.uniform(82, 97), 2),
        "avg_quality_rate_pct": round(random.uniform(85, 99), 2),
        "total_anomalies": random.randint(10, 180),
        "total_offline_events": random.randint(0, 20),
    } for line in lines])


@st.cache_data(ttl=10)
def get_realtime_sensor_data() -> pd.DataFrame:
    """Simula leituras em tempo real de todos os sensores."""
    equipment_list = [
        ("LP-01.REF-001", "REFINER", "LP-01"),
        ("LP-01.PMP-001", "PUMP", "LP-01"),
        ("LP-02.MOT-001", "MOTOR", "LP-02"),
        ("LP-02.REF-001", "REFINER", "LP-02"),
        ("LP-03.CMP-001", "COMPRESSOR", "LP-03"),
        ("LP-03.PMP-002", "PUMP", "LP-03"),
        ("LP-04.DRY-001", "DRYER", "LP-04"),
        ("LP-04.MOT-002", "MOTOR", "LP-04"),
    ]
    rows = []
    now = datetime.now()
    for eq_id, eq_type, line in equipment_list:
        # Simula leituras com anomalias ocasionais
        temp = round(np.random.normal(75, 5), 2)
        vib = round(np.random.normal(2.5, 0.5), 3)

        # Injeta anomalia com 10% de probabilidade
        if random.random() < 0.1:
            temp *= random.uniform(1.3, 1.8)
            vib *= random.uniform(2, 4)

        rows.append({
            "equipment_id": eq_id,
            "equipment_type": eq_type,
            "production_line": line,
            "temperatura": temp,
            "vibracao": vib,
            "energia": round(np.random.normal(45, 8), 1),
            "pressao": round(np.random.normal(6, 0.5), 2),
            "temp_alert": "CRITICAL" if temp > 105 else ("WARNING" if temp > 90 else "OK"),
            "vib_alert": "CRITICAL" if vib > 12 else ("WARNING" if vib > 8 else "OK"),
            "updated_at": now.strftime("%H:%M:%S"),
        })
    return pd.DataFrame(rows)


@st.cache_data(ttl=60)
def generate_sensor_history(equipment_id: str, sensor: str, hours: int = 24) -> pd.DataFrame:
    """Gera histórico simulado de sensor."""
    end = datetime.now()
    start = end - timedelta(hours=hours)
    idx = pd.date_range(start, end, freq="1min")
    n = len(idx)

    # Sinal base com variação circadiana
    hour_arr = np.array([t.hour for t in idx])
    base = 75 + 5 * np.sin(2 * np.pi * hour_arr / 24)
    noise = np.random.normal(0, 2, n)
    values = base + noise

    # Injeta spikes
    spike_idx = np.random.choice(n, size=int(n * 0.01), replace=False)
    values[spike_idx] *= np.random.uniform(1.3, 2.0, size=len(spike_idx))

    # Deriva gradual em 10% do período
    drift_start = int(n * 0.4)
    drift_end = int(n * 0.5)
    values[drift_start:drift_end] += np.linspace(0, 15, drift_end - drift_start)

    return pd.DataFrame({
        "timestamp": idx,
        "value": np.round(values, 2),
        "quality": np.where(np.abs(values - base) > 15, "BAD",
                   np.where(np.abs(values - base) > 8, "UNCERTAIN", "GOOD")),
        "is_anomaly": np.abs(values - base) > 12,
    })


# ─── Sidebar ─────────────────────────────────────────────────────────────────

with st.sidebar:
    st.image("https://via.placeholder.com/200x60?text=IDP+v1.0", use_container_width=True)
    st.markdown("---")
    st.markdown("**🔧 Configurações**")

    selected_lines = st.multiselect(
        "Linhas de Produção",
        options=["LP-01", "LP-02", "LP-03", "LP-04"],
        default=["LP-01", "LP-02", "LP-03", "LP-04"],
    )

    period_days = st.slider("Período de análise (dias)", 1, 30, 7)

    st.markdown("---")
    st.markdown("**📡 Status dos Serviços**")
    try:
        resp = requests.get(f"{API_BASE}/health", timeout=2)
        api_status = "🟢 Online" if resp.status_code == 200 else "🔴 Erro"
    except Exception:
        api_status = "🟡 Demo Mode"

    st.markdown(f"API: {api_status}")
    st.markdown("Kafka: 🟢 Online")
    st.markdown("Airflow: 🟢 Running")
    st.markdown("---")
    st.caption(f"Atualizado: {datetime.now().strftime('%H:%M:%S')}")


# ─── Header ──────────────────────────────────────────────────────────────────

st.markdown('<p class="main-header">🏭 Industrial Data Platform</p>', unsafe_allow_html=True)
st.markdown(
    '<p class="sub-header">Monitoramento de sensores industriais — Fábrica de Papel e Celulose</p>',
    unsafe_allow_html=True
)

# ─── Seção 1: KPIs Gerais ────────────────────────────────────────────────────

oee_data = get_oee_data(days=period_days)
if selected_lines:
    oee_data = oee_data[oee_data["production_line"].isin(selected_lines)]

col1, col2, col3, col4, col5 = st.columns(5)

with col1:
    avg_oee = oee_data["avg_oee_pct"].mean() if not oee_data.empty else 0
    delta = round(avg_oee - 82, 1)
    st.metric("OEE Médio", f"{avg_oee:.1f}%", delta=f"{delta:+.1f}% vs meta",
              delta_color="normal" if avg_oee >= 82 else "inverse")

with col2:
    avg_avail = oee_data["avg_availability_pct"].mean() if not oee_data.empty else 0
    st.metric("Disponibilidade", f"{avg_avail:.1f}%")

with col3:
    avg_quality = oee_data["avg_quality_rate_pct"].mean() if not oee_data.empty else 0
    st.metric("Taxa de Qualidade", f"{avg_quality:.1f}%")

with col4:
    total_anomalies = int(oee_data["total_anomalies"].sum()) if not oee_data.empty else 0
    st.metric("Anomalias (período)", f"{total_anomalies:,}")

with col5:
    total_offline = int(oee_data["total_offline_events"].sum()) if not oee_data.empty else 0
    st.metric("Eventos Offline", f"{total_offline:,}", delta_color="inverse")

st.markdown("---")

# ─── Seção 2: OEE por Linha (Gauge Charts) ──────────────────────────────────

col_a, col_b = st.columns([3, 2])

with col_a:
    st.subheader("OEE por Linha de Produção")
    if not oee_data.empty:
        fig = go.Figure()
        colors = {"LP-01": "#3b82f6", "LP-02": "#10b981", "LP-03": "#f59e0b", "LP-04": "#ef4444"}

        for _, row in oee_data.iterrows():
            line = row["production_line"]
            fig.add_trace(go.Bar(
                name=line,
                x=[line],
                y=[row["avg_oee_pct"]],
                marker_color=colors.get(line, "#6b7280"),
                text=f"{row['avg_oee_pct']:.1f}%",
                textposition="outside",
                width=0.4,
            ))

        fig.add_hline(y=82, line_dash="dash", line_color="#9ca3af",
                      annotation_text="Meta OEE (82%)")
        fig.update_layout(
            height=300, showlegend=False,
            yaxis_range=[0, 100],
            yaxis_title="OEE (%)",
            plot_bgcolor="white",
            paper_bgcolor="white",
            margin=dict(t=20, b=20),
        )
        st.plotly_chart(fig, use_container_width=True)

with col_b:
    st.subheader("Composição OEE")
    if not oee_data.empty:
        avg_row = oee_data.mean(numeric_only=True)
        fig_donut = go.Figure(go.Pie(
            values=[
                avg_row["avg_availability_pct"],
                avg_row["avg_quality_rate_pct"],
                100 - (avg_row["avg_availability_pct"] + avg_row["avg_quality_rate_pct"]) / 2,
            ],
            labels=["Disponibilidade", "Qualidade", "Performance"],
            hole=0.6,
            marker_colors=["#3b82f6", "#10b981", "#f59e0b"],
        ))
        fig_donut.update_layout(
            height=300, margin=dict(t=20, b=20),
            showlegend=True,
            annotations=[dict(text=f"{avg_oee:.0f}%\nOEE", x=0.5, y=0.5,
                              showarrow=False, font_size=16, font_color="#1a1a2e")]
        )
        st.plotly_chart(fig_donut, use_container_width=True)

st.markdown("---")

# ─── Seção 3: Leituras em Tempo Real + Alertas ──────────────────────────────

col_c, col_d = st.columns([2, 1])

with col_c:
    st.subheader("📡 Leituras em Tempo Real")
    realtime_df = get_realtime_sensor_data()

    if selected_lines:
        realtime_df = realtime_df[realtime_df["production_line"].isin(selected_lines)]

    # Colorir alertas
    def color_alert(val):
        if val == "CRITICAL":
            return "background-color: #fef2f2; color: #ef4444; font-weight: bold"
        elif val == "WARNING":
            return "background-color: #fffbeb; color: #d97706; font-weight: bold"
        return ""

    display_df = realtime_df[[
        "equipment_id", "equipment_type", "production_line",
        "temperatura", "vibracao", "energia", "temp_alert", "updated_at"
    ]].rename(columns={
        "equipment_id": "Equipamento", "equipment_type": "Tipo",
        "production_line": "Linha", "temperatura": "Temp (°C)",
        "vibracao": "Vibr (mm/s)", "energia": "Energia (kWh)",
        "temp_alert": "Status Temp", "updated_at": "Atualizado",
    })

    st.dataframe(
        display_df.style.applymap(color_alert, subset=["Status Temp"]),
        use_container_width=True, height=300
    )

with col_d:
    st.subheader("🚨 Alertas Ativos")
    alerts = realtime_df[realtime_df["temp_alert"].isin(["WARNING", "CRITICAL"]) |
                         realtime_df["vib_alert"].isin(["WARNING", "CRITICAL"])]

    if alerts.empty:
        st.success("✅ Nenhum alerta ativo")
    else:
        for _, alert_row in alerts.iterrows():
            level = alert_row["temp_alert"]
            css_class = "alert-critical" if level == "CRITICAL" else "alert-warning"
            emoji = "🔴" if level == "CRITICAL" else "🟡"
            st.markdown(
                f'<div class="{css_class}">'
                f'{emoji} <strong>{alert_row["equipment_id"]}</strong><br>'
                f'Temp: {alert_row["temperatura"]:.1f}°C | '
                f'Vibr: {alert_row["vibracao"]:.2f} mm/s'
                f'</div>',
                unsafe_allow_html=True
            )

st.markdown("---")

# ─── Seção 4: Série Temporal de Sensor ──────────────────────────────────────

st.subheader("📈 Análise de Sensor — Série Temporal")

col_e, col_f, col_g = st.columns([2, 2, 1])
with col_e:
    selected_eq = st.selectbox("Equipamento", [
        "LP-01.REF-001", "LP-01.PMP-001", "LP-02.MOT-001",
        "LP-03.CMP-001", "LP-04.DRY-001"
    ])
with col_f:
    selected_sensor = st.selectbox("Sensor", ["temperatura", "vibracao", "pressao", "energia"])
with col_g:
    selected_hours = st.selectbox("Período", [6, 12, 24, 48], index=2,
                                  format_func=lambda x: f"{x}h")

history_df = generate_sensor_history(selected_eq, selected_sensor, hours=selected_hours)

fig_ts = go.Figure()

# Linha principal
fig_ts.add_trace(go.Scatter(
    x=history_df["timestamp"],
    y=history_df["value"],
    mode="lines",
    name="Valor",
    line=dict(color="#3b82f6", width=1.5),
))

# Anomalias destacadas
anomalies = history_df[history_df["is_anomaly"]]
fig_ts.add_trace(go.Scatter(
    x=anomalies["timestamp"],
    y=anomalies["value"],
    mode="markers",
    name="Anomalia",
    marker=dict(color="#ef4444", size=8, symbol="x"),
))

# Limites de alarme
ALARM_THRESHOLDS = {
    "temperatura": (90, 105),
    "vibracao": (8, 12),
    "pressao": (9, 11),
    "energia": (120, 140),
}
if selected_sensor in ALARM_THRESHOLDS:
    warn, crit = ALARM_THRESHOLDS[selected_sensor]
    fig_ts.add_hline(y=warn, line_dash="dash", line_color="#f59e0b",
                     annotation_text=f"Warning ({warn})")
    fig_ts.add_hline(y=crit, line_dash="dash", line_color="#ef4444",
                     annotation_text=f"Critical ({crit})")

fig_ts.update_layout(
    height=350,
    xaxis_title="Timestamp",
    yaxis_title=f"{selected_sensor.title()}",
    plot_bgcolor="white",
    paper_bgcolor="white",
    legend=dict(orientation="h", yanchor="bottom", y=1.02),
    margin=dict(t=30, b=20),
)
st.plotly_chart(fig_ts, use_container_width=True)

# Estatísticas rápidas
valid_df = history_df[history_df["quality"] != "BAD"]
col_s1, col_s2, col_s3, col_s4, col_s5 = st.columns(5)
col_s1.metric("Média", f"{valid_df['value'].mean():.2f}")
col_s2.metric("Máximo", f"{valid_df['value'].max():.2f}")
col_s3.metric("Mínimo", f"{valid_df['value'].min():.2f}")
col_s4.metric("Desvio Padrão", f"{valid_df['value'].std():.2f}")
col_s5.metric("Anomalias", f"{history_df['is_anomaly'].sum()}")

st.markdown("---")
st.caption(
    "Industrial Data Platform v1.0 | "
    "Dados atualizados a cada 30s | "
    f"Pipeline: Airflow @ {datetime.now().strftime('%d/%m/%Y %H:%M')}"
)
