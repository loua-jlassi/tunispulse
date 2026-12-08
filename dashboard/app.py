"""Tableau de bord TunisPulse : carte, indicateurs, alertes, pilotage du simulateur."""

from __future__ import annotations

import json
import os
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.io_utils import read_json, read_jsonl
from common.summary import summarize
from common.timeutil import parse_iso, utcnow
from common.zones import ROADS, load_zones

DATA = Path(os.environ.get("DATA_DIR", ROOT / "data"))
LIVE = DATA / "live"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MAP_STYLE = "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json"

SCENARIOS = [
    ("accident", "Accident", False),
    ("pluie", "Pluie forte", True),
    ("pollution", "Pic de pollution", False),
    ("panne_capteur", "Panne capteur", False),
    ("evenement_local", "Événement local", False),
    ("heure_de_pointe", "Heure de pointe", True),
]

st.set_page_config(page_title="TunisPulse", page_icon="🟢", layout="wide")
st.markdown(
    """
    <style>
    .block-container {padding-top: 1.1rem; padding-bottom: 2rem;}
    div[data-testid="stMetric"] {
        background: #ffffff !important;
        border: 1px solid #b7d4c6;
        border-radius: 14px;
        padding: 0.7rem 0.9rem;
    }
    div[data-testid="stMetric"] [data-testid="stMetricLabel"],
    div[data-testid="stMetric"] [data-testid="stMetricLabel"] p,
    div[data-testid="stMetric"] label {
        color: #3d4f48 !important;
    }
    div[data-testid="stMetric"] [data-testid="stMetricValue"],
    div[data-testid="stMetric"] [data-testid="stMetricValue"] div {
        color: #0B6E4F !important;
        font-weight: 700;
    }
    .tp-alert {
        border-left: 4px solid #C0392B;
        background: white;
        border-radius: 10px;
        padding: 0.55rem 0.75rem;
        margin-bottom: 0.45rem;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def age_seconds(stamp: str | None) -> float | None:
    if not stamp:
        return None
    try:
        return (utcnow() - parse_iso(stamp)).total_seconds()
    except ValueError:
        return None


def congestion_color(value) -> list[int]:
    if value is None:
        return [150, 150, 150, 170]
    value = max(0.0, min(1.0, float(value)))
    if value < 0.5:
        ratio = value / 0.5
        red, green, blue = 46 + (214 - 46) * ratio, 160 + (158 - 160) * ratio, 67 + (46 - 67) * ratio
    else:
        ratio = (value - 0.5) / 0.5
        red, green, blue = 214 + (192 - 214) * ratio, 158 + (57 - 158) * ratio, 46 + (43 - 46) * ratio
    return [int(red), int(green), int(blue), 215]


def send_control(payload: dict) -> tuple[bool, str]:
    try:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            request_timeout_ms=5000,
        )
        producer.send("control", payload)
        producer.flush(5)
        producer.close()
        return True, ""
    except Exception as exc:
        return False, str(exc)


def series_frame(rows: list[dict], zone: str, field: str) -> pd.DataFrame:
    selected = rows if zone == "Toutes" else [row for row in rows if row.get("zone") == zone]
    if not selected:
        return pd.DataFrame(columns=["ts", field])
    frame = pd.DataFrame(selected)
    if field not in frame.columns:
        return pd.DataFrame(columns=["ts", field])
    frame["ts"] = pd.to_datetime(frame["ts"], utc=True, errors="coerce")
    frame[field] = pd.to_numeric(frame[field], errors="coerce")
    frame = frame.dropna(subset=["ts", field])
    if frame.empty:
        return frame
    frame["minute"] = frame["ts"].dt.floor("min")
    grouped = frame.groupby("minute", as_index=False)[field].mean()
    return grouped.rename(columns={"minute": "ts"})


def render_sidebar() -> None:
    zones = load_zones()
    latest = read_json(LIVE / "latest.json", default={}) or {}
    metrics = read_json(ROOT / "models" / "metrics.json", default={}) or {}
    with st.sidebar:
        st.header("Filtres")
        st.selectbox("Zone", ["Toutes"] + [zone["name"] for zone in zones], key="zone_filter")
        st.selectbox(
            "Type d'alerte",
            ["Tous", "accident", "pollution", "panne_capteur", "evenement_local", "anomalie"],
            key="alert_filter",
        )
        st.checkbox("Afficher le PM2.5", value=False, key="show_pm")
        st.header("Pilotage du simulateur")
        target = st.selectbox("Zone du scénario", [item["name"] for item in zones], index=1, key="scenario_zone")
        duration = st.slider("Durée (secondes)", 60, 600, 180, step=30)
        tick = st.slider("Intervalle entre relevés (s)", 0.5, 5.0, float(latest.get("tick_seconds") or 2.0), step=0.5)
        for kind, label, citywide in SCENARIOS:
            if st.button(label, use_container_width=True, key=f"btn_{kind}"):
                payload = {
                    "action": "start",
                    "scenario": kind,
                    "zone": "*" if citywide else target,
                    "duration_sec": int(duration),
                }
                ok, error = send_control(payload)
                if ok:
                    where = "tout le Grand Tunis" if citywide else target
                    st.success(f"{label} déclenché sur {where}.")
                else:
                    st.error(f"Kafka injoignable : {error}")
        col_a, col_b = st.columns(2)
        with col_a:
            if st.button("Arrêter", use_container_width=True):
                ok, error = send_control({"action": "stop_all"})
                st.success("Scénarios arrêtés.") if ok else st.error(error)
        with col_b:
            if st.button("Débit", use_container_width=True):
                ok, error = send_control({"action": "set_rate", "tick_seconds": tick})
                st.success(f"Relevé toutes les {tick:.1f} s.") if ok else st.error(error)
        st.caption(f"Graine du simulateur : {latest.get('seed', '—')}. Pluie et heure de pointe s'appliquent à toutes les zones.")
        if metrics.get("prediction"):
            pred = metrics["prediction"]
            st.header("Modèles (jeu de test)")
            st.write(
                f"Prévision XGBoost : MAE {pred['mae']} contre {pred['baseline_mae']} pour la baseline. "
                f"RMSE {pred['rmse']} contre {pred['baseline_rmse']}."
            )
            anomaly = metrics.get("anomaly") or {}
            if anomaly:
                st.write(
                    f"Anomalies : précision {anomaly.get('precision')}, rappel {anomaly.get('recall')}, "
                    f"F1 {anomaly.get('f1')}."
                )


@st.fragment(run_every=timedelta(seconds=3))
def live() -> None:
    zones = load_zones()
    latest = read_json(LIVE / "latest.json", default={}) or {}
    scored = read_json(LIVE / "scored.json", default={}) or {}
    health_sim = read_json(LIVE / "health_simulator.json", default={}) or {}
    health_spark = read_json(LIVE / "health_spark.json", default={}) or {}
    windows = read_json(LIVE / "windows_latest.json", default={}) or {}
    by_name = {item["zone"]: item for item in latest.get("zones", [])}
    spark_fresh = (age_seconds(scored.get("updated_at")) or 999) < 30
    predictions = scored.get("zones") or {} if spark_fresh else {}
    zone = st.session_state.get("zone_filter", "Toutes")
    alert_type = st.session_state.get("alert_filter", "Tous")
    show_pm = st.session_state.get("show_pm", False)

    st.title("TunisPulse")
    st.caption("Supervision temps réel du trafic et de la qualité de l'air — Grand Tunis")

    points = []
    for zone_info in zones:
        current = by_name.get(zone_info["name"], {})
        congestion = current.get("congestion")
        prediction = None
        if spark_fresh:
            prediction = (predictions.get(zone_info["name"]) or {}).get("prediction")
        points.append(
            {
                "zone": zone_info["name"],
                "lat": zone_info["lat"],
                "lon": zone_info["lon"],
                "congestion": congestion,
                "prediction": prediction,
                "speed": current.get("avg_speed_kmh"),
                "vehicles": current.get("vehicle_count"),
                "pm25": current.get("pm25"),
                "rain": current.get("rain_mm"),
                "temp": current.get("temp_c"),
                "scenarios": ", ".join(current.get("scenarios") or []) or "—",
                "color": congestion_color(congestion),
                "pred_color": congestion_color(prediction) if prediction is not None else [80, 80, 80, 40],
            }
        )
    visible = points if zone == "Toutes" else [item for item in points if item["zone"] == zone]
    measured = [item for item in visible if item["speed"] is not None]
    mean_speed = sum(item["speed"] for item in measured) / len(measured) if measured else None
    mean_vehicles = sum(item["vehicles"] or 0 for item in measured) / len(measured) if measured else None
    pm_values = [item["pm25"] for item in visible if item["pm25"] is not None]
    mean_pm = sum(pm_values) / len(pm_values) if pm_values else None
    alerts = read_jsonl(LIVE / "alerts.jsonl", limit=400)
    if zone != "Toutes":
        alerts = [item for item in alerts if item.get("zone") == zone]
    if alert_type != "Tous":
        alerts = [item for item in alerts if item.get("type") == alert_type]
    recent_alerts = []
    for item in alerts:
        age = age_seconds(item.get("ts"))
        if age is not None and age <= 180:
            recent_alerts.append(item)

    latency = health_spark.get("latency_ms")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Vitesse moyenne", "—" if mean_speed is None else f"{mean_speed:.0f} km/h")
    c2.metric("Véhicules / zone", "—" if mean_vehicles is None else f"{mean_vehicles:.0f}")
    c3.metric("PM2.5", "—" if mean_pm is None else f"{mean_pm:.0f} µg/m³")
    c4.metric("Alertes actives", str(len(recent_alerts)))
    c5.metric("Latence scoring", "—" if latency is None else f"{latency} ms")

    sim_age = age_seconds(health_sim.get("updated_at"))
    spark_age = age_seconds(health_spark.get("updated_at"))
    sim_ok = sim_age is not None and sim_age < 8
    spark_ok = spark_age is not None and spark_age < 25
    st.caption(
        f"Simulateur {'en ligne' if sim_ok else 'en attente'}"
        f" · Spark {'en ligne' if spark_ok else 'en attente'}"
        f" · messages publiés {latest.get('published', 0)}"
        f" · scénarios actifs {len(latest.get('scenarios') or [])}"
    )

    road_rows = []
    lookup = {item["zone"]: item for item in points}
    by_id = {zone_info["id"]: zone_info for zone_info in zones}
    for left, right in ROADS:
        a = by_id[left]
        b = by_id[right]
        ca = lookup[a["name"]].get("congestion")
        cb = lookup[b["name"]].get("congestion")
        values = [value for value in (ca, cb) if value is not None]
        tone = sum(values) / len(values) if values else None
        road_rows.append({"path": [[a["lon"], a["lat"]], [b["lon"], b["lat"]]], "color": congestion_color(tone)})

    deck = pdk.Deck(
        map_style=MAP_STYLE,
        initial_view_state=pdk.ViewState(latitude=36.825, longitude=10.22, zoom=10.15, pitch=0),
        layers=[
            pdk.Layer(
                "PathLayer",
                data=road_rows,
                get_path="path",
                get_color="color",
                width_min_pixels=4,
                pickable=False,
            ),
            pdk.Layer(
                "ScatterplotLayer",
                data=points,
                get_position="[lon, lat]",
                get_fill_color="pred_color",
                get_radius=1100,
                opacity=0.25,
                pickable=False,
            ),
            pdk.Layer(
                "ScatterplotLayer",
                data=points,
                get_position="[lon, lat]",
                get_fill_color="color",
                get_radius=650,
                pickable=True,
                stroked=True,
                get_line_color=[255, 255, 255],
                line_width_min_pixels=1,
            ),
            pdk.Layer(
                "TextLayer",
                data=points,
                get_position="[lon, lat]",
                get_text="zone",
                get_size=14,
                get_color=[28, 36, 33],
                get_alignment_baseline="bottom",
                get_pixel_offset=[0, -16],
            ),
        ],
        tooltip={
            "text": "{zone}\nCongestion {congestion}\nPrévision +15 min {prediction}\nVitesse {speed} km/h\nPM2.5 {pm25}\nScénario {scenarios}"
        },
    )
    st.pydeck_chart(deck, use_container_width=True)
    st.caption("Vert : fluide · orange : chargé · rouge : saturé · gris : capteur muet. Le halo est la prévision à +15 min.")

    actual_rows = read_jsonl(LIVE / "actuals.jsonl", limit=8000)
    pred_rows = read_jsonl(LIVE / "predictions.jsonl", limit=8000)
    actual = series_frame(actual_rows, zone, "congestion")
    forecast = series_frame(pred_rows, zone, "prediction")
    chart_col, alert_col = st.columns([1.35, 0.85])
    with chart_col:
        figure = go.Figure()
        if not actual.empty:
            figure.add_trace(
                go.Scatter(
                    x=actual["ts"],
                    y=actual["congestion"],
                    name="Congestion réelle",
                    line={"color": "#0B6E4F", "width": 2.4},
                )
            )
        if not forecast.empty:
            figure.add_trace(
                go.Scatter(
                    x=forecast["ts"],
                    y=forecast["prediction"],
                    name="Prévision pour cet instant",
                    line={"color": "#C0392B", "width": 2.2, "dash": "dash"},
                )
            )
        if show_pm:
            pm = series_frame(actual_rows, zone, "pm25")
            if not pm.empty:
                figure.add_trace(
                    go.Scatter(x=pm["ts"], y=pm["pm25"] / 150, name="PM2.5 (échelle 0–1)", line={"color": "#1F4E79", "width": 1.5})
                )
        figure.update_layout(
            height=360,
            margin={"l": 10, "r": 10, "t": 30, "b": 10},
            legend={"orientation": "h"},
            yaxis_title="Indice de congestion",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="white",
            title="Réel et prévision à +15 min",
        )
        st.plotly_chart(figure, use_container_width=True)
        detail = visible[0] if zone != "Toutes" and visible else None
        if detail:
            st.write(
                f"**{detail['zone']}** — vitesse {detail['speed'] if detail['speed'] is not None else 'n/a'} km/h, "
                f"véhicules {detail['vehicles'] if detail['vehicles'] is not None else 'n/a'}, "
                f"pluie {detail['rain'] if detail['rain'] is not None else 0} mm, "
                f"température {detail['temp'] if detail['temp'] is not None else 'n/a'} °C, "
                f"scénario {detail['scenarios']}."
            )
    with alert_col:
        st.subheader("Alertes")
        if not recent_alerts and not alerts:
            st.info("Aucune alerte pour ce filtre.")
        shown = list(reversed(recent_alerts[-8:] or alerts[-8:]))
        for item in shown:
            st.markdown(
                f"<div class='tp-alert'><strong>{item.get('gravite', '').upper()} · {item.get('type')}</strong><br>"
                f"{item.get('message')}<br><span style='color:#667'>{item.get('ts')}</span></div>",
                unsafe_allow_html=True,
            )
        st.write(summarize(visible, recent_alerts))
        st.caption("Résumé déterministe calculé sur les agrégats affichés, sans LLM externe.")

    if windows.get("windows"):
        with st.expander("Agrégats Spark (fenêtre glissante 5 min, pas 1 min)"):
            st.dataframe(pd.DataFrame(windows["windows"]), use_container_width=True, hide_index=True)
    joined = DATA / "agg" / "joined"
    if joined.exists():
        parquet_files = list(joined.rglob("*.parquet"))
        if parquet_files:
            st.caption(f"Jointure Spark écrite : {len(parquet_files)} fichier(s) Parquet dans data/agg/joined.")


render_sidebar()
live()
