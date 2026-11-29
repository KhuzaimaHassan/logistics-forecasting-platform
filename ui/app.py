"""Streamlit user interface for the NYC Logistics Demand & ETA Forecasting Platform.

Features:
- Ops Copilot tab: conversational assistant calling FastAPI POST /agent/chat.
- Surfaces actual provider metadata and explicitly unavailable cloud-agent states.
- Interactive quick-action prompt chips for common operational questions.
- Metadata inspection for lookup count, sources cited, execution latency, and turn status.
- Live Map and Pipeline Observability tabs for Phase 8 extension.
"""

import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
import streamlit as st
import streamlit.components.v1 as components

# Streamlit Cloud executes this file from ``ui/``. Add the repository root so
# the shared platform response policy can be imported without changing cwd.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from src.agents.guardrails import validate_generated_response  # noqa: E402

# Configure page settings
st.set_page_config(
    page_title="NYC Logistics Ops Copilot",
    page_icon="🚖",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Constants & Configuration
FASTAPI_DEFAULT_URL = os.getenv("FASTAPI_URL", "http://localhost:8000")
REQUEST_TIMEOUT_SECONDS = 90
API_TIMEOUT = (5, REQUEST_TIMEOUT_SECONDS)


# ---------------------------------------------------------------------------
# API Client Helpers
# ---------------------------------------------------------------------------


def check_backend_health(base_url: str) -> Dict[str, Any]:
    """Check health and dependencies of the FastAPI serving backend."""
    url = f"{base_url.rstrip('/')}/health"
    try:
        resp = requests.get(url, timeout=API_TIMEOUT)
        if resp.status_code == 200:
            return {"healthy": True, "data": resp.json()}
        return {
            "healthy": False,
            "error": f"HTTP {resp.status_code}: {resp.text[:100]}",
        }
    except Exception as exc:
        return {"healthy": False, "error": str(exc)}


def send_chat_query(
    base_url: str,
    query: str,
    conversation_id: Optional[str] = None,
    history: Optional[List[Dict[str, str]]] = None,
) -> Dict[str, Any]:
    """Submit a conversational query to POST /agent/chat."""
    url = f"{base_url.rstrip('/')}/agent/chat"
    payload = {
        "query": query,
        "conversation_id": conversation_id,
        "history": history,
    }
    t0 = time.perf_counter()
    try:
        # Server-side secret; never included in browser URLs or rendered text.
        headers = {"X-Agent-Key": os.getenv("AGENT_API_KEY", "")}
        resp = requests.post(url, json=payload, headers=headers, timeout=API_TIMEOUT)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status_code == 200:
            data = resp.json()
            data.setdefault("latency_ms", round(elapsed_ms, 2))
            return {"success": True, "data": data}
        return {
            "success": False,
            "error": f"Backend returned HTTP {resp.status_code}: {resp.text}",
        }
    except requests.exceptions.Timeout:
        return {
            "success": False,
            "error": f"Query timed out after {REQUEST_TIMEOUT_SECONDS}s.",
        }
    except Exception as exc:
        return {"success": False, "error": f"Failed to connect to backend: {exc}"}


def get_pipeline_status(base_url: str) -> Dict[str, Any]:
    """Query GET /pipeline/status for orchestration run history."""
    url = f"{base_url.rstrip('/')}/pipeline/status"
    try:
        resp = requests.get(url, timeout=5.0)
        if resp.status_code == 200:
            return {"success": True, "data": resp.json()}
        return {"success": False, "error": f"HTTP {resp.status_code}"}
    except Exception as exc:
        return {"success": False, "error": str(exc)}


def get_monitoring_reports(
    base_url: str,
    report_type: Optional[str] = None,
    limit: int = 20,
) -> Dict[str, Any]:
    """Query GET /monitoring/reports for recent Evidently AI drift and performance reports."""
    url = f"{base_url.rstrip('/')}/monitoring/reports"
    params: Dict[str, Any] = {"limit": limit}
    if report_type:
        params["report_type"] = report_type
    try:
        resp = requests.get(url, params=params, timeout=5.0)
        if resp.status_code == 200:
            return {"success": True, "data": resp.json()}
        return {
            "success": False,
            "error": f"HTTP {resp.status_code}: {resp.text[:100]}",
        }
    except Exception as exc:
        err_msg = str(exc) or exc.__class__.__name__
        return {"success": False, "error": err_msg}


def get_monitoring_report_html(base_url: str, report_id: str) -> Optional[str]:
    """Retrieve full interactive Evidently HTML report from backend or local filesystem."""
    url = f"{base_url.rstrip('/')}/monitoring/reports/{report_id}/html"
    try:
        resp = requests.get(url, timeout=10.0)
        if resp.status_code == 200:
            return resp.text
    except Exception:
        pass

    # Fallback to local artifacts directory if running co-located
    local_candidates = [
        Path("artifacts/monitoring_reports") / f"{report_id}.html",
        (
            Path(__file__).resolve().parent.parent
            / "artifacts"
            / "monitoring_reports"
            / f"{report_id}.html"
        ),
    ]
    for p in local_candidates:
        if p.exists():
            try:
                return p.read_text(encoding="utf-8")
            except Exception:
                pass
    return None


# ---------------------------------------------------------------------------
# Sidebar Navigation & Platform Status
# ---------------------------------------------------------------------------


def choose_agent_examples(cloud_mode, zones, observations):
    """Offer only observed cloud entities; preserve the full-stack local examples."""
    if not cloud_mode:
        return 161, "161_236"
    available = sorted(
        z["zone_id"] for z in zones if z.get("has_observed_features", False)
    )
    zone = 74 if 74 in available else (available[0] if available else None)
    corridors = observations.get("available_corridors", [])
    corridor = (
        "75_237" if "75_237" in corridors else (corridors[0] if corridors else None)
    )
    return zone, corridor


def main():
    # Scope layout rules with Streamlit test IDs, avoiding generated class names.
    st.markdown(
        f"<style>{Path(__file__).with_name('responsive.css').read_text()}</style>",
        unsafe_allow_html=True,
    )
    with st.sidebar:
        st.title("🚖 Logistics Platform")
        st.caption("NYC TLC Demand & ETA Forecasting")

        st.markdown("---")
        st.subheader("🔌 Backend Service")

        api_url = st.text_input(
            "FastAPI Service URL",
            value=FASTAPI_DEFAULT_URL,
            help="Base URL for FastAPI serving container or reverse proxy.",
        )

        # Health check status indicator
        health = check_backend_health(api_url)
        if health["healthy"]:
            h_data = health["data"]
            models_loaded = h_data.get("models", {})
            status_label = h_data.get("status", "ok").upper()
            st.success(f"● Serving Online ({status_label})")
            with st.expander("Model Registry Status", expanded=False):
                for m_name, m_info in models_loaded.items():
                    st.write(
                        f"**{m_name}**: Version `{m_info.get('version')}` (`{m_info.get('stage')}`)"
                    )
        else:
            st.error(f"● Serving Offline: {health.get('error')}")
            st.caption("Ensure FastAPI container or local dev server is running.")

        st.markdown("---")
        try:
            deployment_response = requests.get(
                f"{api_url.rstrip('/')}/deployment/status", timeout=API_TIMEOUT
            )
            deployment_response.raise_for_status()
            deployment = deployment_response.json()
        except (requests.RequestException, ValueError):
            deployment = {}
        cloud_mode = deployment.get("mode") == "scheduled"
        zones = []
        zones_error = False
        if deployment:
            try:
                zones_response = requests.get(
                    f"{api_url.rstrip('/')}/zones", timeout=API_TIMEOUT
                )
                zones_response.raise_for_status()
                zones = zones_response.json().get("zones", [])
            except (requests.RequestException, ValueError):
                zones_error = True
        example_zone, example_corridor = choose_agent_examples(
            cloud_mode, zones, deployment.get("observations", {})
        )
        agent_available = bool(deployment.get("agent_enabled")) and (
            not cloud_mode or bool(os.getenv("AGENT_API_KEY"))
        )
        st.subheader("🛡️ Agent Architecture")
        st.markdown("""
            - **Framework**: LangGraph stategraph
            - **Supported providers**: API-configured Groq or Gemini
            - **Security Boundary**: Read-only tool allowlist (ADR-023)
            """)
        if cloud_mode:
            st.caption(
                "Cloud responses require a live provider; mock responses are disabled."
            )
        if not agent_available:
            st.info(
                "Ops Copilot is unavailable until agent access and a live provider are configured."
            )

        st.markdown("---")
        if st.button("🗑️ Clear Chat History", use_container_width=True):
            st.session_state["messages"] = []
            st.session_state["conversation_id"] = None
            st.rerun()

    # ---------------------------------------------------------------------------
    # Main Content & Multi-Tab View
    # ---------------------------------------------------------------------------

    st.title("NYC Logistics Forecasting Platform")
    st.markdown(
        "Forecasts for a bounded historical NYC TLC sample with scheduled Kafka processing."
        if cloud_mode
        else "NYC taxi demand and corridor ETA forecasting with platform observability."
    )

    tab_copilot, tab_map, tab_pipeline, tab_monitoring = st.tabs(
        [
            "🤖 Copilot",
            "🗺️ Forecasts & Map",
            "📈 Pipeline",
            "📉 Monitoring",
        ]
    )

    # ---------------------------------------------------------------------------
    # TAB 1: LangGraph Ops Copilot
    # ---------------------------------------------------------------------------

    with tab_copilot:
        st.subheader("Ops Copilot — Conversational Platform Observability")
        st.caption(
            "Ask operational questions regarding zone demand, corridor ETAs, model promotion safety gates, or pipeline execution health."
        )

        # Initialize conversational state
        if "messages" not in st.session_state:
            st.session_state["messages"] = []
        if "conversation_id" not in st.session_state:
            st.session_state["conversation_id"] = None

        # Quick-Action Prompt Chips
        st.markdown("**Quick Operational Queries:**")
        col1, col2, col3, col4, col5 = st.columns(5)
        quick_query = None

        with col1:
            if st.button(
                (
                    f"🚕 Zone {example_zone} Features"
                    if example_zone
                    else "🚕 Zone unavailable"
                ),
                use_container_width=True,
                disabled=not agent_available or example_zone is None,
            ):
                quick_query = (
                    f"What is the observed feature state for zone {example_zone}?"
                )
        with col2:
            if st.button(
                (
                    f"⏱️ Corridor {example_corridor.replace('_', ' → ')}"
                    if example_corridor
                    else "⏱️ Corridor unavailable"
                ),
                use_container_width=True,
                disabled=not agent_available or example_corridor is None,
            ):
                quick_query = (
                    f"What is the observed feature state for corridor {example_corridor}? "
                    "Use the Forecasts & Map tab for the trained model ETA."
                )
        with col3:
            if st.button(
                "🔄 Retraining Status",
                use_container_width=True,
                disabled=not agent_available,
            ):
                quick_query = "Did the model retraining pipeline run this week?"
        with col4:
            if st.button(
                "📉 Drift Alerts",
                use_container_width=True,
                disabled=not agent_available,
            ):
                quick_query = "Have any feature drift or model performance decay alerts been detected recently?"
        with col5:
            if st.button(
                "📋 Promotion Policy",
                use_container_width=True,
                disabled=not agent_available,
            ):
                quick_query = (
                    "What checks must a candidate model pass before promotion? "
                    "Cite the relevant repository documentation."
                )

        # Render conversational message thread
        for msg in st.session_state["messages"]:
            with st.chat_message(msg["role"]):
                visible_content = msg["content"]
                if msg["role"] == "assistant":
                    response_is_safe, _ = validate_generated_response(visible_content)
                    if not response_is_safe:
                        visible_content = (
                            "[GUARDRAIL] This earlier response was hidden because it "
                            "did not meet the current scope and disclosure rules."
                        )
                st.markdown(visible_content)
                if msg.get("metadata"):
                    meta = msg["metadata"]
                    prov = meta.get("provider", "unknown")
                    model = meta.get("model_name", "unknown")
                    lat = meta.get("latency_ms", 0.0)
                    status = meta.get("status", "success")

                    # Metrics badges
                    badge_col1, badge_col2, badge_col3 = st.columns([2, 1, 1])
                    with badge_col1:
                        st.caption(f"🧠 **Provider**: `{prov}` (`{model}`)")
                    with badge_col2:
                        st.caption(f"⚡ **Latency**: `{lat:.1f}ms`")
                    with badge_col3:
                        status_badge = "🟢 OK" if status == "success" else "🟡 Guarded"
                        st.caption(f"Status: **{status_badge}**")

                    # Show a count only; internal tool identities stay private.
                    tool_count = int(
                        meta.get("tool_count", len(meta.get("tools_used", [])))
                    )
                    sources = meta.get("sources", [])
                    if tool_count or sources:
                        with st.expander(
                            f"🔍 Inspect Lookups ({tool_count}) & Citations ({len(sources)})",
                            expanded=False,
                        ):
                            if tool_count:
                                st.write(
                                    f"**Read-only lookups performed**: {tool_count}"
                                )
                            if sources:
                                st.write(
                                    f"**Data Sources Cited**: {', '.join([f'`{s}`' for s in sources])}"
                                )

        # Chat Input Box
        user_input = st.chat_input(
            "Ask Ops Copilot about observed features, recent predictions, pipelines or drift...",
            disabled=not agent_available,
        )
        prompt_to_submit = quick_query or user_input

        if prompt_to_submit:
            # Append and display user message
            st.session_state["messages"].append(
                {"role": "user", "content": prompt_to_submit}
            )
            with st.chat_message("user"):
                st.markdown(prompt_to_submit)

            # Query backend and display response
            with st.chat_message("assistant"):
                with st.spinner("Ops Copilot analyzing live state..."):
                    resp = send_chat_query(
                        base_url=api_url,
                        query=prompt_to_submit,
                        conversation_id=st.session_state["conversation_id"],
                    )

                if resp["success"]:
                    data = resp["data"]
                    answer = data.get("response", "")
                    st.session_state["conversation_id"] = data.get(
                        "conversation_id", st.session_state["conversation_id"]
                    )

                    st.markdown(answer)

                    meta = {
                        "provider": data.get("provider", "unknown"),
                        "model_name": data.get("model_name", "unknown"),
                        "latency_ms": data.get("latency_ms", 0.0),
                        "status": data.get("status", "success"),
                        "tool_count": data.get("tool_count", 0),
                        "sources": data.get("sources", []),
                    }

                    # Metrics badges
                    badge_col1, badge_col2, badge_col3 = st.columns([2, 1, 1])
                    with badge_col1:
                        st.caption(
                            f"🧠 **Provider**: `{meta['provider']}` (`{meta['model_name']}`)"
                        )
                    with badge_col2:
                        st.caption(f"⚡ **Latency**: `{meta['latency_ms']:.1f}ms`")
                    with badge_col3:
                        status_badge = (
                            "🟢 OK" if meta["status"] == "success" else "🟡 Guarded"
                        )
                        st.caption(f"Status: **{status_badge}**")

                    if meta["tool_count"] or meta["sources"]:
                        with st.expander(
                            f"🔍 Inspect Lookups ({meta['tool_count']}) & Citations ({len(meta['sources'])})",
                            expanded=False,
                        ):
                            if meta["tool_count"]:
                                st.write(
                                    f"**Read-only lookups performed**: {meta['tool_count']}"
                                )
                            if sources_list := meta["sources"]:
                                st.write(
                                    f"**Data Sources Cited**: {', '.join([f'`{s}`' for s in sources_list])}"
                                )

                    st.session_state["messages"].append(
                        {"role": "assistant", "content": answer, "metadata": meta}
                    )
                else:
                    err_msg = f"⚠️ Ops Copilot connection failed: {resp.get('error')}"
                    st.error(err_msg)
                    st.session_state["messages"].append(
                        {"role": "assistant", "content": err_msg, "metadata": None}
                    )

            if quick_query:
                st.rerun()

    # ---------------------------------------------------------------------------
    # TAB 2: Live Forecasts & Map (Phase 8 Preview)
    # ---------------------------------------------------------------------------

    with tab_map:
        st.subheader("Demand forecasts & corridor ETA")
        st.info(
            "Scheduled historical data. Forecast counts describe a bounded TLC sample, not total NYC demand. Prediction time does not imply live observations."
        )
        st.caption(
            "Free API hosting may take a few minutes to wake up. Retry after a temporary unavailable response."
        )
        try:
            if not deployment:
                raise ValueError("Deployment metadata is unavailable")
            observations = deployment.get("observations", {})
            st.write(deployment.get("data_source", ""))
            st.write(
                f"Observed period: {observations.get('observation_start', 'unavailable')} → {observations.get('observation_end', 'unavailable')}"
            )
            st.caption(
                f"Last successful feature materialization: {observations.get('feature_materialized_at') or 'not recorded yet'}"
            )
            if zones_error:
                raise ValueError("Observed zone metadata is unavailable")
            labels = {
                z["zone_id"]: f"{z['zone_id']} · {z['zone_name']}"
                for z in zones
                if z.get("has_observed_features", True)
            }
            chosen_zones = st.multiselect(
                "Demand zones",
                list(labels),
                default=[z for z in [74, 75, 166] if z in labels],
                format_func=labels.get,
                max_selections=50,
            )
            if st.button("Predict next-hour demand", disabled=not chosen_zones):
                st.session_state.pop("demand_forecast", None)
                with st.spinner("Requesting trained-model demand forecasts…"):
                    result = requests.post(
                        f"{api_url.rstrip('/')}/predict/demand/batch",
                        json={"zone_ids": chosen_zones, "horizon_minutes": 60},
                        timeout=API_TIMEOUT,
                    )
                result.raise_for_status()
                payload = result.json()
                predictions = payload.get("predictions", [])
                if not predictions:
                    st.warning("API returned no forecast rows.")
                else:
                    st.session_state["demand_forecast"] = {
                        "api_url": api_url,
                        "zone_ids": chosen_zones,
                        "payload": payload,
                    }
            saved_demand = st.session_state.get("demand_forecast", {})
            if (
                saved_demand.get("api_url") == api_url
                and saved_demand.get("zone_ids") == chosen_zones
            ):
                payload = saved_demand["payload"]
                predictions = payload["predictions"]
                st.caption(
                    f"Model v{payload.get('model_version')} · scored at {payload.get('as_of')}"
                )
                import pandas as pd
                import pydeck as pdk

                frame = pd.DataFrame(predictions)
                st.dataframe(
                    frame,
                    hide_index=True,
                    column_order=[
                        "zone_id",
                        "predicted_pickups",
                        "data_as_of",
                        "horizon_minutes",
                        "status",
                    ],
                    column_config={
                        "zone_id": "Taxi zone",
                        "predicted_pickups": st.column_config.NumberColumn(
                            "Next-hour sample pickups", format="%.2f"
                        ),
                        "data_as_of": "Feature observation (UTC)",
                        "horizon_minutes": "Horizon (min)",
                        "status": "Status",
                    },
                )
                locations = pd.DataFrame(zones)
                mapped = frame.merge(locations, on="zone_id", how="inner").dropna(
                    subset=["lat", "lon"]
                )
                mapped["radius"] = 100 + mapped["predicted_pickups"].clip(lower=0) * 50
                st.pydeck_chart(
                    pdk.Deck(
                        map_style=None,
                        initial_view_state=pdk.ViewState(
                            latitude=40.75, longitude=-73.95, zoom=10
                        ),
                        layers=[
                            pdk.Layer(
                                "ScatterplotLayer",
                                data=mapped,
                                get_position="[lon, lat]",
                                get_radius="radius",
                                get_fill_color=[30, 130, 200, 170],
                                pickable=True,
                            )
                        ],
                        tooltip={
                            "text": "{zone_name}: {predicted_pickups} sample pickups in next hour"
                        },
                    )
                )
            corridors = observations.get("available_corridors", [])
            if corridors:
                corridor = st.selectbox("Materialized corridor", corridors)
                if st.button("Predict corridor ETA"):
                    st.session_state.pop("eta_forecast", None)
                    origin, destination = corridor.split("_")
                    with st.spinner("Requesting a trained-model corridor ETA…"):
                        result = requests.get(
                            f"{api_url.rstrip('/')}/predict/eta",
                            params={"origin": int(origin), "dest": int(destination)},
                            timeout=API_TIMEOUT,
                        )
                    result.raise_for_status()
                    st.session_state["eta_forecast"] = {
                        "api_url": api_url,
                        "corridor": corridor,
                        "payload": result.json(),
                    }
                saved_eta = st.session_state.get("eta_forecast", {})
                if (
                    saved_eta.get("api_url") == api_url
                    and saved_eta.get("corridor") == corridor
                ):
                    eta = saved_eta["payload"]
                    st.metric(
                        "Estimated trip duration",
                        f"{eta['predicted_duration_minutes']:.1f} minutes",
                    )
                    st.json(eta)
            else:
                st.info("No materialized corridors yet. Run the bootstrap pipeline.")
        except (requests.RequestException, ValueError, KeyError) as exc:
            st.warning(
                f"Forecast service is temporarily unavailable ({type(exc).__name__}). Retry after the API wakes, or check pipeline status."
            )

    # ---------------------------------------------------------------------------
    # TAB 3: Pipeline Observability (Phase 8 Preview)
    # ---------------------------------------------------------------------------

    with tab_pipeline:
        st.subheader("Pipeline & Model Observability")
        st.caption(
            "Recorded pipeline execution results. Manual runs do not prove that a recurring schedule has executed."
        )

        pipe_info = get_pipeline_status(api_url)
        if pipe_info["success"]:
            p_data = pipe_info["data"]
            overall = p_data.get("status", "empty").upper()
            runs = p_data.get("latest_runs", [])
            st.metric("Orchestration Health", overall, f"{len(runs)} recent runs")

            if runs:
                st.markdown("### Recent Pipeline Runs (`warehouse.pipeline_runs`)")
                import pandas as pd

                df_runs = pd.DataFrame(runs)
                st.dataframe(df_runs, use_container_width=True)
            else:
                st.info(
                    "No pipeline run records currently recorded in `warehouse.pipeline_runs`."
                )
        else:
            st.warning(f"Could not retrieve pipeline status: {pipe_info.get('error')}")

    # ---------------------------------------------------------------------------
    # TAB 4: Model Monitoring (Evidently AI Drift & Performance)
    # ---------------------------------------------------------------------------

    with tab_monitoring:
        st.subheader("Evidently AI Model & Data Drift Observability")
        st.caption(
            "Scheduled evaluation of observed historical sample features, predictions, and model performance (ADR-026)."
        )

        mon_data_res = get_monitoring_reports(api_url, limit=20)
        if mon_data_res["success"]:
            m_payload = mon_data_res["data"]
            reports_list = m_payload.get("reports", [])
            has_active_alerts = m_payload.get("has_active_alerts", False)

            # 1. High-Level Scorecards Row
            st.markdown("### High-Level Drift & Performance Scorecards")
            card_col1, card_col2, card_col3 = st.columns(3)

            latest_data_drift = next(
                (r for r in reports_list if r["report_type"] == "data_drift"), None
            )
            latest_pred_drift = next(
                (r for r in reports_list if r["report_type"] == "prediction_drift"),
                None,
            )
            latest_perf_decay = next(
                (r for r in reports_list if r["report_type"] == "performance_decay"),
                None,
            )

            with card_col1:
                if latest_data_drift:
                    is_drift = latest_data_drift.get("drift_detected", False)
                    share = latest_data_drift.get("drift_share")
                    share_pct = f"{share * 100:.1f}%" if share is not None else "N/A"
                    drifted_cols = latest_data_drift.get("number_of_drifted_columns", 0)
                    tot_cols = latest_data_drift.get("number_of_columns", 0)
                    badge = "🔴 Drift Detected" if is_drift else "🟢 Normal"
                    st.metric(
                        "Feature Data Drift",
                        badge,
                        f"{share_pct} share ({drifted_cols}/{tot_cols} cols)",
                    )
                else:
                    st.metric("Feature Data Drift", "⚪ No Data", "Awaiting flow run")

            with card_col2:
                if latest_pred_drift:
                    is_drift = latest_pred_drift.get("drift_detected", False)
                    badge = "🔴 Drift Detected" if is_drift else "🟢 Normal"
                    pred_metrics = latest_pred_drift.get("summary_json", {}).get(
                        "metrics", []
                    )
                    p_score = next(
                        (
                            m.get("drift_score")
                            for m in pred_metrics
                            if m.get("drift_score") is not None
                        ),
                        None,
                    )
                    subtext = (
                        f"Drift score: {p_score:.4f}"
                        if p_score is not None
                        else "See report"
                    )
                    st.metric("Prediction Drift", badge, subtext)
                else:
                    st.metric("Prediction Drift", "⚪ No Data", "Awaiting flow run")

            with card_col3:
                if latest_perf_decay:
                    is_decay = latest_perf_decay.get("drift_detected", False)
                    badge = "🔴 Performance Decay" if is_decay else "🟢 Normal"
                    perf_metrics = latest_perf_decay.get("summary_json", {}).get(
                        "metrics", []
                    )
                    mae_m = next(
                        (
                            m
                            for m in perf_metrics
                            if str(m.get("metric_name", "")).lower() == "mae"
                        ),
                        None,
                    )
                    if mae_m and mae_m.get("current_value") is not None:
                        curr_mae = mae_m.get("current_value")
                        ref_mae = mae_m.get("reference_value", 0.0)
                        decay_rat = mae_m.get("decay_ratio", 0.0)
                        subtext = f"MAE {curr_mae:.2f} vs Base {ref_mae:.2f} (+{decay_rat*100:.1f}%)"
                    else:
                        subtext = "Evaluated"
                    st.metric("Model MAE Decay", badge, subtext)
                else:
                    st.metric("Model MAE Decay", "⚪ No Data", "Awaiting flow run")

            if has_active_alerts:
                retrain_recs = [r for r in reports_list if r.get("retrain_recommended")]
                if retrain_recs:
                    st.warning(
                        f"⚠️ **Action Required: Model Retraining Recommended!**\n\n"
                        f"{len(retrain_recs)} recent monitoring reports triggered automated retraining alerts. "
                        "Review the historical backtest reports before triggering retraining."
                    )

            st.markdown("---")

            if reports_list:
                st.markdown("### Historical Drift & Performance Trends")
                trend_rows = []
                for r in reversed(reports_list):
                    gen_at = r.get("generated_at", "")
                    t_label = gen_at[:19].replace("T", " ") if gen_at else "Unknown"
                    d_share = r.get("drift_share")
                    d_cols = r.get("number_of_drifted_columns", 0)
                    is_drift = 1 if r.get("drift_detected") else 0
                    trend_rows.append(
                        {
                            "Timestamp": t_label,
                            "Report Type": r.get("report_type"),
                            "Drift Share (%)": (
                                (d_share * 100) if d_share is not None else 0.0
                            ),
                            "Drifted Columns": d_cols or 0,
                            "Drift Flag": is_drift,
                        }
                    )

                import pandas as pd

                df_trends = pd.DataFrame(trend_rows)

                trend_col1, trend_col2 = st.columns(2)
                with trend_col1:
                    st.caption("📈 Feature Drift Share Trend (%)")
                    df_share = df_trends[df_trends["Report Type"] == "data_drift"]
                    if not df_share.empty:
                        st.line_chart(
                            df_share.set_index("Timestamp")["Drift Share (%)"]
                        )
                    else:
                        st.line_chart(
                            df_trends.set_index("Timestamp")["Drift Share (%)"]
                        )

                with trend_col2:
                    st.caption("📊 Drifted Columns Count")
                    if not df_share.empty:
                        st.bar_chart(df_share.set_index("Timestamp")["Drifted Columns"])
                    else:
                        st.bar_chart(
                            df_trends.set_index("Timestamp")["Drifted Columns"]
                        )

                st.markdown("---")

                st.markdown("### Interactive Evidently AI HTML Report Viewer")

                report_options = {
                    f"{r['report_type'].upper()} | {r['generated_at'][:19].replace('T', ' ')} | {'🔴 ALERT' if r['drift_detected'] else '🟢 NORMAL'} (ID: {r['report_id'][:8]})": r[
                        "report_id"
                    ]
                    for r in reports_list
                }
                selected_label = st.selectbox(
                    "Select a monitoring report to inspect:",
                    options=list(report_options.keys()),
                )
                selected_id = report_options[selected_label]
                selected_record = next(
                    r for r in reports_list if r["report_id"] == selected_id
                )
                if (
                    selected_record["report_type"] in {"data_drift", "prediction_drift"}
                    and selected_record.get("summary_json", {}).get(
                        "score_semantics_version", 1
                    )
                    < 2
                ):
                    st.warning(
                        "Legacy drift summary: distance scores were interpreted as p-values. "
                        "Use a newly generated report; this historical record is retained for audit."
                    )

                det_col1, det_col2, det_col3, det_col4 = st.columns(4)
                with det_col1:
                    st.write(f"**Report Type**: `{selected_record['report_type']}`")
                with det_col2:
                    st.write(
                        f"**Severity**: `{selected_record.get('alert_severity', 'INFO')}`"
                    )
                with det_col3:
                    st.write(
                        f"**Retrain Recommended**: `{selected_record.get('retrain_recommended')}`"
                    )
                with det_col4:
                    st.write(
                        f"**Model version**: `{selected_record.get('summary_json', {}).get('model_version', 'unrecorded')}`"
                    )

                if selected_record.get("alert_reasons"):
                    with st.expander("🚨 View Alert Reasons", expanded=True):
                        for reason in selected_record["alert_reasons"]:
                            st.markdown(f"- {reason}")

                html_str = get_monitoring_report_html(api_url, selected_id)
                if html_str:
                    st.download_button(
                        label="📥 Download HTML Report",
                        data=html_str,
                        file_name=f"evidently_{selected_record['report_type']}_{selected_id[:8]}.html",
                        mime="text/html",
                    )
                    components.html(html_str, height=800, scrolling=True)
                else:
                    st.info(
                        f"Interactive HTML content not found for report `{selected_id}`. "
                        "Ensure monitoring reports are generated with save_html=True."
                    )

            else:
                st.info(
                    "No monitoring reports recorded yet in `warehouse.monitoring_reports`. "
                    "Trigger the monitoring flow via Prefect or verify_monitoring_live_e2e.py to populate reports."
                )
        else:
            st.error(
                f"Could not connect to monitoring backend: {mon_data_res.get('error')}"
            )


if __name__ == "__main__":
    main()
