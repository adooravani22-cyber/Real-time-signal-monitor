"""Streamlit Industrial Dashboard for the Real-Time Signal Monitor."""

from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from src.controller import MonitorController, MonitorState

st.set_page_config(
    page_title="Real-Time Signal Monitor",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Industrial Dark-Navy Theme Styling
st.markdown(
    """
    <style>
    .stApp {
        background-color: #0b132b;
        color: #e2e8f0;
    }
    [data-testid="stSidebar"] {
        background-color: #111c3a;
        border-right: 1px solid #1e293b;
    }
    [data-testid="stMetric"] {
        background-color: #162347;
        border: 1px solid #243561;
        border-radius: 8px;
        padding: 12px 16px;
    }
    .status-badge {
        display: inline-block;
        padding: 4px 12px;
        border-radius: 999px;
        font-weight: 600;
        font-size: 0.85rem;
        letter-spacing: 0.04em;
    }
    .status-running { background-color: #065f46; color: #6ee7b7; border: 1px solid #10b981; }
    .status-stopped { background-color: #1e293b; color: #94a3b8; border: 1px solid #475569; }
    .status-error   { background-color: #7f1d1d; color: #fca5a5; border: 1px solid #ef4444; }
    .status-trans   { background-color: #78350f; color: #fcd34d; border: 1px solid #f59e0b; }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource
def get_controller() -> MonitorController:
    """Return the single app-wide MonitorController instance."""
    return MonitorController(db_path="signal_monitor.db")


controller = get_controller()

# Sidebar: Operating Mode & Configuration
with st.sidebar:
    st.title("Control Panel")
    mode = st.selectbox("Operating Mode", ["auto", "manual", "both"], index=0)
    interval = st.number_input("Sampling Interval (s)", min_value=0.05, max_value=10.0, value=0.5, step=0.05)
    window_size = st.number_input("Moving Avg Window", min_value=1, max_value=50, value=5, step=1)
    lower_threshold = st.number_input("Lower Threshold", value=18.0, step=0.5)
    upper_threshold = st.number_input("Upper Threshold", value=32.0, step=0.5)
    sensor_filter = st.selectbox("Sensor Filter", ["ALL", "TEMP_01", "MANUAL_01"], index=0)
    chart_limit = st.slider("Chart Window (samples)", min_value=20, max_value=500, value=150, step=10)

    col_start, col_stop = st.columns(2)
    with col_start:
        if st.button("Start", type="primary", use_container_width=True):
            if lower_threshold >= upper_threshold:
                st.error("Lower threshold must be less than upper threshold.")
            else:
                started = controller.start(
                    mode=mode,
                    port=0,
                    interval=float(interval),
                    window_size=int(window_size),
                    lower_threshold=float(lower_threshold),
                    upper_threshold=float(upper_threshold),
                )
                if started:
                    st.success(f"Started in '{mode}' mode.")
                else:
                    st.info("Monitor is already running or transitioning.")
    with col_stop:
        if st.button("Stop", use_container_width=True):
            if controller.stop():
                st.info("Stopped cleanly.")
            else:
                st.info("Monitor is already stopped.")

    st.divider()
    st.subheader("Manual Sensor Input")
    with st.form("manual_input_form", clear_on_submit=True):
        manual_val = st.text_input("Temperature (°C)", placeholder="e.g. 25.5 or 41.5")
        submitted = st.form_submit_button("Send Reading", use_container_width=True)
        if submitted:
            try:
                reading = controller.send_manual_reading(manual_val, sensor_id="MANUAL_01")
                st.success(f"Sent {reading.value} for {reading.sensor_id} to TCP server for processing.")
            except (ValueError, RuntimeError, OSError) as exc:
                st.error(str(exc))

# Header
st.title("Real-Time Signal Monitor")
st.caption("Industrial TCP Telemetry, Moving-Average Filtering & SQLite Persistence")


@st.fragment(run_every=1.0)
def render_live_dashboard() -> None:
    """Live-refreshing dashboard fragment using real SQLite and controller metrics."""
    metrics = controller.get_metrics()

    badge_class = {
        MonitorState.RUNNING: "status-running",
        MonitorState.STOPPED: "status-stopped",
        MonitorState.ERROR: "status-error",
    }.get(metrics.state, "status-trans")

    st.markdown(
        f'<span class="status-badge {badge_class}">STATE: {metrics.state.value}</span> '
        f'&nbsp; <strong>Mode:</strong> <code>{metrics.mode}</code> '
        f'&nbsp; <strong>TCP Port:</strong> <code>{metrics.port or "N/A"}</code>',
        unsafe_allow_html=True,
    )
    if metrics.last_error:
        st.error(f"Backend Error: {metrics.last_error}")

    # KPI Row 1
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Received (TCP)", metrics.readings_received)
    k2.metric("Processed", metrics.readings_processed)
    k3.metric("Persisted (SQLite)", metrics.readings_persisted)
    k4.metric("Alerts Persisted", f"{metrics.alerts_persisted} / {metrics.alerts_detected}")

    # KPI Row 2
    k5, k6, k7, k8 = st.columns(4)
    k5.metric("Invalid Messages", metrics.invalid_messages)
    k6.metric("Dropped (Queue Full)", metrics.dropped_readings)
    k7.metric("DB Errors", metrics.db_errors)

    selected_sensor = None if sensor_filter == "ALL" else sensor_filter
    readings = controller.fetch_recent_readings(limit=chart_limit, sensor_id=selected_sensor)
    alerts = controller.fetch_recent_alerts(limit=50, sensor_id=selected_sensor)

    latest_val = f"{readings[-1].raw_value:.2f} °C" if readings else "—"
    k8.metric("Latest Reading", latest_val)

    # Interactive Plotly Chart
    fig = go.Figure()
    if readings:
        for sid, color_raw, color_filt in [
            ("TEMP_01", "#94a3b8", "#38bdf8"),
            ("MANUAL_01", "#fbbf24", "#f97316"),
        ]:
            subset = [r for r in readings if r.sensor_id == sid]
            if not subset:
                continue
            x_vals = [r.timestamp for r in subset]
            fig.add_trace(
                go.Scatter(
                    x=x_vals,
                    y=[r.raw_value for r in subset],
                    mode="lines",
                    name=f"{sid} Raw",
                    line=dict(color=color_raw, width=1.2),
                    opacity=0.65,
                )
            )
            fig.add_trace(
                go.Scatter(
                    x=x_vals,
                    y=[r.filtered_value for r in subset],
                    mode="lines",
                    name=f"{sid} Filtered",
                    line=dict(color=color_filt, width=2.4),
                )
            )

        if alerts:
            fig.add_trace(
                go.Scatter(
                    x=[a.timestamp for a in alerts],
                    y=[a.value for a in alerts],
                    mode="markers",
                    name="Threshold Alert",
                    marker=dict(color="#ef4444", size=9, symbol="diamond"),
                )
            )

    fig.add_hline(y=upper_threshold, line_dash="dash", line_color="#ef4444", annotation_text="Upper")
    fig.add_hline(y=lower_threshold, line_dash="dash", line_color="#f59e0b", annotation_text="Lower")
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#111c3a",
        plot_bgcolor="#0b132b",
        height=400,
        margin=dict(l=20, r=20, t=30, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        xaxis_title="Timestamp (UTC)",
        yaxis_title="Temperature (°C)",
    )
    st.plotly_chart(fig, use_container_width=True)

    # Alerts & Database Tables
    tab_alerts, tab_readings = st.tabs(["Recent Alerts", "Recent Readings (SQLite)"])
    with tab_alerts:
        if alerts:
            st.dataframe(
                [
                    {
                        "Timestamp": a.timestamp,
                        "Sensor ID": a.sensor_id,
                        "Alert Type": a.alert_type,
                        "Value": a.value,
                        "Threshold": a.threshold,
                    }
                    for a in reversed(alerts)
                ],
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.info("No alerts recorded for the current filter.")

    with tab_readings:
        if readings:
            st.dataframe(
                [
                    {
                        "Timestamp": r.timestamp,
                        "Sensor ID": r.sensor_id,
                        "Raw Value": r.raw_value,
                        "Filtered Value": r.filtered_value,
                    }
                    for r in reversed(readings)
                ],
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.info("No readings recorded in SQLite yet.")


render_live_dashboard()
