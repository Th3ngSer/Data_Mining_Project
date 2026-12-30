import os

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st


def config_value(name: str, default: str) -> str:
    return str(st.secrets.get(name, os.getenv(name, default)))


GOLD_ROLE = config_value("GOLD_READ_USER", "infrasight_gold_reader")
GOLD_PASSWORD = config_value("GOLD_READ_PASSWORD", "change-me-gold-reader")
POSTGRES_SSLMODE = config_value("POSTGRES_SSLMODE", "require")


def connect_gold():
    return psycopg.connect(
        host=config_value("POSTGRES_HOST", "localhost"),
        port=config_value("POSTGRES_PORT", "5432"),
        dbname=config_value("POSTGRES_DB", "infrasight"),
        user=GOLD_ROLE,
        password=GOLD_PASSWORD,
        sslmode=POSTGRES_SSLMODE,
        autocommit=True,
    )


@st.cache_data(ttl=30)
def query_gold(sql: str, params: tuple = ()):
    with connect_gold() as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            columns = [description.name for description in cursor.description]
            rows = cursor.fetchall()
    return pd.DataFrame(rows, columns=columns)


st.set_page_config(page_title="InfraSight", page_icon="📊", layout="wide")
st.title("InfraSight — Infrastructure Log Analytics")
st.caption("Historical BGL replay data. Dashboard reads PostgreSQL Gold only; it is not live infrastructure telemetry.")

try:
    hourly = query_gold(
        """
        SELECT hour_start, log_count, alert_count, error_count,
               alert_rate, error_rate
        FROM gold.hourly_log_stats
        ORDER BY hour_start
        """
    )
    nodes = query_gold(
        """
        SELECT hour_start, node_id, log_count, alert_count, error_count,
               alert_rate, error_rate
        FROM gold.node_hourly_stats
        ORDER BY hour_start
        """
    )
    patterns = query_gold(
        """
        SELECT event_type, component, log_count, alert_count, error_count,
               first_seen, last_seen
        FROM gold.event_pattern_stats
        ORDER BY log_count DESC
        """
    )
    anomalies = query_gold(
        """
        SELECT window_start, window_minutes, model_version, log_count,
               baseline_mean, baseline_stddev, threshold, z_score,
               is_anomaly, alert_truth, train_window, scored_at
        FROM gold.anomaly_results
        ORDER BY window_start
        """
    )
    evaluation = query_gold(
        """
        SELECT model_version, split_name, total_windows, positive_windows,
               predicted_windows, true_positives, false_positives,
               false_negatives, precision, recall, f1, evaluated_at
        FROM gold.anomaly_evaluation
        """
    )
    pipeline = query_gold(
        """
        SELECT batch_id, start_line, end_line, bronze_count,
               accepted_count, rejected_count, reconciled, status,
               completed_at, refreshed_at
        FROM gold.pipeline_run_summary
        ORDER BY start_line
        """
    )
except Exception as error:
    st.error("Gold database is unavailable or has not been initialized.")
    st.caption(str(error))
    st.stop()

for frame in (hourly, nodes, patterns, anomalies, pipeline):
    for column in frame.select_dtypes(include=["object"]).columns:
        pass

if not hourly.empty:
    hourly["hour_start"] = pd.to_datetime(hourly["hour_start"], utc=True)
    for numeric_column in ("log_count", "alert_count", "error_count", "alert_rate", "error_rate"):
        hourly[numeric_column] = pd.to_numeric(hourly[numeric_column], errors="coerce")
if not nodes.empty:
    nodes["hour_start"] = pd.to_datetime(nodes["hour_start"], utc=True)
    for numeric_column in ("log_count", "alert_count", "error_count", "alert_rate", "error_rate"):
        nodes[numeric_column] = pd.to_numeric(nodes[numeric_column], errors="coerce")
if not evaluation.empty:
    for numeric_column in ("precision", "recall", "f1"):
        evaluation[numeric_column] = pd.to_numeric(evaluation[numeric_column], errors="coerce")

if not anomalies.empty:
    anomalies["window_start"] = pd.to_datetime(anomalies["window_start"], utc=True)
    for numeric_column in (
        "log_count", "baseline_mean", "baseline_stddev", "threshold", "z_score",
    ):
        anomalies[numeric_column] = pd.to_numeric(anomalies[numeric_column], errors="coerce")
    anomalies["marker_size"] = anomalies["z_score"].abs().clip(lower=0.25)

overview, node_view, anomaly_view, status_view = st.tabs(
    ["Overview", "Nodes & Events", "Anomalies", "Pipeline Status"]
)

with overview:
    total_logs = int(hourly["log_count"].sum()) if not hourly.empty else 0
    total_alerts = int(hourly["alert_count"].sum()) if not hourly.empty else 0
    total_errors = int(hourly["error_count"].sum()) if not hourly.empty else 0
    alert_rate = total_alerts / total_logs if total_logs else 0.0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Log Rows", f"{total_logs:,}")
    c2.metric("Alert Rows", f"{total_alerts:,}")
    c3.metric("Error-Class Rows", f"{total_errors:,}")
    c4.metric("Alert Rate", f"{alert_rate:.2%}")

    if hourly.empty:
        st.info("No hourly Gold data is available yet.")
    else:
        trend = hourly.melt(
            id_vars="hour_start",
            value_vars=["log_count", "alert_count", "error_count"],
            var_name="metric",
            value_name="count",
        )
        fig = px.line(trend, x="hour_start", y="count", color="metric", markers=True)
        fig.update_layout(height=420, xaxis_title="UTC hour", yaxis_title="Rows")
        st.plotly_chart(fig, use_container_width=True)

        rate_frame = hourly[["hour_start", "alert_rate", "error_rate"]].copy()
        rate_frame["alert_rate"] *= 100
        rate_frame["error_rate"] *= 100
        rate_fig = px.line(
            rate_frame,
            x="hour_start",
            y=["alert_rate", "error_rate"],
            labels={"value": "Percent", "variable": "metric"},
        )
        rate_fig.update_layout(height=320, xaxis_title="UTC hour", yaxis_title="Percent")
        st.plotly_chart(rate_fig, use_container_width=True)

with node_view:
    left, right = st.columns([1, 3])
    with left:
        node_options = sorted(nodes["node_id"].dropna().unique().tolist()) if not nodes.empty else []
        selected_nodes = st.multiselect("Nodes", node_options, default=node_options[:10])

    filtered_nodes = nodes[nodes["node_id"].isin(selected_nodes)] if selected_nodes else nodes.iloc[0:0]
    if filtered_nodes.empty:
        st.info("Select at least one node to view node-hourly activity.")
    else:
        node_totals = filtered_nodes.groupby("node_id", as_index=False)["log_count"].sum()
        node_totals = node_totals.sort_values("log_count", ascending=False).head(20)
        node_fig = px.bar(node_totals, x="log_count", y="node_id", orientation="h")
        node_fig.update_layout(height=420, yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(node_fig, use_container_width=True)

    st.subheader("Recurring event patterns")
    if patterns.empty:
        st.info("No event-pattern Gold data is available yet.")
    else:
        pattern_limit = st.slider("Top event patterns", 5, 50, 20)
        top_patterns = patterns.head(pattern_limit)
        pattern_fig = px.bar(
            top_patterns,
            x="log_count",
            y=top_patterns["event_type"] + " / " + top_patterns["component"],
            orientation="h",
            hover_data=["alert_count", "error_count", "first_seen", "last_seen"],
        )
        pattern_fig.update_layout(height=480, yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(pattern_fig, use_container_width=True)

with anomaly_view:
    if anomalies.empty:
        st.info("No anomaly results are available. Run the anomaly baseline after refreshing Gold.")
    else:
        only_flags = st.checkbox("Show flagged windows only", value=False)
        anomaly_frame = anomalies[anomalies["is_anomaly"]] if only_flags else anomalies

        fig = px.scatter(
            anomaly_frame,
            x="window_start",
            y="log_count",
            size="marker_size",
            color=anomaly_frame["is_anomaly"].map({True: "Flagged", False: "Normal"}),
            hover_data=["baseline_mean", "threshold", "z_score", "alert_truth", "model_version"],
        )
        fig.update_layout(height=420, xaxis_title="UTC window", yaxis_title="Log rows")
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Held-out evaluation")
        if evaluation.empty:
            st.info("No chronological evaluation is available.")
        else:
            metric_row = evaluation.iloc[0]
            c1, c2, c3 = st.columns(3)
            c1.metric("Precision", f"{float(metric_row['precision']):.3f}")
            c2.metric("Recall", f"{float(metric_row['recall']):.3f}")
            c3.metric("F1", f"{float(metric_row['f1']):.3f}")
            st.dataframe(
                evaluation[["split_name", "total_windows", "positive_windows", "predicted_windows",
                            "true_positives", "false_positives", "false_negatives"]],
                use_container_width=True,
                hide_index=True,
            )

        st.subheader("Scored windows")
        display_columns = ["window_start", "log_count", "baseline_mean", "threshold", "z_score",
                           "is_anomaly", "alert_truth", "train_window", "model_version"]
        st.dataframe(anomaly_frame[display_columns], use_container_width=True, hide_index=True)

with status_view:
    st.subheader("Pipeline run summary")
    if pipeline.empty:
        st.info("No completed batches have been published to Gold yet.")
    else:
        completed_batches = len(pipeline)
        unreconciled = int((~pipeline["reconciled"]).sum())
        processed_lines = int(pipeline["end_line"].max()) if "end_line" in pipeline else 0
        c1, c2, c3 = st.columns(3)
        c1.metric("Completed Batches", completed_batches)
        c2.metric("Source Line Coverage", f"{processed_lines:,}")
        c3.metric("Unreconciled Batches", unreconciled)
        st.dataframe(pipeline, use_container_width=True, hide_index=True)

    st.subheader("Replay and refresh metadata")
    refresh_runs = query_gold(
        """
        SELECT status, silver_rows, hourly_rows, node_hourly_rows,
               event_pattern_rows, started_at, completed_at, error_detail
        FROM gold.refresh_runs
        ORDER BY started_at DESC
        LIMIT 20
        """
    )
    if refresh_runs.empty:
        st.info("No Gold refresh runs have been recorded.")
    else:
        st.dataframe(refresh_runs, use_container_width=True, hide_index=True)

st.divider()
st.caption("Metric note: alert_count comes from BGL labels; error_count uses ERROR/FATAL/SEVERE/FAILURE severity mapping. Both are distinct from anomaly truth.")
