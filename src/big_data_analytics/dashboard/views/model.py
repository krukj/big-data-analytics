"""Deliverable 4: anomaly-detection analytics and model performance."""

import streamlit as st

from big_data_analytics.dashboard import db, ui

st.title("Detection and model")

s = ui.session()
runs = db.model_runs(s)
if runs.empty:
    ui.no_data("model_runs is empty")
else:
    latest = runs.iloc[0]
    c1, c2, c3 = st.columns(3)
    c1.metric("Latest model", latest["model_version"])
    c2.metric("Threshold τ", f"{latest['threshold']:.4f}", help="99th percentile of training scores")
    c3.metric("Trained on steps", f"{latest['train_step_from']}–{latest['train_step_to']}")

days = db.anomaly_stats_days(s)
if not days:
    ui.no_data("anomaly_stats_by_step is empty")
    st.stop()

stats = db.anomaly_stats(s, days).sort_values("step")
tau = None if runs.empty else float(runs.iloc[0]["threshold"])

left, right = st.columns(2)
left.altair_chart(ui.line(stats, "step", "anomaly_rate", "Anomaly rate per step", y_format=".2%"), use_container_width=True)
percentiles = ui.multi_line(stats, "step", ["score_p99", "score_p50"], "Score percentiles (dashed: τ)", y_format=".3f")
if tau is not None:
    percentiles = percentiles + ui.hrule(tau)
right.altair_chart(percentiles, use_container_width=True)

st.altair_chart(
    ui.multi_line(stats, "step", ["precision", "recall"], "Precision and recall against PaySim isFraud", y_format=".0%"),
    use_container_width=True,
)
st.caption(
    "isFraud is used only for evaluation, never as a feature (report, Section 5.2). "
    "With about 0.1% fraud, precision per step rests on a handful of alerts: read the trend, not single steps."
)

st.subheader("Model history")
if not runs.empty:
    st.dataframe(
        runs[["model_version", "trained_at", "train_step_from", "train_step_to", "train_rows", "threshold", "metrics", "artifact_path"]],
        hide_index=True,
        use_container_width=True,
    )
