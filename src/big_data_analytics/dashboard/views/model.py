"""Anomaly-detection analytics and model performance."""

import streamlit as st

from big_data_analytics.dashboard import db, ui

ui.page_header(
    "Detection and model",
    "How the current model scores the stream, and how each training run compares.",
)

s = ui.session()
runs = db.model_runs(s)
if runs.empty:
    ui.no_data("model_runs is empty")
else:
    latest = runs.iloc[0]
    ui.stat_strip(
        [
            ui.stat("Latest model", latest["model_version"], kind="hero"),
            ui.stat(
                "Threshold τ",
                f"{latest['threshold']:.4f}",
                note="99th percentile of training scores",
            ),
            ui.stat(
                "Trained on steps",
                f"{latest['train_step_from']}-{latest['train_step_to']}",
            ),
        ]
    )

days = db.anomaly_stats_days(s)
if not days:
    ui.no_data("anomaly_stats_by_step is empty")
    st.stop()

stats = db.anomaly_stats(s, days).sort_values("step")
tau = None if runs.empty else float(runs.iloc[0]["threshold"])

left, right = st.columns(2, gap="medium")
with left, ui.panel("model_rate"):
    ui.chart(
        st,
        ui.line(stats, "step", "anomaly_rate", "Anomaly rate per step", y_format=".2%"),
    )
with right, ui.panel("model_percentiles"):
    percentiles = ui.multi_line(
        stats,
        "step",
        ["score_p99", "score_p50"],
        "Score percentiles (dashed: τ)",
        y_format=".3f",
        ordered=True,
    )
    if tau is not None:
        percentiles = percentiles + ui.hrule(tau)
    ui.chart(st, percentiles)

with ui.panel("model_quality"):
    ui.chart(
        st,
        ui.multi_line(
            stats,
            "step",
            ["precision", "recall"],
            "Precision and recall against PaySim isFraud",
            y_format=".0%",
        ),
    )
    st.caption(
        "isFraud is used only for evaluation, never as a feature. "
        "With about 0.1% fraud, precision per step rests on a handful of alerts: read the trend, not single steps."
    )

ui.section("Model history")
if not runs.empty:
    st.dataframe(
        runs[
            [
                "model_version",
                "trained_at",
                "train_step_from",
                "train_step_to",
                "train_rows",
                "threshold",
                "metrics",
                "artifact_path",
            ]
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "model_version": st.column_config.TextColumn("Model"),
            "trained_at": st.column_config.DatetimeColumn("Trained at"),
            "train_step_from": st.column_config.NumberColumn("From step"),
            "train_step_to": st.column_config.NumberColumn("To step"),
            "train_rows": st.column_config.NumberColumn(
                "Training rows", format="localized"
            ),
            "threshold": st.column_config.NumberColumn("Threshold τ", format="%.4f"),
            "metrics": st.column_config.JsonColumn("Metrics"),
            "artifact_path": st.column_config.TextColumn("Artifact"),
        },
    )

with st.expander("Chart data as a table"):
    st.dataframe(
        stats[
            ["step", "anomaly_rate", "score_p50", "score_p99", "precision", "recall"]
        ],
        hide_index=True,
        width="stretch",
    )
