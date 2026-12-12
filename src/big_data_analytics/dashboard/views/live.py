"""real-time views for transaction monitoring."""

import streamlit as st

from big_data_analytics.dashboard import config, db, logic, ui

ui.page_header(
    "Live monitor",
    "Scored transactions and anomalies as each step of the stream arrives.",
)

with ui.filter_row("live"):
    window = st.slider(
        "Window (steps)",
        6,
        72,
        config.DEFAULT_LOOKBACK_STEPS,
        key="live_window",
        width=300,
    )


@st.fragment(run_every=f"{config.REFRESH_SECONDS}s")
def live() -> None:
    steps = ui.last_steps(window)
    if not steps:
        ui.no_data("no scored transactions in transactions_by_step")
        return
    s = ui.session()
    series = logic.live_series(
        db.counts_per_step(s, "transactions_by_step", steps),
        db.counts_per_step(s, "alerts_by_step", steps),
        steps,
    )
    current = series.iloc[-1]
    previous = series.iloc[-2] if len(series) > 1 else current

    ui.stat_strip(
        [
            ui.stat(
                "Current step",
                int(current["step"]),
                note="One step is one simulated hour",
                kind="hero",
            ),
            ui.stat(
                "Transactions",
                f"{int(current['transactions']):,}",
                delta=int(current["transactions"] - previous["transactions"]),
            ),
            ui.stat(
                "Anomalies",
                f"{int(current['anomalies']):,}",
                delta=int(current["anomalies"] - previous["anomalies"]),
                delta_bad_when_up=True,
            ),
            ui.stat(
                "Anomaly rate",
                f"{current['anomaly_rate']:.2%}",
                note="Anomalies over transactions in this step",
            ),
        ]
    )

    left, right = st.columns(2, gap="medium")
    with left, ui.panel("live_tx"):
        ui.chart(st, ui.line(series, "step", "transactions", "Transactions per step"))
    with right, ui.panel("live_anomalies"):
        ui.chart(st, ui.line(series, "step", "anomalies", "Anomalies per step"))

    tx = db.transactions(s, int(current["step"]), limit=200)
    ui.section(
        "Latest transactions",
        f"Step {int(current['step'])}, sorted by anomaly score, highest first.",
    )
    if tx.empty:
        st.caption("No transactions in the current step yet.")
        return
    tx = tx.sort_values("anomaly_score", ascending=False)
    table = tx[
        [
            "type",
            "amount",
            "name_orig",
            "name_dest",
            "anomaly_score",
            "is_anomaly",
            "is_late",
            "model_version",
        ]
    ]
    st.dataframe(
        table.assign(
            type=table["type"].map(ui.type_label),
            is_anomaly=ui.as_labels(table["is_anomaly"], only="anomaly"),
            is_late=ui.as_labels(table["is_late"], only="late"),
        ),
        hide_index=True,
        width="stretch",
        column_config={
            "type": st.column_config.TextColumn("Type"),
            "amount": st.column_config.NumberColumn("Amount", format="%.2f"),
            "name_orig": st.column_config.TextColumn("Sender"),
            "name_dest": st.column_config.TextColumn("Recipient"),
            "anomaly_score": st.column_config.ProgressColumn(
                "Score", min_value=0.0, max_value=1.0, format="%.3f"
            ),
            "is_anomaly": ui.label_column(
                "Anomaly", {"anomaly": "Anomaly"}, [ui.theme.LABEL_ORANGE], width=110
            ),
            "is_late": ui.label_column(
                "Late", {"late": "Late arrival"}, [ui.theme.LABEL_NEUTRAL], width=110
            ),
            "model_version": st.column_config.TextColumn("Model"),
        },
    )
    st.caption(f"Refreshes every {config.REFRESH_SECONDS} s.")
    with st.expander("Chart data as a table"):
        st.dataframe(series, hide_index=True, width="stretch")


live()
