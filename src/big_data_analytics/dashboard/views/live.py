"""real-time views for transaction monitoring."""

import streamlit as st

from big_data_analytics.dashboard import config, db, logic, ui

st.title("Live monitor")

window = st.sidebar.slider("Window (steps)", 6, 72, config.DEFAULT_LOOKBACK_STEPS, key="live_window")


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

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Current step", int(current["step"]), help="One step is one simulated hour")
    c2.metric("Transactions", f"{int(current['transactions']):,}", int(current["transactions"] - previous["transactions"]))
    c3.metric("Anomalies", int(current["anomalies"]), int(current["anomalies"] - previous["anomalies"]), delta_color="inverse")
    c4.metric("Anomaly rate", f"{current['anomaly_rate']:.2%}")

    left, right = st.columns(2)
    left.altair_chart(ui.line(series, "step", "transactions", "Transactions per step"), use_container_width=True)
    right.altair_chart(
        ui.line(series, "step", "anomalies", "Anomalies per step"), use_container_width=True
    )

    tx = db.transactions(s, int(current["step"]), limit=200)
    st.subheader("Latest transactions")
    if tx.empty:
        st.caption("No transactions in the current step yet.")
        return
    tx = tx.sort_values("anomaly_score", ascending=False)
    st.dataframe(
        tx[["type", "amount", "name_orig", "name_dest", "anomaly_score", "is_anomaly", "is_late", "model_version"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "amount": st.column_config.NumberColumn(format="%.2f"),
            "anomaly_score": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.3f"),
        },
    )
    st.caption(f"Refreshes every {config.REFRESH_SECONDS} s. Sorted by anomaly score, highest first.")


live()
