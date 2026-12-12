"""History view: transaction statistics from the batch views."""

import streamlit as st

from big_data_analytics.dashboard import logic, ui

ui.page_header(
    "Transaction history", "Volume and amounts per step, computed by the batch layer."
)

days = ui.batch_days()
if not days:
    ui.no_data("transaction_stats_by_step is empty")
    st.stop()

with ui.filter_row("history"):
    lo, hi = st.select_slider(
        "Days", options=days, value=(days[0], days[-1]), width=420
    )

stats = ui.transaction_stats(tuple(d for d in days if lo <= d <= hi))
if stats.empty:
    ui.no_data("no rows for the selected days")
    st.stop()
stats = stats.sort_values("step")

ui.stat_strip(
    [
        ui.stat(
            "Transactions",
            f"{int(stats['tx_count'].sum()):,}",
            note=f"Days {lo} to {hi}",
            kind="hero",
        ),
        ui.stat("Total amount", f"{stats['total_amount'].sum():,.0f}"),
        ui.stat(
            "Average amount",
            f"{stats['total_amount'].sum() / max(int(stats['tx_count'].sum()), 1):,.2f}",
        ),
    ]
)

left, right = st.columns(2, gap="medium")
with left, ui.panel("history_count"):
    ui.chart(
        st,
        ui.line(
            stats, "step", "tx_count", "Transactions per step", label="Transactions"
        ),
    )
with right, ui.panel("history_avg"):
    ui.chart(
        st,
        ui.line(
            stats,
            "step",
            "avg_amount",
            "Average amount per step",
            y_format=",.0f",
            label="Average amount",
        ),
    )

types = logic.type_totals(stats)
by_type = types.assign(type=types["type"].map(ui.type_label))
left, right = st.columns(2, gap="medium")
with left, ui.panel("history_type_count"):
    ui.chart(st, ui.bar(by_type, "transactions", "type", "Transactions by type"))
with right, ui.panel("history_type_amount"):
    ui.chart(st, ui.bar(by_type, "amount", "type", "Amount by type"))

st.caption(
    f"Batch view, recomputed after each re-training. Last computed {stats['computed_at'].max()}."
)
with st.expander("Chart data as a table"):
    st.dataframe(
        stats[["day", "step", "tx_count", "total_amount", "avg_amount", "max_amount"]],
        hide_index=True,
        width="stretch",
    )
    st.dataframe(by_type, hide_index=True, width="stretch")
