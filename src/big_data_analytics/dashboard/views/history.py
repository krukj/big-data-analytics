"""History view: transaction statistics from the batch views."""

import streamlit as st

from big_data_analytics.dashboard import logic, ui

st.title("Transaction history")

days = ui.batch_days()
if not days:
    ui.no_data("transaction_stats_by_step is empty")
    st.stop()

lo, hi = st.sidebar.select_slider("Days", options=days, value=(days[0], days[-1]))
stats = ui.transaction_stats(tuple(d for d in days if lo <= d <= hi))
if stats.empty:
    ui.no_data("no rows for the selected days")
    st.stop()
stats = stats.sort_values("step")

c1, c2, c3 = st.columns(3)
c1.metric("Transactions", f"{int(stats['tx_count'].sum()):,}")
c2.metric("Total amount", f"{stats['total_amount'].sum():,.0f}")
c3.metric("Average amount", f"{stats['total_amount'].sum() / max(int(stats['tx_count'].sum()), 1):,.2f}")

left, right = st.columns(2)
left.altair_chart(ui.line(stats, "step", "tx_count", "Transactions per step"), use_container_width=True)
right.altair_chart(ui.line(stats, "step", "avg_amount", "Average amount per step", y_format=",.0f"), use_container_width=True)

types = logic.type_totals(stats)
left, right = st.columns(2)
left.altair_chart(ui.bar(types, "transactions", "type", "Transactions by type"), use_container_width=True)
right.altair_chart(ui.bar(types, "amount", "type", "Amount by type"), use_container_width=True)

st.caption(f"Batch view, recomputed after each re-training. Last computed {stats['computed_at'].max()}.")
