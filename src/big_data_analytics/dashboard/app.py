"""Streamlit entry point.

    uv run --group dashboard streamlit run src/big_data_analytics/dashboard/app.py

Reads only from Cassandra, connection settings come from environment variables, see config.py.
"""

from pathlib import Path

import streamlit as st

st.set_page_config(
    page_title="Fraud monitoring", layout="wide", initial_sidebar_state="collapsed"
)

VIEWS = Path(__file__).parent / "views"

pages = [
    st.Page(VIEWS / "alerts.py", title="Alert queue", default=True),
    st.Page(VIEWS / "live.py", title="Live monitor"),
    st.Page(VIEWS / "history.py", title="Transaction history"),
    st.Page(VIEWS / "model.py", title="Detection and model"),
]
# the built-in sidebar menu is replaced by the top bar drawn in ui.top_bar
page = st.navigation(pages, position="hidden")

try:
    from big_data_analytics.dashboard import ui

    ui.apply_theme()
    ui.session()
except ValueError as exc:
    st.error(f"Cannot connect to Cassandra: {exc}")
    st.caption(
        "Is the stack running (docker compose up -d) and has cassandra-init applied schema.cql?"
    )
    st.stop()

ui.top_bar(pages, page)
page.run()
