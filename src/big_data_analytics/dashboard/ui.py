"""Streamlit helpers shared by the views: cached session, cached reads, charts."""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from big_data_analytics.dashboard import config, db

GREY_DARK = "#1d1d1f"
GREY_MID = "#86868b"
GREY_LIGHT = "#b0b0b5"


@st.cache_resource(show_spinner=False)
def session():
    return db.connect()


#short TTL - live data changes every replayed step
@st.cache_data(ttl=config.REFRESH_SECONDS, show_spinner=False)
def stream_steps() -> list[int]:
    return db.stream_steps(session())


@st.cache_data(ttl=config.REFRESH_SECONDS, show_spinner=False)
def alerts(steps: tuple[int, ...]) -> pd.DataFrame:
    return db.alerts(session(), list(steps))


#batch views change only after re-training (every 24 steps)
@st.cache_data(ttl=300, show_spinner=False)
def transaction_stats(days: tuple[int, ...]) -> pd.DataFrame:
    return db.transaction_stats(session(), list(days))


@st.cache_data(ttl=300, show_spinner=False)
def batch_days() -> list[int]:
    return db.batch_days(session())


def last_steps(n: int) -> list[int]:
    steps = stream_steps()
    return steps[-n:] if steps else []


def line(df: pd.DataFrame, x: str, y: str, title: str, y_format: str = ",.0f", rule: float | None = None) -> alt.Chart:
    """Single-series line in dark grey; optional horizontal reference line."""
    base = alt.Chart(df, title=title).mark_line(color=GREY_DARK, strokeWidth=1.5).encode(
        x=alt.X(f"{x}:Q", title=x, axis=alt.Axis(grid=False, format="d")),
        y=alt.Y(f"{y}:Q", title=None, axis=alt.Axis(format=y_format, gridColor="#f0f0f0")),
        tooltip=[x, alt.Tooltip(y, format=y_format)],
    )
    return base if rule is None else base + hrule(rule)


def hrule(value: float) -> alt.Chart:
    """Dashed horizontal reference line, e.g. the threshold tau."""
    return alt.Chart(pd.DataFrame({"y": [value]})).mark_rule(color=GREY_MID, strokeDash=[4, 4]).encode(y="y:Q")


def multi_line(df: pd.DataFrame, x: str, series: list[str], title: str, y_format: str = ".2f") -> alt.Chart:
    """Several series in greys of different value, labelled directly at the line ends."""
    long = df.melt(id_vars=[x], value_vars=series, var_name="series", value_name="value")
    greys = [GREY_DARK, GREY_MID, GREY_LIGHT][: len(series)]
    color = alt.Color("series:N", scale=alt.Scale(domain=series, range=greys), legend=None)
    lines = alt.Chart(long, title=title).mark_line(strokeWidth=1.5).encode(
        x=alt.X(f"{x}:Q", title=x, axis=alt.Axis(grid=False, format="d")),
        y=alt.Y("value:Q", title=None, axis=alt.Axis(format=y_format, gridColor="#f0f0f0")),
        color=color,
        tooltip=[x, "series", alt.Tooltip("value", format=y_format)],
    )
    ends = long.dropna(subset=["value"]).sort_values(x).groupby("series", as_index=False).last()
    labels = alt.Chart(ends).mark_text(align="left", dx=6, fontSize=11).encode(
        x=f"{x}:Q", y="value:Q", text="series:N", color=color
    )
    return lines + labels


def bar(df: pd.DataFrame, x: str, y: str, title: str) -> alt.Chart:
    return alt.Chart(df, title=title).mark_bar(color=GREY_MID).encode(
        x=alt.X(f"{x}:Q", title=None, axis=alt.Axis(format=",.0f", gridColor="#f0f0f0")),
        y=alt.Y(f"{y}:N", sort="-x", title=None),
        tooltip=[y, alt.Tooltip(x, format=",.0f")],
    )


def no_data(what: str) -> None:
    st.caption(f"No data yet: {what}. For development run `python -m big_data_analytics.dashboard.seed_fake`.")
