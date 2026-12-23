"""Streamlit helpers shared by the views: cached session, cached reads, layout pieces, charts."""

from __future__ import annotations

from html import escape

import altair as alt
import pandas as pd
import streamlit as st

from big_data_analytics.dashboard import config, db, theme

# kept for callers that used the old grey constants
GREY_DARK = theme.INK
GREY_MID = theme.INK_2
GREY_LIGHT = theme.INK_3

CHART_HEIGHT = 250


@st.cache_resource(show_spinner=False)
def session():
    return db.connect()


# short TTL - live data changes every replayed step
@st.cache_data(ttl=config.REFRESH_SECONDS, show_spinner=False)
def stream_steps() -> list[int]:
    return db.stream_steps(session())


@st.cache_data(ttl=config.REFRESH_SECONDS, show_spinner=False)
def alerts(steps: tuple[int, ...]) -> pd.DataFrame:
    return db.alerts(session(), list(steps))


# batch views are updated periodically by the batch layer
@st.cache_data(ttl=config.BATCH_REFRESH_SECONDS, show_spinner=False)
def transaction_stats(days: tuple[int, ...]) -> pd.DataFrame:
    return db.transaction_stats(session(), list(days))


@st.cache_data(ttl=config.BATCH_REFRESH_SECONDS, show_spinner=False)
def batch_days() -> list[int]:
    return db.batch_days(session())


def last_steps(n: int) -> list[int]:
    steps = stream_steps()
    return steps[-n:] if steps else []


# page frame


def apply_theme() -> None:
    st.html(f"<style>{theme.CSS}</style>")


def brand() -> None:
    st.html(
        '<div class="fm-brand"><span class="fm-brand__mark"></span>Fraud monitoring</div>',
        width="content",
    )


@st.fragment(run_every=f"{config.REFRESH_SECONDS}s")
def live_status() -> None:
    """Latest replayed step, top right on every page."""
    steps = stream_steps()
    if steps:
        body = f'<div class="fm-live"><span class="fm-live__dot"></span>Live at step <strong>{steps[-1]}</strong></div>'
    else:
        body = '<div class="fm-live fm-live--idle"><span class="fm-live__dot"></span>Waiting for the stream</div>'
    st.html(body, width="content")


def top_bar(pages: list, current) -> None:
    """Wordmark, the four views as a segmented control, and the live step."""
    st.html(f"<style>{theme.nav_active_css(pages.index(current) + 1)}</style>")
    with st.container(
        horizontal=True,
        horizontal_alignment="distribute",
        vertical_alignment="center",
        key="topbar",
    ):
        brand()
        with st.container(horizontal=True, key="nav", gap=None, width="content"):
            for page in pages:
                st.page_link(page, width="content")
        live_status()


def page_header(title: str, subtitle: str) -> None:
    st.html(
        f'<div class="fm-title"><h1>{escape(title)}</h1><p>{escape(subtitle)}</p></div>'
    )


def section(title: str, note: str | None = None) -> None:
    small = f"<small>{escape(note)}</small>" if note else ""
    st.html(f'<h2 class="fm-section">{escape(title)}{small}</h2>')


def subheading(title: str, note: str | None = None) -> None:
    small = f"<small>{escape(note)}</small>" if note else ""
    st.html(f'<div class="fm-sub">{escape(title)}{small}</div>')


def filter_row(name: str):
    """One row of controls above everything they scope."""
    return st.container(
        horizontal=True, vertical_alignment="bottom", gap="large", key=f"filters_{name}"
    )


def panel(name: str):
    """White surface for a chart, a table or the case sheet."""
    return st.container(border=True, key=f"panel_{name}")


def note(text: str) -> None:
    st.html(f'<p class="fm-note">{escape(text)}</p>')


def no_data(what: str) -> None:
    st.html(
        f'<div class="fm-empty">No data yet: {escape(what)}.<br>'
        "For development run <code>python -m big_data_analytics.dashboard.seed_fake</code>.</div>"
    )


# labels

TYPE_LABELS = {
    "CASH_OUT": "Cash out",
    "CASH_IN": "Cash in",
    "TRANSFER": "Transfer",
    "PAYMENT": "Payment",
    "DEBIT": "Debit",
}

STATUS_LABELS = {
    config.PENDING: "Pending review",
    config.CONFIRMED: "Confirmed fraud",
    config.FALSE_POSITIVE: "False positive",
}

STATUS_TONES = {
    config.PENDING: "pending",
    config.CONFIRMED: "confirmed",
    config.FALSE_POSITIVE: "released",
}

EVENT_LABELS = {"LOGIN_SUCCESS": "Signed in", "LOGIN_FAILED": "Failed login"}


def type_label(code) -> str:
    """Readable transaction type; unknown codes pass through unchanged."""
    return TYPE_LABELS.get(code, str(code))


def status_label(status) -> str:
    return STATUS_LABELS.get(status, str(status))


def pill(text: str, tone: str | None = None) -> str:
    """Label as HTML. tone: pending, confirmed or released; None is neutral."""
    if tone:
        return f'<span class="fm-pill fm-pill--{tone}"><span class="fm-dot"></span>{escape(text)}</span>'
    return f'<span class="fm-pill">{escape(text)}</span>'


def status_pill(status) -> str:
    return pill(status_label(status), STATUS_TONES.get(status))


def label_column(label: str, options: dict[str, str], colors: list[str], **kwargs):
    """Read-only table column that shows each value as a coloured label.

    The column must hold lists (see as_labels); options maps raw value -> text.
    """
    return st.column_config.MultiselectColumn(
        label,
        options=list(options),
        color=colors,
        format_func=lambda v: options.get(v, str(v)),
        **kwargs,
    )


def as_labels(values: pd.Series, only: object | None = None) -> pd.Series:
    """Wrap each value in a list for label_column; with `only`, other values show no label."""
    if only is None:
        return values.map(lambda v: [v])
    return values.map(lambda v: [only] if bool(v) else [])


def status_column(label: str = "Status"):
    return label_column(
        label,
        STATUS_LABELS,
        [theme.LABEL_ORANGE, theme.LABEL_RED, theme.LABEL_GREEN],
        width=150,
    )


# figures


def stat(
    label: str,
    value,
    note: str | None = None,
    delta: float | None = None,
    delta_bad_when_up: bool | None = None,
    delta_text: str = "vs previous step",
    kind: str | None = None,
) -> dict:
    """One figure of a stat strip.

    delta_bad_when_up: True colours a rise red and a fall green (anomalies);
    None keeps the delta neutral, because volume moving is not a fraud status.
    """
    return {
        "label": label,
        "value": value,
        "note": note,
        "delta": delta,
        "delta_bad_when_up": delta_bad_when_up,
        "delta_text": delta_text,
        "kind": kind,
    }


def _delta_html(s: dict) -> str:
    delta = s["delta"]
    tone = ""
    if s["delta_bad_when_up"] is not None and delta != 0:
        tone = (
            " fm-delta--bad"
            if (delta > 0) == s["delta_bad_when_up"]
            else " fm-delta--good"
        )
    sign = "+" if delta > 0 else ("−" if delta < 0 else "±")
    return f'<span class="fm-delta{tone}">{sign}{abs(delta):,}</span> {escape(s["delta_text"])}'


def stat_strip(stats: list[dict], compact: bool = False, extra_html: str = "") -> None:
    """A row of figures on one surface. kind="hero" makes a figure the lead."""
    cells = []
    for s in stats:
        parts = []
        if s["delta"] is not None:
            parts.append(_delta_html(s))
        if s["note"]:
            parts.append(escape(s["note"]))
        cls = f" fm-stat--{s['kind']}" if s["kind"] else ""
        cells.append(
            f'<div class="fm-stat{cls}"><div class="fm-stat__label">{escape(s["label"])}</div>'
            f'<div class="fm-stat__value">{escape(str(s["value"]))}</div>'
            f'<div class="fm-stat__note">{"<br>".join(parts)}</div></div>'
        )
    cls = " fm-stats--compact" if compact else ""
    st.html(f'<div class="fm-stats{cls}">{"".join(cells)}{extra_html}</div>')


def decision_mix(decisions: dict) -> str:
    """Pending, confirmed and false-positive counts as one thin segmented bar with its legend."""
    parts = [
        ("pending", STATUS_LABELS[config.PENDING], decisions["pending"]),
        ("confirmed", STATUS_LABELS[config.CONFIRMED], decisions["confirmed"]),
        ("released", STATUS_LABELS[config.FALSE_POSITIVE], decisions["false_positive"]),
    ]
    segments = "".join(
        f'<span class="fm-mix__seg fm-tone-{tone}" style="flex:{n} 1 0" title="{escape(name)}: {n:,}"></span>'
        for tone, name, n in parts
        if n > 0
    )
    legend = "".join(
        f'<span class="fm-mix__item"><span class="fm-dot fm-tone-{tone}"></span><b>{n:,}</b>{escape(name)}</span>'
        for tone, name, n in parts
    )
    return (
        '<div class="fm-stat fm-stat--wide"><div class="fm-stat__label">Decisions in the window</div>'
        f'<div class="fm-mix__bar" role="img" aria-label="Share of alerts by decision">{segments}</div>'
        f'<div class="fm-mix__legend">{legend}</div></div>'
    )


# charts


@alt.theme.register("fraud_monitoring", enable=True)
def _chart_theme() -> alt.theme.ThemeConfig:
    return {
        "config": {
            "background": "transparent",
            "font": theme.FONT,
            "padding": {"left": 2, "right": 4, "top": 4, "bottom": 2},
            "view": {"stroke": None},
            "title": {
                "anchor": "start",
                "align": "left",
                "fontSize": 15,
                "fontWeight": 600,
                "color": theme.INK,
                "offset": 18,
                "subtitleColor": theme.INK_2,
                "subtitleFontSize": 13,
                "subtitlePadding": 4,
            },
            "axis": {
                "labelFont": theme.FONT,
                "titleFont": theme.FONT,
                "labelFontSize": 11.5,
                "labelColor": theme.INK_2,
                "titleColor": theme.INK_2,
                "titleFontSize": 12,
                "titleFontWeight": "normal",
                "titlePadding": 10,
                "gridColor": theme.GRID,
                "gridDash": [],
                "domainColor": theme.AXIS,
                "tickColor": theme.AXIS,
                "labelPadding": 6,
                "tickSize": 4,
            },
            "axisY": {
                "domain": False,
                "ticks": False,
                "tickCount": 5,
                "labelPadding": 10,
            },
            "axisX": {
                "grid": False,
                "labelFlush": True,
                "labelOverlap": "greedy",
                "labelSeparation": 10,
                "tickCount": 10,
            },
            "legend": {
                "orient": "top",
                "direction": "horizontal",
                "title": None,
                "labelColor": theme.INK_2,
                "labelFontSize": 12.5,
                "labelFont": theme.FONT,
                "symbolType": "stroke",
                "symbolStrokeWidth": 2,
                "symbolSize": 220,
                "padding": 0,
                "offset": 10,
            },
        }
    }


def chart(target, c: alt.Chart) -> None:
    """Draw a chart with the dashboard's own theme rather than Streamlit's."""
    target.altair_chart(c, width="stretch", theme=None)


def _x_axis(x: str) -> alt.X:
    return alt.X(
        f"{x}:Q",
        title=x.capitalize(),
        scale=alt.Scale(nice=False, zero=False),
        axis=alt.Axis(format="d", tickMinStep=1),
    )


def _crosshair(
    df: pd.DataFrame, x: str, tooltip: list, name: str
) -> tuple[alt.Chart, alt.Parameter]:
    """Vertical hairline that snaps to the nearest x and carries the readout for every series."""
    nearest = alt.selection_point(
        name=name,
        nearest=True,
        on="pointerover",
        clear="pointerout",
        fields=[x],
        empty=False,
    )
    rule = (
        alt.Chart(df)
        .mark_rule(color=theme.AXIS, strokeWidth=1)
        .encode(
            x=f"{x}:Q",
            opacity=alt.condition(nearest, alt.value(1), alt.value(0)),
            tooltip=tooltip,
        )
        .add_params(nearest)
    )
    return rule, nearest


def line(
    df: pd.DataFrame,
    x: str,
    y: str,
    title: str,
    y_format: str = ",.0f",
    rule: float | None = None,
    label: str | None = None,
) -> alt.LayerChart:
    """Single series in the accent blue: 2px line over a light wash, value labelled at the line end.

    Hovering anywhere snaps a crosshair to the nearest step; label names the value in that readout.
    Optional horizontal reference line.
    """
    label = label or y.replace("_", " ").capitalize()
    enc_x = _x_axis(x)
    enc_y = alt.Y(f"{y}:Q", title=None, axis=alt.Axis(format=y_format))
    base = alt.Chart(df, title=title)
    area = base.mark_area(color=theme.ACCENT, opacity=0.10, line=False).encode(
        x=enc_x, y=enc_y
    )
    stroke = base.mark_line(
        color=theme.ACCENT, strokeWidth=2, strokeJoin="round", strokeCap="round"
    ).encode(x=enc_x, y=enc_y)
    hair, nearest = _crosshair(
        df,
        x,
        [
            alt.Tooltip(f"{x}:Q", title=x.capitalize()),
            alt.Tooltip(f"{y}:Q", title=label, format=y_format),
        ],
        f"hover_{y}",
    )
    dot = {
        "color": theme.ACCENT,
        "size": 70,
        "filled": True,
        "stroke": theme.SURFACE,
        "strokeWidth": 2,
        "opacity": 1,
    }
    hover_dot = (
        alt.Chart(df)
        .mark_point(**dot)
        .encode(x=f"{x}:Q", y=f"{y}:Q")
        .transform_filter(nearest)
    )
    end = df.dropna(subset=[y]).sort_values(x).tail(1)
    end_dot = alt.Chart(end).mark_point(**dot).encode(x=f"{x}:Q", y=f"{y}:Q")
    end_label = (
        alt.Chart(end)
        .mark_text(align="left", dx=9, fontSize=12, fontWeight=600, color=theme.INK)
        .encode(x=f"{x}:Q", y=f"{y}:Q", text=alt.Text(f"{y}:Q", format=y_format))
    )
    layers = area + stroke
    if rule is not None:
        layers = layers + hrule(rule)
    return (layers + hair + end_dot + hover_dot + end_label).properties(
        height=CHART_HEIGHT
    )


def hrule(value: float) -> alt.Chart:
    """Dashed horizontal reference line, e.g. the threshold tau."""
    return (
        alt.Chart(pd.DataFrame({"y": [value]}))
        .mark_rule(color=theme.INK_2, strokeDash=[4, 4], strokeWidth=1)
        .encode(y="y:Q")
    )


def multi_line(
    df: pd.DataFrame,
    x: str,
    series: list[str],
    title: str,
    y_format: str = ".2f",
    ordered: bool = False,
) -> alt.LayerChart:
    """Several series on one axis, with a legend and a name at each line end.

    The first series takes the accent blue. ordered=True draws the rest as lighter
    steps of the same blue (levels of one measure, e.g. percentiles); otherwise the
    second series is charcoal, the only other ink the palette allows a series.
    """
    names = {s: s.replace("_", " ").capitalize() for s in series}
    long = df.melt(
        id_vars=[x], value_vars=series, var_name="series", value_name="value"
    )
    long["series"] = long["series"].map(names)
    palette = (
        [theme.ACCENT, theme.ACCENT_LIGHT]
        if ordered
        else [theme.ACCENT, theme.INK, theme.INK_3]
    )
    color = alt.Color(
        "series:N",
        scale=alt.Scale(domain=list(names.values()), range=palette[: len(series)]),
    )
    enc_x = _x_axis(x)
    lines = (
        alt.Chart(long, title=title)
        .mark_line(strokeWidth=2, strokeJoin="round", strokeCap="round")
        .encode(
            x=enc_x,
            y=alt.Y("value:Q", title=None, axis=alt.Axis(format=y_format)),
            color=color,
        )
    )
    hair, nearest = _crosshair(
        df,
        x,
        [alt.Tooltip(f"{x}:Q", title=x.capitalize())]
        + [alt.Tooltip(f"{s}:Q", title=names[s], format=y_format) for s in series],
        f"hover_{'_'.join(series)}",
    )
    dot = {
        "size": 70,
        "filled": True,
        "stroke": theme.SURFACE,
        "strokeWidth": 2,
        "opacity": 1,
    }
    hover_dots = (
        alt.Chart(long)
        .mark_point(**dot)
        .encode(x=f"{x}:Q", y="value:Q", color=color)
        .transform_filter(nearest)
    )
    ends = (
        long.dropna(subset=["value"])
        .sort_values(x)
        .groupby("series", as_index=False)
        .last()
    )
    end_dots = (
        alt.Chart(ends).mark_point(**dot).encode(x=f"{x}:Q", y="value:Q", color=color)
    )
    # names sit in text ink; the coloured dot beside each carries the identity
    labels = (
        alt.Chart(ends)
        .mark_text(align="left", dx=9, fontSize=12, color=theme.INK)
        .encode(x=f"{x}:Q", y="value:Q", text="series:N")
    )
    return (lines + hair + end_dots + hover_dots + labels).properties(
        height=CHART_HEIGHT
    )


def bar(df: pd.DataFrame, x: str, y: str, title: str) -> alt.LayerChart:
    """Ranked horizontal bars, one colour for the whole series, value at each tip."""
    hover = alt.selection_point(
        name=f"hover_bar_{x}",
        on="pointerover",
        clear="pointerout",
        fields=[y],
        empty=False,
    )
    base = alt.Chart(df, title=title).encode(
        x=alt.X(f"{x}:Q", axis=None),
        y=alt.Y(
            f"{y}:N",
            sort="-x",
            title=None,
            axis=alt.Axis(
                domain=False, ticks=False, labelColor=theme.INK, labelFontSize=12.5
            ),
        ),
        tooltip=[
            alt.Tooltip(f"{y}:N", title=y.capitalize()),
            alt.Tooltip(f"{x}:Q", title=x.capitalize(), format=",.0f"),
        ],
    )
    bars = (
        base.mark_bar(color=theme.ACCENT, size=18, cornerRadiusEnd=4)
        .encode(opacity=alt.condition(hover, alt.value(0.78), alt.value(1)))
        .add_params(hover)
    )
    values = base.mark_text(
        align="left", dx=7, fontSize=12, fontWeight=600, color=theme.INK
    ).encode(text=alt.Text(f"{x}:Q", format=",.0f"))
    return (bars + values).properties(height=alt.Step(34))
