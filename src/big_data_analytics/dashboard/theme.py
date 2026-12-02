"""Visual language of the dashboard: colour tokens and the global stylesheet.

One accent (blue) on neutral surfaces. Red, orange and green are reserved for
fraud statuses (confirmed fraud, pending review / anomaly, released) and are
never used for decoration or for chart series.
"""

from __future__ import annotations

# surfaces and ink
PAPER = "#F5F6F7"  # page plane, cool off-white
SURFACE = "#FFFFFF"  # panels, tables, chart surface
INK = "#23262B"  # charcoal, primary text
INK_2 = "#6A6F78"  # secondary text, axis labels
INK_3 = "#8A8F98"  # tertiary text, placeholders
LINE = "#E3E5E8"  # hairlines
GRID = "#ECEEF0"  # chart gridlines
AXIS = "#C9CDD2"  # chart baseline, crosshair
RAIL = "#E9EBEE"  # tracks, neutral label background

# accent: the only non-status colour
ACCENT = "#3A6FC9"
ACCENT_LIGHT = "#8FB4EA"  # lighter step of the same hue, for ordered series
ACCENT_WASH = "#EAF0FA"

# fraud statuses: (text ink, fill, tinted background)
RED = ("#C2362F", "#D4483F", "#FBECEA")  # confirmed fraud, failed login
ORANGE = ("#B25A0B", "#E0862A", "#FCF1E3")  # pending review, anomaly
GREEN = ("#1F7A45", "#2F9E5B", "#E6F3EA")  # released as false positive

# label backgrounds inside tables: strong enough to tell apart at row height, dark text stays readable
LABEL_ORANGE = "#F9DDB8"
LABEL_RED = "#F7C8C3"
LABEL_GREEN = "#C4E6D0"
LABEL_NEUTRAL = "#E9EBEE"

FONT = (
    '-apple-system, BlinkMacSystemFont, "SF Pro Text", "Helvetica Neue", '
    '"Segoe UI", Roboto, Arial, sans-serif'
)

CSS = f"""
:root {{
  --paper: {PAPER}; --surface: {SURFACE};
  --ink: {INK}; --ink-2: {INK_2}; --ink-3: {INK_3};
  --line: {LINE}; --rail: {RAIL};
  --accent: {ACCENT}; --accent-wash: {ACCENT_WASH};
  --red: {RED[0]}; --red-fill: {RED[1]}; --red-bg: {RED[2]};
  --orange: {ORANGE[0]}; --orange-fill: {ORANGE[1]}; --orange-bg: {ORANGE[2]};
  --green: {GREEN[0]}; --green-fill: {GREEN[1]}; --green-bg: {GREEN[2]};
  --radius: 18px;
}}

/* ---------- page frame ---------- */
[data-testid="stAppViewContainer"] {{ background: var(--paper); }}
[data-testid="stHeader"] {{ background: transparent; height: 0; }}
[data-testid="stMainBlockContainer"] {{
  max-width: 1320px; padding: 28px 40px 96px;
}}
html, body, [data-testid="stAppViewContainer"] {{
  -webkit-font-smoothing: antialiased; text-rendering: optimizeLegibility;
}}

/* ---------- top bar: wordmark, segmented navigation, live status ---------- */
.st-key-topbar {{ padding-bottom: 36px; }}
.st-key-topbar > :first-child, .st-key-topbar > :last-child {{ flex: 1 1 0; min-width: 0; }}
.st-key-topbar > :nth-child(2) {{ flex: 0 0 auto; width: auto; }}
.st-key-topbar > :last-child [data-testid="stVerticalBlock"] {{ align-items: flex-end; }}
.fm-brand {{
  display: flex; align-items: center; gap: 10px;
  font-size: 15px; font-weight: 600; letter-spacing: -0.01em; color: var(--ink);
  white-space: nowrap;
}}
.fm-brand__mark {{
  width: 18px; height: 18px; border-radius: 50%;
  border: 1.5px solid var(--ink); position: relative; flex: none;
}}
.fm-brand__mark::after {{
  content: ""; position: absolute; inset: 4px; border-radius: 50%; background: var(--accent);
}}
.st-key-nav {{
  background: var(--rail); border-radius: 11px; padding: 3px; gap: 2px;
  width: fit-content; flex: none;
}}
.st-key-nav [data-testid="stPageLink"] {{ width: auto; }}
.st-key-nav [data-testid="stPageLink"] a {{
  padding: 6px 16px; border-radius: 8px; background: transparent;
  transition: background-color .18s ease, box-shadow .18s ease;
}}
.st-key-nav [data-testid="stPageLink"] a p {{
  font-size: 13.5px; font-weight: 500; color: var(--ink-2); white-space: nowrap;
}}
.st-key-nav [data-testid="stPageLink"] a:hover {{ background: rgba(255,255,255,.55); }}
.st-key-nav [data-testid="stPageLink"] a:hover p {{ color: var(--ink); }}
.st-key-nav [data-testid="stPageLink"] a:focus-visible {{ outline: 2px solid var(--accent); outline-offset: 1px; }}

.fm-live {{
  display: flex; align-items: center; justify-content: flex-end; gap: 8px;
  font-size: 13px; color: var(--ink-2); white-space: nowrap; font-variant-numeric: tabular-nums;
}}
.fm-live strong {{ color: var(--ink); font-weight: 600; }}
.fm-live__dot {{
  width: 7px; height: 7px; border-radius: 50%; background: var(--accent);
  box-shadow: 0 0 0 0 rgba(58,111,201,.45); animation: fm-pulse 2.4s ease-out infinite;
}}
.fm-live--idle .fm-live__dot {{ background: var(--ink-3); animation: none; }}
@keyframes fm-pulse {{
  0% {{ box-shadow: 0 0 0 0 rgba(58,111,201,.45); }}
  70%, 100% {{ box-shadow: 0 0 0 7px rgba(58,111,201,0); }}
}}
@media (prefers-reduced-motion: reduce) {{
  .fm-live__dot {{ animation: none; }}
  * {{ transition: none !important; }}
}}

/* ---------- page title ---------- */
.fm-title h1 {{
  font-size: 40px; line-height: 1.1; font-weight: 600; letter-spacing: -0.028em;
  color: var(--ink); margin: 0; padding: 0;
}}
.fm-title p {{
  font-size: 17px; line-height: 1.45; color: var(--ink-2); margin: 10px 0 0; max-width: 62ch;
}}
.fm-section {{
  font-size: 22px; font-weight: 600; letter-spacing: -0.018em; color: var(--ink);
  margin: 20px 0 0;
}}
.fm-section small {{ display: block; font-size: 14px; font-weight: 400; letter-spacing: 0; color: var(--ink-2); margin-top: 4px; }}

/* ---------- filter row ---------- */
[class*="st-key-filters"] {{ padding: 14px 0 6px; }}
[data-testid="stWidgetLabel"] p {{ font-size: 13px; color: var(--ink-2); }}
[data-testid="stTextInputRootElement"], [data-testid="stNumberInputContainer"] {{
  background: var(--surface); border-radius: 10px;
}}
[data-testid="stTextInputRootElement"] input, [data-testid="stNumberInputContainer"] input {{
  background: var(--surface); font-variant-numeric: tabular-nums;
}}

/* ---------- KPI strip: one surface, hairline-divided, first figure leads ---------- */
.fm-stats {{
  margin: 6px 0 22px;
  display: flex; flex-wrap: wrap; background: var(--surface);
  border: 1px solid var(--line); border-radius: var(--radius); overflow: hidden;
}}
.fm-stat {{
  flex: 1 1 170px; min-width: 0; padding: 22px 26px 22px;
  display: flex; flex-direction: column; justify-content: flex-end;
  box-shadow: -1px 0 0 var(--line), 0 -1px 0 var(--line);
}}
.fm-stat--hero {{ flex: 1.25 1 220px; }}
.fm-stat--wide {{ flex: 2.1 1 340px; }}
.fm-stat__label {{ font-size: 13px; color: var(--ink-2); margin-bottom: auto; padding-bottom: 14px; }}
.fm-stat__value {{
  font-size: 30px; line-height: 1.05; font-weight: 600; letter-spacing: -0.022em; color: var(--ink);
  overflow-wrap: anywhere;
}}
.fm-stat--hero .fm-stat__value {{ font-size: 60px; letter-spacing: -0.035em; line-height: .95; }}
.fm-stat__note {{ font-size: 12.5px; line-height: 1.4; color: var(--ink-3); margin-top: 8px; min-height: 17px; }}
.fm-delta {{ font-weight: 600; color: var(--ink-2); font-variant-numeric: tabular-nums; }}
.fm-delta--bad {{ color: var(--red); }}
.fm-delta--good {{ color: var(--green); }}
.fm-stats--compact {{ margin: 0; border-radius: 14px; background: var(--paper); border-color: transparent; }}
.fm-stats--compact .fm-stat {{ padding: 16px 18px; flex-basis: 110px; box-shadow: -1px 0 0 var(--surface), 0 -1px 0 var(--surface); }}
.fm-stats--compact .fm-stat__value {{ font-size: 26px; }}
.fm-stats--compact .fm-stat__label {{ padding-bottom: 10px; }}

/* decision mix: thin segmented bar + legend carrying the counts */
.fm-mix__bar {{ display: flex; gap: 2px; height: 8px; margin: 2px 0 14px; }}
.fm-mix__seg {{ border-radius: 4px; min-width: 4px; }}
.fm-mix__legend {{ display: flex; flex-wrap: wrap; gap: 6px 22px; }}
.fm-mix__item {{ display: flex; align-items: baseline; gap: 7px; font-size: 13px; color: var(--ink-2); white-space: nowrap; }}
.fm-mix__item b {{ font-size: 17px; font-weight: 600; color: var(--ink); letter-spacing: -0.01em; }}
.fm-dot {{ width: 8px; height: 8px; border-radius: 50%; display: inline-block; flex: none; align-self: center; }}
.fm-tone-pending {{ background: var(--orange-fill); }}
.fm-tone-confirmed {{ background: var(--red-fill); }}
.fm-tone-released {{ background: var(--green-fill); }}

/* ---------- labels ---------- */
.fm-pill {{
  display: inline-flex; align-items: center; gap: 6px; height: 24px; padding: 0 10px;
  border-radius: 999px; font-size: 12.5px; font-weight: 500; white-space: nowrap;
  background: var(--rail); color: var(--ink);
}}
.fm-pill--pending {{ background: var(--orange-bg); color: var(--orange); }}
.fm-pill--confirmed {{ background: var(--red-bg); color: var(--red); }}
.fm-pill--released {{ background: var(--green-bg); color: var(--green); }}
.fm-pill .fm-dot {{ width: 6px; height: 6px; background: currentColor; }}

/* ---------- panels (charts, tables, the case sheet) ---------- */
[class*="st-key-panel"] {{
  background: var(--surface); border: 1px solid var(--line) !important;
  border-radius: var(--radius); padding: 22px 24px 18px;
}}
.st-key-panel_case {{ padding: 30px 32px 28px; }}

.fm-case {{ display: flex; flex-wrap: wrap; gap: 28px 56px; align-items: flex-end; justify-content: space-between; }}
.fm-case__labels {{ display: flex; gap: 8px; margin-bottom: 16px; }}
.fm-case__amount {{
  font-size: 48px; line-height: 1; font-weight: 600; letter-spacing: -0.032em; color: var(--ink);
}}
.fm-flow {{ display: flex; align-items: center; gap: 14px; margin-top: 20px; }}
.fm-acct {{ display: flex; flex-direction: column; gap: 2px; font-size: 16px; font-weight: 500; color: var(--ink); font-variant-numeric: tabular-nums; }}
.fm-acct small {{ font-size: 12.5px; font-weight: 400; color: var(--ink-3); }}
.fm-flow__line {{ width: 56px; height: 1px; background: var(--axis, {AXIS}); position: relative; align-self: flex-end; margin-bottom: 11px; }}
.fm-flow__line::after {{
  content: ""; position: absolute; right: 0; top: -3px; width: 7px; height: 7px;
  border-top: 1px solid {AXIS}; border-right: 1px solid {AXIS}; transform: rotate(45deg);
}}
.fm-facts {{ display: grid; grid-template-columns: auto auto; gap: 9px 28px; margin: 0; font-size: 14px; align-items: center; }}
.fm-facts dt {{ color: var(--ink-3); }}
.fm-facts dd {{ margin: 0; color: var(--ink); font-weight: 500; font-variant-numeric: tabular-nums; display: flex; align-items: center; gap: 10px; }}
.fm-meter {{ width: 120px; height: 6px; border-radius: 3px; background: var(--accent-wash); overflow: hidden; display: inline-block; }}
.fm-meter i {{ display: block; height: 100%; border-radius: 3px; background: var(--accent); }}
.fm-sub {{ font-size: 15px; font-weight: 600; color: var(--ink); margin: 8px 0 2px; }}
.fm-sub small {{ font-weight: 400; color: var(--ink-3); font-size: 13px; margin-left: 6px; }}
.fm-rule {{ height: 1px; background: var(--line); margin: 14px 0 6px; }}
.fm-note {{ font-size: 13px; line-height: 1.5; color: var(--ink-2); margin: 0; }}
.fm-empty {{
  border: 1px dashed {AXIS}; border-radius: var(--radius); padding: 30px 28px;
  font-size: 15px; color: var(--ink-2); text-align: center;
}}
.fm-empty code {{ font-size: 13px; color: var(--ink); background: var(--rail); padding: 2px 6px; border-radius: 6px; }}

/* ---------- native widgets, tuned ---------- */
[data-testid="stDataFrame"] {{ border-radius: 12px; }}
button[data-testid^="stBaseButton"] {{
  border-radius: 999px; padding: 9px 20px; font-weight: 500;
  transition: background-color .15s ease, border-color .15s ease, transform .08s ease;
}}
button[data-testid^="stBaseButton"]:active {{ transform: scale(.98); }}
button[data-testid="stBaseButton-secondary"] {{ background: var(--surface); border-color: {AXIS}; }}
button[data-testid="stBaseButton-secondary"]:hover {{ border-color: var(--ink); color: var(--ink); }}
button[data-testid^="stBaseButton"]:focus-visible {{ outline: 2px solid var(--accent); outline-offset: 2px; }}
[data-testid="stAlert"] {{ border-radius: 12px; }}
[data-testid="stCaptionContainer"] p {{ color: var(--ink-3); font-size: 13px; }}
[data-testid="stExpander"] details {{ border-radius: 12px; border-color: var(--line); background: var(--surface); }}

/* chart tooltip: the value leads, the label follows */
#vg-tooltip-element.vg-tooltip {{
  font-family: {FONT}; font-size: 12.5px; color: {INK};
  background: rgba(255,255,255,.96); border: 1px solid {LINE}; border-radius: 10px;
  box-shadow: 0 8px 24px rgba(35,38,43,.10); padding: 9px 12px;
}}
#vg-tooltip-element.vg-tooltip td.key {{ color: {INK_2}; font-weight: 400; text-align: left; padding-right: 14px; }}
#vg-tooltip-element.vg-tooltip td.value {{ color: {INK}; font-weight: 600; text-align: right; font-variant-numeric: tabular-nums; }}

@media (max-width: 760px) {{
  [data-testid="stMainBlockContainer"] {{ padding: 18px 16px 64px; }}
  .fm-title h1 {{ font-size: 30px; }}
  .fm-stat--hero .fm-stat__value {{ font-size: 44px; }}
  .fm-case__amount {{ font-size: 34px; }}
}}
"""


def nav_active_css(position: int) -> str:
    """Style for the current page in the top-bar segmented control (1-based position)."""
    link = f".st-key-nav > div:nth-child({position}) a"
    return (
        f"{link} {{ background: var(--surface); "
        "box-shadow: 0 1px 2px rgba(35,38,43,.10), 0 0 0 .5px rgba(35,38,43,.06); }} "
        f"{link} p {{ color: var(--ink) !important; font-weight: 600 !important; }}"
    )
