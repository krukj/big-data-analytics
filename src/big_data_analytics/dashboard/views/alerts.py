"""core use-case - review an alert with its context, then confirm fraud or release it."""

from html import escape

import streamlit as st

from big_data_analytics.dashboard import config, db, logic, ui

ui.page_header(
    "Alert queue",
    "Review each alert with its context, then confirm fraud or release it.",
)

with ui.filter_row("alerts"):
    window = st.slider(
        "Look-back (steps)",
        1,
        72,
        config.DEFAULT_LOOKBACK_STEPS,
        key="alert_window",
        width=300,
    )
    capacity = st.number_input(
        "Analyst capacity (alerts per step)",
        1,
        500,
        config.DEFAULT_ANALYST_CAPACITY,
        key="capacity",
        width=230,
    )
    analyst = st.text_input(
        "Analyst",
        value=st.session_state.get("analyst", "analyst-1"),
        key="analyst",
        width=200,
    )
    show_all = st.toggle("Include decided alerts", value=False)


# the queue table is not auto-refreshed: a refresh would reorder rows under the analyst's selection.
# small fragment only reports new alerts
@st.fragment(run_every=f"{config.REFRESH_SECONDS}s")
def new_alert_banner(loaded_latest: int | None) -> None:
    steps = ui.last_steps(1)
    if steps and loaded_latest is not None and steps[-1] > loaded_latest:
        with st.container(horizontal=True, vertical_alignment="center"):
            st.info(f"New step {steps[-1]} arrived since the queue was loaded.")
            if st.button("Reload queue"):
                st.cache_data.clear()
                st.rerun()


steps = ui.last_steps(window)
if not steps:
    ui.no_data("no alerts in alerts_by_step")
    st.stop()

all_alerts = ui.alerts(tuple(steps))
new_alert_banner(steps[-1])

summary = logic.capacity_summary(all_alerts, capacity)
decisions = logic.decision_summary(all_alerts)
ui.stat_strip(
    [
        ui.stat("Pending", f"{decisions['pending']:,}", kind="hero"),
        ui.stat(
            "Over capacity",
            f"{summary['over_capacity']:,}",
            note="Alerts ranked below the analyst capacity in their step",
        ),
        ui.stat(
            "Confirmed share",
            "–"
            if decisions["confirmed_share"] is None
            else f"{decisions['confirmed_share']:.0%}",
            note="Analyst-confirmed precision over decided alerts",
        ),
    ],
    extra_html=ui.decision_mix(decisions),
)

queue = logic.alert_queue(all_alerts, capacity, pending_only=not show_all)
if queue.empty:
    st.success("No pending alerts in the window.")
    st.stop()

columns = [
    "step",
    "anomaly_score",
    "rank_in_step",
    "within_capacity",
    "type",
    "amount",
    "name_orig",
    "name_dest",
    "status",
]
# display copy only: row order is unchanged, so selected positions still index `queue`
table = queue[columns].assign(
    type=queue["type"].map(ui.type_label), status=ui.as_labels(queue["status"])
)
event = st.dataframe(
    table,
    hide_index=True,
    width="stretch",
    on_select="rerun",
    selection_mode="single-row",
    # new key after each decision clears the selection, so the next row is
    # never shown under the previous one's context by accident.
    key=f"queue_table_{st.session_state.get('queue_version', 0)}",
    column_config={
        "step": st.column_config.NumberColumn("Step"),
        "anomaly_score": st.column_config.ProgressColumn(
            "Score", min_value=0.0, max_value=1.0, format="%.3f"
        ),
        "rank_in_step": st.column_config.NumberColumn("Rank"),
        "within_capacity": st.column_config.CheckboxColumn("In capacity"),
        "type": st.column_config.TextColumn("Type"),
        "amount": st.column_config.NumberColumn("Amount", format="%.2f"),
        "name_orig": st.column_config.TextColumn("Sender"),
        "name_dest": st.column_config.TextColumn("Recipient"),
        "status": ui.status_column(),
    },
)

rows = event.selection.rows
if not rows:
    st.caption("Select an alert to see its context and record a decision.")
    st.stop()

alert = queue.iloc[rows[0]]
score = float(alert["anomaly_score"])

with ui.panel("case"):
    st.html(
        '<div class="fm-case"><div>'
        f'<div class="fm-case__labels">{ui.pill(ui.type_label(alert["type"]))}{ui.status_pill(alert["status"])}</div>'
        f'<div class="fm-case__amount">{alert["amount"]:,.2f}</div>'
        '<div class="fm-flow">'
        f'<span class="fm-acct"><small>Sender</small>{escape(str(alert["name_orig"]))}</span>'
        '<span class="fm-flow__line"></span>'
        f'<span class="fm-acct"><small>Recipient</small>{escape(str(alert["name_dest"]))}</span>'
        "</div></div>"
        '<dl class="fm-facts">'
        f"<dt>Anomaly score</dt><dd>{score:.4f}"
        f'<span class="fm-meter"><i style="width:{min(max(score, 0.0), 1.0):.1%}"></i></span></dd>'
        f"<dt>Step</dt><dd>{alert['step']}</dd>"
        f"<dt>Model</dt><dd>{escape(str(alert['model_version']))}</dd>"
        "</dl></div>"
        '<div class="fm-rule"></div>'
    )

    s = ui.session()
    left, right = st.columns(2, gap="large")

    with left:
        ui.subheading("Sender", "logins in the previous 24 h")
        logins = db.login_events(
            s,
            alert["name_orig"],
            int(alert["event_time"]),
            config.LOGIN_CONTEXT_SECONDS,
        )
        ls = logic.login_summary(logins, int(alert["event_time"]))
        ui.stat_strip(
            [
                ui.stat("Failed logins", ls["failed"]),
                ui.stat("Devices", ls["devices"]),
                ui.stat(
                    "Min since last login",
                    "–"
                    if ls["minutes_since_last_success"] is None
                    else ls["minutes_since_last_success"],
                ),
            ],
            compact=True,
        )
        if not logins.empty:
            login_table = logins.sort_values("event_time", ascending=False)[
                [
                    "event_time",
                    "event_type",
                    "device_id",
                    "device_type",
                    "operating_system",
                    "browser",
                ]
            ]
            st.dataframe(
                login_table.assign(event_type=ui.as_labels(login_table["event_type"])),
                hide_index=True,
                width="stretch",
                column_config={
                    "event_time": st.column_config.NumberColumn("Event time"),
                    "event_type": ui.label_column(
                        "Event",
                        ui.EVENT_LABELS,
                        [ui.theme.LABEL_NEUTRAL, ui.theme.LABEL_RED],
                        width=120,
                    ),
                    "device_id": st.column_config.TextColumn("Device"),
                    "device_type": st.column_config.TextColumn("Device type"),
                    "operating_system": st.column_config.TextColumn("Operating system"),
                    "browser": st.column_config.TextColumn("Browser"),
                },
            )

    with right:
        ui.subheading("Recipient", "history")
        profile = db.recipient_profile(s, alert["name_dest"])
        if profile is None:
            ui.note("No history for this recipient: first-seen account.")
        else:
            ui.stat_strip(
                [
                    ui.stat("Transactions", f"{profile['tx_count']:,}"),
                    ui.stat("Distinct senders", f"{profile['distinct_senders']:,}"),
                    ui.stat("Cash-outs", f"{profile['cash_out_count']:,}"),
                ],
                compact=True,
            )
            ui.note(
                f"Average {profile['avg_amount']:,.2f}, max {profile['max_amount']:,.2f}; "
                f"seen steps {profile['first_step']}-{profile['last_step']}."
            )

    if alert["status"] != config.PENDING:
        ui.note(
            f"Decided: {ui.status_label(alert['status'])} by {alert.get('decided_by')} at {alert.get('decided_at')}."
        )
        st.stop()

    def decide(status: str) -> None:
        applied, current = db.record_decision(
            s,
            int(alert["step"]),
            float(alert["anomaly_score"]),
            alert["tx_id"],
            status,
            analyst,
        )
        if applied:
            st.session_state["last_decision"] = (
                f"{status} recorded for {alert['tx_id']}."
            )
        else:
            st.session_state["last_decision"] = (
                f"Not recorded: alert is already {current}."
            )
        st.session_state["queue_version"] = st.session_state.get("queue_version", 0) + 1
        st.cache_data.clear()

    st.html('<div class="fm-rule"></div>')
    with st.container(horizontal=True, vertical_alignment="center", key="decision"):
        st.button(
            "Confirm fraud and freeze",
            type="primary",
            on_click=decide,
            args=(config.CONFIRMED,),
        )
        st.button(
            "False positive, release", on_click=decide, args=(config.FALSE_POSITIVE,)
        )
        st.caption(f"Recorded as {analyst}.")

if msg := st.session_state.pop("last_decision", None):
    st.toast(msg)
