"""core use-case - review an alert with its context, then confirm fraud or release it."""

import streamlit as st

from big_data_analytics.dashboard import config, db, logic, ui

st.title("Alert queue")

window = st.sidebar.slider("Look-back (steps)", 1, 72, config.DEFAULT_LOOKBACK_STEPS, key="alert_window")
capacity = st.sidebar.number_input(
    "Analyst capacity (alerts per step)", 1, 500, config.DEFAULT_ANALYST_CAPACITY, key="capacity"
)
show_all = st.sidebar.toggle("Include decided alerts", value=False)
analyst = st.sidebar.text_input("Analyst", value=st.session_state.get("analyst", "analyst-1"), key="analyst")


#the queue table is not auto-refreshed: a refresh would reorder rows under the analyst's selection.
#small fragment only reports new alerts
@st.fragment(run_every=f"{config.REFRESH_SECONDS}s")
def new_alert_banner(loaded_latest: int | None) -> None:
    steps = ui.last_steps(1)
    if steps and loaded_latest is not None and steps[-1] > loaded_latest:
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
c1, c2, c3, c4 = st.columns(4)
c1.metric("Pending", decisions["pending"])
c2.metric("Over capacity", summary["over_capacity"], help="Alerts ranked below the analyst capacity in their step")
c3.metric("Confirmed / false positive", f"{decisions['confirmed']} / {decisions['false_positive']}")
c4.metric(
    "Confirmed share",
    "-" if decisions["confirmed_share"] is None else f"{decisions['confirmed_share']:.0%}",
    help="Analyst-confirmed precision over decided alerts",
)

queue = logic.alert_queue(all_alerts, capacity, pending_only=not show_all)
if queue.empty:
    st.success("No pending alerts in the window.")
    st.stop()

columns = ["step", "anomaly_score", "rank_in_step", "within_capacity", "type", "amount", "name_orig", "name_dest", "status"]
event = st.dataframe(
    queue[columns],
    hide_index=True,
    use_container_width=True,
    on_select="rerun",
    selection_mode="single-row",
    #new key after each decision clears the selection, so the next row is
    #never shown under the previous one's context by accident.
    key=f"queue_table_{st.session_state.get('queue_version', 0)}",
    column_config={
        "anomaly_score": st.column_config.ProgressColumn("score", min_value=0.0, max_value=1.0, format="%.3f"),
        "rank_in_step": st.column_config.NumberColumn("rank"),
        "within_capacity": st.column_config.CheckboxColumn("in capacity"),
        "amount": st.column_config.NumberColumn(format="%.2f"),
    },
)

rows = event.selection.rows
if not rows:
    st.caption("Select an alert to see its context and record a decision.")
    st.stop()

alert = queue.iloc[rows[0]]
st.divider()
st.subheader(f"{alert['type']} {alert['amount']:,.2f}: {alert['name_orig']} → {alert['name_dest']}")
st.caption(f"Step {alert['step']} · score {alert['anomaly_score']:.4f} · model {alert['model_version']} · status {alert['status']}")

s = ui.session()
left, right = st.columns(2)

with left:
    st.markdown("**Sender: logins in the previous 24 h**")
    logins = db.login_events(s, alert["name_orig"], int(alert["event_time"]), config.LOGIN_CONTEXT_SECONDS)
    ls = logic.login_summary(logins, int(alert["event_time"]))
    a, b, c = st.columns(3)
    a.metric("Failed logins", ls["failed"])
    b.metric("Devices", ls["devices"])
    c.metric(
        "Min since last login",
        "-" if ls["minutes_since_last_success"] is None else ls["minutes_since_last_success"],
    )
    if not logins.empty:
        st.dataframe(
            logins.sort_values("event_time", ascending=False)[
                ["event_time", "event_type", "device_id", "device_type", "operating_system", "browser"]
            ],
            hide_index=True,
            use_container_width=True,
        )

with right:
    st.markdown("**Recipient history**")
    profile = db.recipient_profile(s, alert["name_dest"])
    if profile is None:
        st.caption("No history for this recipient: first-seen account.")
    else:
        a, b, c = st.columns(3)
        a.metric("Transactions", profile["tx_count"])
        b.metric("Distinct senders", profile["distinct_senders"])
        c.metric("Cash-outs", profile["cash_out_count"])
        st.caption(
            f"Average {profile['avg_amount']:,.2f}, max {profile['max_amount']:,.2f}; "
            f"seen steps {profile['first_step']}-{profile['last_step']}."
        )

if alert["status"] != config.PENDING:
    st.caption(f"Decided: {alert['status']} by {alert.get('decided_by')} at {alert.get('decided_at')}.")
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
        st.session_state["last_decision"] = f"{status} recorded for {alert['tx_id']}."
    else:
        st.session_state["last_decision"] = f"Not recorded: alert is already {current}."
    st.session_state["queue_version"] = st.session_state.get("queue_version", 0) + 1
    st.cache_data.clear()


b1, b2, _ = st.columns([1, 1, 3])
b1.button("Confirm fraud · freeze", type="primary", on_click=decide, args=(config.CONFIRMED,))
b2.button("False positive · release", on_click=decide, args=(config.FALSE_POSITIVE,))

if msg := st.session_state.pop("last_decision", None):
    st.toast(msg)

