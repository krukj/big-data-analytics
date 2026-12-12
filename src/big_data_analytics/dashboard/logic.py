"""Pure transformations behind the dashboard views"""

from __future__ import annotations

import pandas as pd

from big_data_analytics.dashboard import config


def alert_queue(
    alerts: pd.DataFrame, capacity_per_step: int, pending_only: bool = True
) -> pd.DataFrame:
    """Rank alerts for review.

    rank_in_step: position by anomaly_score within the alert's step (1 = highest).
    within_capacity: rank_in_step <= analyst capacity per simulated hour. The
    report's threshold (99th percentile of training scores) is not tied to how
    many alerts the fraud team can review, so the queue shows both.
    """
    if alerts.empty:
        return alerts.assign(
            rank_in_step=pd.Series(dtype=int), within_capacity=pd.Series(dtype=bool)
        )
    df = alerts.copy()
    df["status"] = df["status"].fillna(config.PENDING)
    df["rank_in_step"] = (
        df.groupby("step")["anomaly_score"]
        .rank(method="first", ascending=False)
        .astype(int)
    )
    df["within_capacity"] = df["rank_in_step"] <= capacity_per_step
    if pending_only:
        df = df[df["status"] == config.PENDING]
    return df.sort_values(
        ["within_capacity", "anomaly_score"],
        ascending=[False, False],
        ignore_index=True,
    )


def capacity_summary(alerts: pd.DataFrame, capacity_per_step: int) -> dict:
    """How many alerts per step exceed what the analyst can review."""
    if alerts.empty:
        return {"alerts": 0, "steps": 0, "over_capacity": 0, "max_per_step": 0}
    per_step = alerts.groupby("step").size()
    return {
        "alerts": int(per_step.sum()),
        "steps": int(per_step.size),
        "over_capacity": int((per_step - capacity_per_step).clip(lower=0).sum()),
        "max_per_step": int(per_step.max()),
    }


def login_summary(logins: pd.DataFrame, tx_event_time: int) -> dict:
    """Account-takeover signals from login activity before a transaction."""
    if logins.empty:
        return {
            "logins": 0,
            "failed": 0,
            "devices": 0,
            "minutes_since_last_success": None,
        }
    success = logins[logins["event_type"] == "LOGIN_SUCCESS"]
    last_success = None
    if not success.empty:
        last_success = round((tx_event_time - int(success["event_time"].max())) / 60, 1)
    return {
        "logins": len(logins),
        "failed": int((logins["event_type"] == "LOGIN_FAILED").sum()),
        "devices": int(logins["device_id"].nunique()),
        "minutes_since_last_success": last_success,
    }


def decision_summary(alerts: pd.DataFrame) -> dict:
    """Analyst outcomes over the given alerts.

    confirmed_share is the analyst-confirmed precision of the alerts
    decided so far; it is the business counterpart of model precision
    against the PaySim label.
    """
    if alerts.empty:
        return {
            "pending": 0,
            "confirmed": 0,
            "false_positive": 0,
            "confirmed_share": None,
        }
    status = alerts["status"].fillna(config.PENDING)
    confirmed = int((status == config.CONFIRMED).sum())
    false_pos = int((status == config.FALSE_POSITIVE).sum())
    decided = confirmed + false_pos
    return {
        "pending": int((status == config.PENDING).sum()),
        "confirmed": confirmed,
        "false_positive": false_pos,
        "confirmed_share": round(confirmed / decided, 3) if decided else None,
    }


def live_series(
    tx_counts: pd.DataFrame, alert_counts: pd.DataFrame, steps: list[int]
) -> pd.DataFrame:
    """Transactions, anomalies and anomaly rate per step, zero-filled."""
    base = pd.DataFrame({"step": steps})
    tx = (
        tx_counts.rename(columns={"n": "transactions"})
        if not tx_counts.empty
        else pd.DataFrame(columns=["step", "transactions"])
    )
    al = (
        alert_counts.rename(columns={"n": "anomalies"})
        if not alert_counts.empty
        else pd.DataFrame(columns=["step", "anomalies"])
    )
    out = base.merge(tx, on="step", how="left").merge(al, on="step", how="left")
    out[["transactions", "anomalies"]] = (
        out[["transactions", "anomalies"]].fillna(0).astype(int)
    )
    out["anomaly_rate"] = (
        out["anomalies"] / out["transactions"].where(out["transactions"] > 0)
    ).fillna(0.0)
    return out


def type_totals(stats: pd.DataFrame) -> pd.DataFrame:
    """Sum per-step type maps (count_by_type, amount_by_type) over steps."""
    if stats.empty:
        return pd.DataFrame(columns=["type", "transactions", "amount"])
    counts: dict[str, int] = {}
    amounts: dict[str, float] = {}
    for c_map, a_map in zip(stats["count_by_type"], stats["amount_by_type"]):
        for k, v in (c_map or {}).items():
            counts[k] = counts.get(k, 0) + int(v)
        for k, v in (a_map or {}).items():
            amounts[k] = amounts.get(k, 0.0) + float(v)
    out = pd.DataFrame(
        {
            "type": list(counts),
            "transactions": [counts[k] for k in counts],
            "amount": [amounts.get(k, 0.0) for k in counts],
        }
    )
    return out.sort_values("transactions", ascending=False, ignore_index=True)
