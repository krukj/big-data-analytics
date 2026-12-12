"""
Unit tests for dashboard/logic.py and dashboard/fake_data.py:
alert-queue ranking, analyst-capacity and decision summaries, login context,
and the shape of synthetic serving-layer rows.
"""

import pandas as pd
import pytest

from big_data_analytics.dashboard import config, fake_data, logic


def alerts_frame():
    return pd.DataFrame(
        {
            "step": [501, 501, 501, 502],
            "anomaly_score": [0.95, 0.99, 0.97, 0.96],
            "tx_id": ["a", "b", "c", "d"],
            "status": [config.PENDING, config.CONFIRMED, None, config.FALSE_POSITIVE],
        }
    )


def test_alert_queue_ranks_within_step_and_marks_capacity():
    """Alerts are ranked by score within their step and marked against analyst capacity.

    Steps:
    1. Build four alerts over steps 501 and 502 with mixed statuses.
    2. Rank them with capacity 1 per step, decided alerts included.
    Expected:
    - In step 501 the 0.99 alert has rank 1 and is within capacity; 0.97 and 0.95 are not.
    - A missing status is treated as pending.
    """
    q = logic.alert_queue(alerts_frame(), capacity_per_step=1, pending_only=False)
    by_id = q.set_index("tx_id")
    assert by_id.loc["b", "rank_in_step"] == 1 and by_id.loc["b", "within_capacity"]
    assert by_id.loc["c", "rank_in_step"] == 2 and not by_id.loc["c", "within_capacity"]
    assert by_id.loc["a", "rank_in_step"] == 3
    assert by_id.loc["c", "status"] == config.PENDING


def test_alert_queue_pending_only_puts_capacity_first():
    """The pending queue lists alerts within capacity first, then by score.

    Steps:
    1. Rank the four alerts with capacity 1 and pending_only=True.
    Expected:
    - Only pending alerts remain (a and c).
    - Neither is within capacity in step 501, so order is by score: c, then a.
    """
    q = logic.alert_queue(alerts_frame(), capacity_per_step=1, pending_only=True)
    assert list(q["tx_id"]) == ["c", "a"]


def test_capacity_and_decision_summaries():
    """Over-capacity count and analyst-confirmed share are computed per window.

    Steps:
    1. Summarise the four alerts with capacity 1 per step.
    Expected:
    - Step 501 has 3 alerts, so 2 are over capacity; step 502 has none over.
    - One confirmed and one false positive give a confirmed share of 0.5.
    """
    cap = logic.capacity_summary(alerts_frame(), 1)
    dec = logic.decision_summary(alerts_frame())
    assert cap == {"alerts": 4, "steps": 2, "over_capacity": 2, "max_per_step": 3}
    assert dec == {
        "pending": 2,
        "confirmed": 1,
        "false_positive": 1,
        "confirmed_share": 0.5,
    }


def test_login_summary_flags_takeover_pattern():
    """Login context counts failures, devices and minutes since the last success.

    Steps:
    1. Build two failed logins and one success on a second device, the success 30 min before the transaction.
    Expected:
    - failed = 2, devices = 2, minutes_since_last_success = 30.0.
    """
    tx_time = 10_000
    logins = pd.DataFrame(
        {
            "event_time": [tx_time - 2400, tx_time - 2000, tx_time - 1800],
            "event_type": ["LOGIN_FAILED", "LOGIN_FAILED", "LOGIN_SUCCESS"],
            "device_id": ["d1", "d2", "d2"],
        }
    )
    assert logic.login_summary(logins, tx_time) == {
        "logins": 3,
        "failed": 2,
        "devices": 2,
        "minutes_since_last_success": 30.0,
    }


def test_live_series_zero_fills_missing_steps():
    """Steps without alerts get zero anomalies and a zero anomaly rate.

    Steps:
    1. Give transaction counts for steps 501-502 and alert counts for 501 only.
    Expected:
    - Step 502 has 0 anomalies and rate 0.0; step 501 has rate 2/100.
    """
    out = logic.live_series(
        pd.DataFrame({"step": [501, 502], "n": [100, 50]}),
        pd.DataFrame({"step": [501], "n": [2]}),
        [501, 502],
    )
    assert out["anomalies"].tolist() == [2, 0]
    assert out["anomaly_rate"].tolist() == pytest.approx([0.02, 0.0])


def test_fake_step_matches_schema_and_threshold():
    """Synthetic rows carry the schema's columns, and alerts are exactly the anomalies.

    Steps:
    1. Generate one fake step with 500 expected transactions.
    Expected:
    - Every alert is a transaction with anomaly_score >= tau, and every such transaction has an alert.
    - New alerts are pending.
    - Every login event precedes its account's transaction time.
    """
    world = fake_data.FakeWorld(seed=1)
    data = fake_data.stream_step(world, 510, 500)
    flagged = {
        t["tx_id"]
        for t in data["transactions"]
        if t["anomaly_score"] >= world.threshold
    }
    assert {a["tx_id"] for a in data["alerts"]} == flagged
    assert all(a["status"] == config.PENDING for a in data["alerts"])
    assert all(e["event_time"] <= (510 - 1) * 3600 for e in data["logins"])
    assert set(data["transactions"][0]) >= {
        "step",
        "event_time",
        "tx_id",
        "anomaly_score",
        "is_anomaly",
        "is_fraud",
    }
