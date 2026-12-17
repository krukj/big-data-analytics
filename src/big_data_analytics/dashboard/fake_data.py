"""Synthetic rows for all seven serving-layer tables.

Lets the dashboard be built and demonstrated before the speed layer and the
batch layer write real data. Shapes follow schema.cql; distributions only
roughly follow PaySim. Every row carries a model_version starting with "fake-" where the table has that column.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import numpy as np

from big_data_analytics.dashboard import config

TYPES = ["CASH_OUT", "PAYMENT", "CASH_IN", "TRANSFER", "DEBIT"]
TYPE_P = [0.3517, 0.3381, 0.2200, 0.0838, 0.0064]
FRAUD_TYPES = {"TRANSFER", "CASH_OUT"}

DEVICES = [
    ("mobile", "iOS 11.2.1", "mobile safari 11.0", "iOS Device", "2208x1242"),
    (
        "mobile",
        "Android 7.0",
        "chrome 63.0 for android",
        "SAMSUNG SM-G892A",
        "1920x1080",
    ),
    ("desktop", "Windows 10", "chrome 63.0", "Windows", "1920x1080"),
    ("desktop", "Mac OS X 10_13_2", "safari 11.0", "MacOS", "2560x1600"),
]

MODEL_NAME = "anomaly_model"


@dataclass
class FakeWorld:
    """State shared across generated steps, so live mode stays consistent."""

    seed: int = 7
    fraud_rate: float = 0.01
    threshold: float = 0.0
    model_version: str = "fake-v3"
    recipients: list[str] = field(default_factory=list)
    rng: np.random.Generator = field(init=False)

    def __post_init__(self) -> None:
        self.rng = np.random.default_rng(self.seed)
        self.recipients = [f"C{n}" for n in self.rng.integers(10**8, 10**9, size=1500)]
        # tau = 99th percentile of "training" scores, as in Section 5.2
        self.threshold = float(np.quantile(self._normal_scores(20_000), 0.99))

    def _normal_scores(self, n: int) -> np.ndarray:
        return self.rng.beta(2.0, 9.0, size=n)

    def _fraud_scores(self, n: int) -> np.ndarray:
        return self.rng.beta(7.0, 2.5, size=n)


def model_runs(
    world: FakeWorld, n_runs: int = 3, last_train_step: int = 500
) -> list[dict]:
    rows = []
    now = datetime.now(UTC).replace(microsecond=0)
    for i in range(n_runs):
        to_step = last_train_step - 24 * (n_runs - 1 - i)
        version = f"fake-v{i + 1}"
        rows.append(
            {
                "model_name": MODEL_NAME,
                "trained_at": now - timedelta(hours=24 * (n_runs - 1 - i)),
                "model_version": version,
                "train_step_from": 1,
                "train_step_to": to_step,
                "train_rows": int(12_700 * to_step),
                "threshold": round(world.threshold + world.rng.normal(0, 0.005), 4),
                "metrics": {
                    "precision_at_tau": round(float(world.rng.uniform(0.35, 0.5)), 3),
                    "recall_at_tau": round(float(world.rng.uniform(0.5, 0.7)), 3),
                    "train_seconds": round(float(world.rng.uniform(40, 90)), 1),
                },
                "artifact_path": f"s3://models/{MODEL_NAME}/{version}/model.joblib",
            }
        )
    rows[-1]["threshold"] = round(world.threshold, 4)
    return rows


def stream_step(
    world: FakeWorld, step: int, tx_per_step: int, decided: bool = False
) -> dict[str, list[dict]]:
    """Scored transactions, alerts and login events of one streamed step.

    decided=True gives some alerts an analyst decision, so evaluation views
    have data; the newest steps should stay pending.
    """
    rng = world.rng
    n = int(rng.poisson(tx_per_step))
    types = rng.choice(TYPES, size=n, p=TYPE_P)
    is_fraud = np.array([t in FRAUD_TYPES for t in types]) & (
        rng.random(n) < world.fraud_rate * 2.3
    )
    old_org = np.round(rng.lognormal(10.5, 1.6, size=n), 2)
    amount = np.round(rng.lognormal(11.0, 1.4, size=n), 2)
    amount = np.where(is_fraud, old_org, amount)  # takeover drains the balance
    score = np.where(is_fraud, world._fraud_scores(n), world._normal_scores(n))
    is_anomaly = score >= world.threshold
    now = datetime.now(UTC)

    tx_rows, alert_rows, login_rows = [], [], []
    for i in range(n):
        tx_id = uuid.uuid1()
        name_orig = f"C{rng.integers(10**8, 10**9)}"
        name_dest = (
            str(rng.choice(world.recipients))
            if types[i] != "PAYMENT"
            else f"M{rng.integers(10**8, 10**9)}"
        )
        new_org = (
            max(0.0, float(old_org[i]) - float(amount[i]))
            if types[i] != "CASH_IN"
            else float(old_org[i] + amount[i])
        )
        old_dest = (
            float(np.round(rng.lognormal(11.5, 1.8), 2))
            if name_dest.startswith("C")
            else 0.0
        )
        event_time = (step - 1) * 3600
        tx = {
            "step": step,
            "event_time": event_time,
            "tx_id": tx_id,
            "second_offset": 0,
            "type": str(types[i]),
            "amount": float(amount[i]),
            "name_orig": name_orig,
            "oldbalance_org": float(old_org[i]),
            "newbalance_orig": round(new_org, 2),
            "name_dest": name_dest,
            "oldbalance_dest": old_dest,
            "newbalance_dest": round(old_dest + float(amount[i]), 2)
            if name_dest.startswith("C")
            else 0.0,
            "is_late": bool(rng.random() < 0.01),
            "anomaly_score": round(float(score[i]), 6),
            "is_anomaly": bool(is_anomaly[i]),
            "model_version": world.model_version,
            "scored_at": now,
            "is_fraud": bool(is_fraud[i]),
        }
        tx_rows.append(tx)

        if tx["is_anomaly"]:
            status, decided_at, decided_by = config.PENDING, None, None
            if decided and rng.random() < 0.7:
                confirm = rng.random() < (0.85 if tx["is_fraud"] else 0.1)
                status = config.CONFIRMED if confirm else config.FALSE_POSITIVE
                decided_at, decided_by = now, "fake-analyst"
            alert_rows.append(
                {
                    k: tx[k]
                    for k in (
                        "step",
                        "anomaly_score",
                        "tx_id",
                        "event_time",
                        "type",
                        "amount",
                        "name_orig",
                        "name_dest",
                        "model_version",
                        "scored_at",
                    )
                }
                | {"status": status, "decided_at": decided_at, "decided_by": decided_by}
            )

        login_rows.extend(
            _logins(world, name_orig, event_time, takeover=bool(is_fraud[i]))
        )

    return {"transactions": tx_rows, "alerts": alert_rows, "logins": login_rows}


def _logins(
    world: FakeWorld, account_id: str, tx_time: int, takeover: bool
) -> list[dict]:
    """Takeover: failed attempts then success on a new device shortly before
    the transfer. Normal: usually one success within the preceding 6 h."""
    rng = world.rng
    events: list[tuple[int, str, int]] = []
    if takeover:
        own, new = rng.choice(len(DEVICES), size=2, replace=False)
        events.append((int(rng.integers(8, 20)) * 3600, "LOGIN_SUCCESS", int(own)))
        start = int(rng.integers(600, 5400))
        for k in range(int(rng.integers(2, 6))):
            events.append((start - 60 * k, "LOGIN_FAILED", int(new)))
        events.append((start - 60 * 6, "LOGIN_SUCCESS", int(new)))
    elif rng.random() < 0.6:
        events.append(
            (
                int(rng.integers(60, 6 * 3600)),
                "LOGIN_SUCCESS",
                int(rng.integers(len(DEVICES))),
            )
        )
    rows = []
    for before, etype, d in events:
        t = max(0, tx_time - before)
        dtype, os_, browser, info, res = DEVICES[d]
        rows.append(
            {
                "account_id": account_id,
                "event_time": t,
                "event_id": str(uuid.uuid4()),
                "step": t // 3600 + 1,
                "second_offset": t % 3600,
                "event_type": etype,
                "device_id": f"D-{account_id}-{d}",
                "device_type": dtype,
                "operating_system": os_,
                "browser": browser,
                "device_info": info,
                "screen_resolution": res,
            }
        )
    return rows


def recipient_profiles(world: FakeWorld, tx_rows: list[dict]) -> list[dict]:
    """Per-recipient aggregates; history before the stream is simulated."""
    rng = world.rng
    by_dest: dict[str, list[dict]] = {}
    for tx in tx_rows:
        by_dest.setdefault(tx["name_dest"], []).append(tx)
    now = datetime.now(UTC)
    rows = []
    for dest, txs in by_dest.items():
        hist = int(rng.poisson(7)) if dest.startswith("C") else 0
        amounts = [t["amount"] for t in txs] + list(rng.lognormal(11.0, 1.4, size=hist))
        rows.append(
            {
                "name_dest": dest,
                "tx_count": len(amounts),
                "total_amount": round(float(sum(amounts)), 2),
                "avg_amount": round(float(np.mean(amounts)), 2),
                "max_amount": round(float(max(amounts)), 2),
                "distinct_senders": len({t["name_orig"] for t in txs}) + hist,
                "cash_out_count": sum(t["type"] == "CASH_OUT" for t in txs)
                + int(hist * 0.35),
                "transfer_count": sum(t["type"] == "TRANSFER" for t in txs)
                + int(hist * 0.08),
                "first_step": int(rng.integers(1, 500))
                if hist
                else min(t["step"] for t in txs),
                "last_step": max(t["step"] for t in txs),
                "computed_at": now,
            }
        )
    return rows


def transaction_stats(world: FakeWorld, steps: range) -> list[dict]:
    """Batch view for historical steps, with a daily cycle."""
    rng = world.rng
    now = datetime.now(UTC)
    rows = []
    for step in steps:
        hour = (step - 1) % 24
        level = 2_000 + 30_000 * max(0.0, np.sin(np.pi * (hour - 6) / 16))
        n = int(rng.poisson(level))
        counts = rng.multinomial(n, TYPE_P)
        avg_by_type = {t: float(rng.lognormal(11.0, 0.3)) for t in TYPES}
        amount_by_type = {
            t: round(c * avg_by_type[t], 2) for t, c in zip(TYPES, counts)
        }
        total = float(sum(amount_by_type.values()))
        rows.append(
            {
                "day": config.day_of_step(step),
                "step": step,
                "tx_count": n,
                "total_amount": round(total, 2),
                "avg_amount": round(total / n, 2) if n else 0.0,
                "max_amount": round(float(rng.lognormal(15.5, 0.4)), 2),
                "count_by_type": {t: int(c) for t, c in zip(TYPES, counts)},
                "amount_by_type": amount_by_type,
                "computed_at": now,
            }
        )
    return rows


def anomaly_stats(tx_rows: list[dict]) -> list[dict]:
    """Per-step detection statistics computed from scored transactions."""
    by_step: dict[int, list[dict]] = {}
    for tx in tx_rows:
        by_step.setdefault(tx["step"], []).append(tx)
    now = datetime.now(UTC)
    rows = []
    for step, txs in sorted(by_step.items()):
        scores = np.array([t["anomaly_score"] for t in txs])
        flagged = np.array([t["is_anomaly"] for t in txs])
        fraud = np.array([t["is_fraud"] for t in txs])
        tp = int((flagged & fraud).sum())
        rows.append(
            {
                "day": config.day_of_step(step),
                "step": step,
                "model_version": txs[0]["model_version"],
                "n_scored": len(txs),
                "n_anomalies": int(flagged.sum()),
                "anomaly_rate": float(flagged.mean()),
                "score_p50": float(np.quantile(scores, 0.5)),
                "score_p99": float(np.quantile(scores, 0.99)),
                "n_fraud_labels": int(fraud.sum()),
                "precision": tp / int(flagged.sum()) if flagged.any() else None,
                "recall": tp / int(fraud.sum()) if fraud.any() else None,
                "computed_at": now,
            }
        )
    return rows
