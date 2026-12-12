"""Cassandra access for the dashboard.

Every query reads whole partitions by their key, as the serving-layer schema was designed for.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime

import pandas as pd
from cassandra.cluster import Cluster, Session
from cassandra.query import ValueSequence, dict_factory

from big_data_analytics.dashboard import config


def connect(
    host: str = config.CASSANDRA_HOST, port: int = config.CASSANDRA_PORT
) -> Session:
    """Open a session on the fraud_detection keyspace."""
    from cassandra.io.asyncioreactor import AsyncioConnection

    cluster = Cluster([host], port=port, connection_class=AsyncioConnection)
    session = cluster.connect(config.KEYSPACE)
    session.row_factory = dict_factory
    return session


def _frame(rows) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {k: dict(v) if isinstance(v, Mapping) else v for k, v in row.items()}
            for row in rows
        ]
    )


# real-time views


def stream_steps(session: Session) -> list[int]:
    """All steps that have scored transactions, ascending.
    Partition keys cannot be ordered server-side; DISTINCT on the partition key scans keys only.
    """
    rows = session.execute("SELECT DISTINCT step FROM transactions_by_step")
    return sorted(r["step"] for r in rows)


def transactions(session: Session, step: int, limit: int = 200) -> pd.DataFrame:
    """Newest scored transactions of one step."""
    rows = session.execute(
        "SELECT * FROM transactions_by_step WHERE step = %s LIMIT %s", (step, limit)
    )
    return _frame(rows)


def counts_per_step(session: Session, table: str, steps: list[int]) -> pd.DataFrame:
    """Row count per step for transactions_by_step or alerts_by_step.

    alerts_by_step holds exactly the transactions with is_anomaly = true,
    so its count is the number of anomalies per step.
    """
    if table not in {"transactions_by_step", "alerts_by_step"}:
        raise ValueError(f"unexpected table {table!r}")
    if not steps:
        return pd.DataFrame(columns=["step", "n"])
    rows = session.execute(
        f"SELECT step, COUNT(*) AS n FROM {table} WHERE step IN %s GROUP BY step",
        (ValueSequence(steps),),
    )
    return _frame(rows)


def alerts(session: Session, steps: list[int]) -> pd.DataFrame:
    """All alerts of the given steps, any status."""
    if not steps:
        return pd.DataFrame()
    rows = session.execute(
        "SELECT * FROM alerts_by_step WHERE step IN %s", (ValueSequence(steps),)
    )
    return _frame(rows)


def record_decision(
    session: Session,
    step: int,
    anomaly_score: float,
    tx_id: uuid.UUID,
    status: str,
    analyst: str,
) -> tuple[bool, str | None]:
    """Write an analyst decision to one alert.

    Conditional update (lightweight transaction): it applies only while the
    alert is still pending. This prevents two analysts deciding the same
    alert, and it cannot create a new row: a plain UPDATE in Cassandra is an
    upsert, so a key with a rounded anomaly_score would silently add a ghost
    alert. Pass the key values exactly as read from the table.

    Returns (applied, current_status).
    """
    result = session.execute(
        "UPDATE alerts_by_step SET status = %s, decided_at = %s, decided_by = %s "
        "WHERE step = %s AND anomaly_score = %s AND tx_id = %s IF status = %s",
        (
            status,
            datetime.now(UTC),
            analyst,
            step,
            anomaly_score,
            tx_id,
            config.PENDING,
        ),
    )
    row = result.one()
    return bool(row["[applied]"]), row.get("status", config.PENDING)


def login_events(
    session: Session, account_id: str, until_event_time: int, window_seconds: int
) -> pd.DataFrame:
    """Login events of an account in the window before a transaction."""
    rows = session.execute(
        "SELECT * FROM login_events_by_account "
        "WHERE account_id = %s AND event_time >= %s AND event_time <= %s",
        (account_id, until_event_time - window_seconds, until_event_time),
    )
    return _frame(rows)


def recipient_profile(session: Session, name_dest: str) -> dict | None:
    rows = session.execute(
        "SELECT * FROM recipient_profiles WHERE name_dest = %s", (name_dest,)
    )
    return rows.one()


# batch views


def transaction_stats(session: Session, days: list[int]) -> pd.DataFrame:
    if not days:
        return pd.DataFrame()
    rows = session.execute(
        "SELECT * FROM transaction_stats_by_step WHERE day IN %s",
        (ValueSequence(days),),
    )
    return _frame(rows)


def batch_days(session: Session) -> list[int]:
    rows = session.execute("SELECT DISTINCT day FROM transaction_stats_by_step")
    return sorted(r["day"] for r in rows)


# analytical information about model and its training runs


def model_runs(session: Session, limit: int = 50) -> pd.DataFrame:
    rows = session.execute("SELECT * FROM model_runs LIMIT %s", (limit,))
    df = _frame(rows)
    if not df.empty:
        df = df.sort_values("trained_at", ascending=False, ignore_index=True)
    return df


def anomaly_stats(session: Session, days: list[int]) -> pd.DataFrame:
    if not days:
        return pd.DataFrame()
    rows = session.execute(
        "SELECT * FROM anomaly_stats_by_step WHERE day IN %s", (ValueSequence(days),)
    )
    return _frame(rows)


def anomaly_stats_days(session: Session) -> list[int]:
    rows = session.execute("SELECT DISTINCT day FROM anomaly_stats_by_step")
    return sorted(r["day"] for r in rows)
