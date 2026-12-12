"""Dashboard settings, read from environment variables."""

import os

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "fraud_detection")

# half of the replay pace R = 10 s, so no step is missed
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))

# in steps (1 step = 1 simulated hour).
DEFAULT_LOOKBACK_STEPS = int(os.getenv("DASHBOARD_LOOKBACK_STEPS", "24"))

# alerts per step one analyst can review, working assumption
DEFAULT_ANALYST_CAPACITY = int(os.getenv("DASHBOARD_ANALYST_CAPACITY", "10"))

LOGIN_CONTEXT_SECONDS = 24 * 3600  # 24 simulated hours before the transaction

# speed layer must write new alerts as PENDING: decisions update `IF status = 'pending'`
PENDING = "pending"
CONFIRMED = "confirmed"
FALSE_POSITIVE = "false_positive"

STEPS_PER_DAY = 24


def day_of_step(step: int) -> int:
    """Simulation day of a step; matches historical_pipeline.py."""
    return (step - 1) // STEPS_PER_DAY + 1
