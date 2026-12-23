import time
from uuid import uuid4

import pytest

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    "table, expected_ttl",
    [
        ("transactions_by_step", 1800),
        ("login_events_by_account", 3600),
        ("alerts_by_step", 0),
        ("transaction_stats_by_step", 0),
        ("login_stats_by_step", 0),
        ("recipient_profiles", 0),
        ("model_runs", 0),
        ("anomaly_stats_by_step", 0),
    ],
)
def test_table_ttl_configuration(cassandra_session, table, expected_ttl):
    """Verify the retention policy of Cassandra serving tables.

    Steps:
    1. Read the table configuration from system_schema.tables.
    2. Compare default_time_to_live with the expected value.

    Expected:
    - Transactions have a TTL of 1800 seconds.
    - Login events have a TTL of 3600 seconds.
    - Alerts and analytical tables have no default TTL.
    """
    row = cassandra_session.execute(
        """
        SELECT default_time_to_live
        FROM system_schema.tables
        WHERE keyspace_name = %s AND table_name = %s
        """,
        ("fraud_detection", table),
    ).one()

    assert row is not None

    print(f"{table}: TTL={row.default_time_to_live}s (expected {expected_ttl}s)")

    assert row.default_time_to_live == expected_ttl


def test_records_expire_automatically(cassandra_session):
    """Verify Cassandra automatically expires records with TTL.

    Steps:
    1. Create an isolated table with a default TTL of 5 seconds.
    2. Insert a record without an explicit TTL.
    3. Verify that the record has a positive TTL.
    4. Poll the table until the record expires.

    Expected:
    - The record inherits the table-level TTL.
    - The record is no longer returned after expiration.
    """
    table = f"ttl_test_{uuid4().hex}"

    cassandra_session.execute(
        f"""
        CREATE TABLE {table} (
            id int PRIMARY KEY,
            value text
        ) WITH default_time_to_live = 5
        """
    )

    try:
        cassandra_session.execute(f"INSERT INTO {table} (id, value) VALUES (1, 'test')")
        row = cassandra_session.execute(
            f"SELECT TTL(value) AS remaining_ttl FROM {table} WHERE id = 1"
        ).one()

        assert row is not None
        assert 0 < row.remaining_ttl <= 5

        print(f"Initial TTL: {row.remaining_ttl}s")

        deadline = time.monotonic() + 15

        while time.monotonic() < deadline:
            row = cassandra_session.execute(f"SELECT * FROM {table} WHERE id = 1").one()

            if row is None:
                break

            time.sleep(0.5)

        assert row is None
        print("Record expired successfully (expected: no rows)")

    finally:
        cassandra_session.execute(f"DROP TABLE IF EXISTS {table}")
