"""Test that the anomaly_events query does not use ORDER BY on non-clustering columns.

ScyllaDB only allows ORDER BY on clustering key columns.  The anomaly_events
table has PRIMARY KEY ((device_id, date), anomaly_id) so only anomaly_id may
appear in ORDER BY.  Using ORDER BY detected_at causes:

    InvalidRequest: Order by is currently only supported on the clustered
    columns of the PRIMARY KEY, got detected_at
"""

import re
import ast
import textwrap

import pytest

APP_PATH = __file__.replace("test_anomaly_query.py", "app.py")


def _extract_cql_from_function(source: str, func_name: str) -> list[str]:
    """Return all CQL string literals found inside *func_name*."""
    tree = ast.parse(source)
    queries: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == func_name:
            for child in ast.walk(node):
                if isinstance(child, ast.Constant) and isinstance(child.value, str):
                    val = child.value.strip()
                    if val.upper().startswith("SELECT"):
                        queries.append(val)
    return queries


@pytest.fixture
def anomaly_event_queries():
    with open(APP_PATH) as f:
        source = f.read()
    return _extract_cql_from_function(source, "get_latest_anomaly_event")


def test_no_order_by_detected_at(anomaly_event_queries):
    """The CQL query must NOT contain ORDER BY detected_at (not a clustering column)."""
    assert anomaly_event_queries, "Expected at least one SELECT query in get_latest_anomaly_event"
    for query in anomaly_event_queries:
        assert re.search(r"ORDER\s+BY\s+detected_at", query, re.IGNORECASE) is None, (
            f"Query must not ORDER BY detected_at (not a clustering column):\n{query}"
        )


def test_query_targets_anomaly_events(anomaly_event_queries):
    """Sanity check: the query reads from the anomaly_events table."""
    assert any("anomaly_events" in q for q in anomaly_event_queries)


def test_query_has_limit(anomaly_event_queries):
    """The query should include a LIMIT clause to bound results."""
    assert any(re.search(r"\bLIMIT\b", q, re.IGNORECASE) for q in anomaly_event_queries)
