import asyncio

import httpx
import openai
import pytest
from graphiti_core.llm_client.errors import RateLimitError

from engine.bulk_ingest import is_retryable_ingest_error


@pytest.mark.parametrize("name", ["ServiceUnavailable", "SessionExpired", "TransientError"])
def test_neo4j_transient_exception_is_retryable(name):
    exceptions = pytest.importorskip("neo4j.exceptions")
    assert is_retryable_ingest_error(getattr(exceptions, name)("temporary failure"))


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("Neo.TransientError.Transaction.DeadlockDetected", True),
        ("Neo.ClientError.Cluster.NotALeader", True),
        ("Neo.ClientError.General.LeaderChange", True),
        ("Neo.ClientError.Statement.SyntaxError", False),
    ],
)
def test_neo4j_error_code_classification(code, expected, monkeypatch):
    exceptions = pytest.importorskip("neo4j.exceptions")
    error = exceptions.Neo4jError("database failure")
    monkeypatch.setattr(exceptions.Neo4jError, "code", code)
    assert is_retryable_ingest_error(error) is expected


@pytest.mark.parametrize("error_type", [openai.APIConnectionError, openai.APITimeoutError])
def test_openai_transport_error_is_retryable(error_type):
    request = httpx.Request("POST", "https://example.test")
    assert is_retryable_ingest_error(error_type(request=request))


@pytest.mark.parametrize("error_type", [RateLimitError, asyncio.TimeoutError])
def test_existing_retryable_exception_types(error_type):
    assert is_retryable_ingest_error(error_type())


@pytest.mark.parametrize(
    ("status_code", "reason", "expected"),
    [(429, "Quota exhausted", True), (400, "Bad Request", False)],
)
def test_http_response_status_classification(status_code, reason, expected):
    request = httpx.Request("POST", "https://example.test")
    error = httpx.HTTPStatusError(
        f"Client error '{status_code} {reason}' for url '{request.url}'",
        request=request,
        response=httpx.Response(status_code, request=request),
    )
    assert is_retryable_ingest_error(error) is expected


def test_wrapped_status_code_is_retryable():
    error = ValueError("upstream rejected the request")
    error.status_code = 429
    assert is_retryable_ingest_error(error)


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("bad bulk", False),
        ("bad bulk item 429", False),
        ("rate limit exceeded", True),
        ("too many requests", True),
        ("Error code: 429", True),
    ],
)
def test_error_text_classification(message, expected):
    assert is_retryable_ingest_error(ValueError(message)) is expected
