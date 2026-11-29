"""Log redaction tests."""

from __future__ import annotations

from shared.logging import _redact_secrets


def test_redact_token_query_parameter() -> None:
    event = {
        "event": (
            "HTTP Request: GET https://api.example.com/sites/1/ecommerce/categories"
            '?token=super-secret "HTTP/1.1 403 Forbidden"'
        )
    }

    result = _redact_secrets(None, "info", event)

    assert "super-secret" not in result["event"]
    assert "token=***" in result["event"]


def test_redact_leaves_other_messages_untouched() -> None:
    event = {"event": "orchestrator.started"}

    result = _redact_secrets(None, "info", event)

    assert result["event"] == "orchestrator.started"
