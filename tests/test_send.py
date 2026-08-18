"""Unit tests for the HTTP push + error mapping, including secret-safety."""

import re

import requests
import responses

from sahil_powerbi_sink.power_bi_sink import send_rows_to_power_bi

PUSH_URL = "https://api.powerbi.com/beta/abc/datasets/def/rows?key=SECRET-TOKEN-123"
ROWS = [{"class_name": "person", "count": 1}]


@responses.activate
def test_successful_push_returns_no_error_and_posts_rows():
    responses.add(responses.POST, PUSH_URL, status=200)

    error_status, message = send_rows_to_power_bi(
        push_url=PUSH_URL, rows=ROWS, timeout=2
    )

    assert error_status is False
    assert "1 row" in message
    # the array of rows is the JSON body
    assert responses.calls[0].request.body is not None
    assert b"person" in responses.calls[0].request.body


@responses.activate
def test_non_2xx_maps_to_error_status_with_status_code():
    responses.add(responses.POST, PUSH_URL, status=404)

    error_status, message = send_rows_to_power_bi(
        push_url=PUSH_URL, rows=ROWS, timeout=2
    )

    assert error_status is True
    assert "404" in message
    _assert_secret_absent(message)


@responses.activate
def test_connection_error_maps_to_error_without_leaking_url():
    responses.add(
        responses.POST,
        PUSH_URL,
        body=requests.exceptions.ConnectionError("failed to connect to " + PUSH_URL),
    )

    error_status, message = send_rows_to_power_bi(
        push_url=PUSH_URL, rows=ROWS, timeout=2
    )

    assert error_status is True
    # exception type is surfaced; the URL/secret token is not
    assert "ConnectionError" in message
    _assert_secret_absent(message)


def _assert_secret_absent(message: str) -> None:
    assert PUSH_URL not in message
    assert "SECRET-TOKEN-123" not in message
    assert not re.search(r"https?://", message), f"URL leaked in message: {message!r}"
