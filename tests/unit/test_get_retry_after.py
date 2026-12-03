"""
Unit tests for get_retry_after() in run_registry.
 
get_retry_after() reads the Retry-After header of an HTTP response and
returns the delay in seconds, or None when there is no usable value.
 
Cases covered:
- Integer string ("30")                -> that number of seconds.
- HTTP-date in the future              -> remaining seconds until that date.
- HTTP-date in the past                -> 0 (never a negative number).
- HTTP-date without a timezone         -> None.
- Missing header                       -> None.
- Invalid value ("abc", "-5", "", ...) -> None.
 
Each test follows Arrange / Act / Assert. No network or Spark is used;
responses are built with requests.Response.
"""
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from src.agor.utils.http import get_retry_after


def make_response(headers: dict | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = 503
    for key, value in (headers or {}).items():
        response.headers[key] = value
    return response


def http_date(dt: datetime) -> str:
    return format_datetime(dt.astimezone(timezone.utc), usegmt=True)


def test_returns_seconds_when_header_is_integer_string():
    # Arrange
    response = make_response({"Retry-After": "30"})

    # Act
    result = get_retry_after(response)

    # Assert
    assert result == 30


def test_returns_remaining_seconds_for_future_http_date():
    # Arrange
    future = datetime.now(timezone.utc) + timedelta(seconds=120)
    response = make_response({"Retry-After": http_date(future)})

    # Act
    result = get_retry_after(response)

    # Assert (allow a little slack for test execution time)
    assert result is not None
    assert 115 <= result <= 120


def test_returns_zero_for_past_http_date():
    # Arrange
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    response = make_response({"Retry-After": http_date(past)})

    # Act
    result = get_retry_after(response)

    # Assert
    assert result == 0


def test_returns_none_when_header_is_missing():
    # Arrange
    response = make_response()

    # Act
    result = get_retry_after(response)

    # Assert
    assert result is None


@pytest.mark.parametrize("value", ["abc", "-5", "", "1.5"])
def test_returns_none_for_invalid_value(value):
    # Arrange
    response = make_response({"Retry-After": value})

    # Act
    result = get_retry_after(response)

    # Assert
    assert result is None


def test_returns_none_for_http_date_without_timezone():
    # Arrange
    response = make_response({"Retry-After": "Wed, 21 Oct 2099 07:28:00"})

    # Act
    result = get_retry_after(response)

    # Assert
    assert result is None