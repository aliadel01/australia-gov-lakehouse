"""
Unit tests for with_retry() in run_registry.

with_retry(action, url) runs action() and retries temporary failures
(408, 429, 500, 502, 503, 504, Timeout, ConnectionError) with a backoff of
2s, 4s, 8s (max 3 retries, so 4 attempts in total). Every permanent failure
is raised as RequestFailed with a message that goes to error_message.

Cases covered:
- Success on the first attempt: action is called once, no sleep.
- Non-retryable HTTP errors (400, 401, 403, 404, 410): no retry,
  message "HTTP <status>: <url>".
- Retryable error then success: result is returned, sleeps are [2].
- Retryable error every time: 4 attempts, sleeps are [2, 4, 8],
  message "<reason> after 3 retries: <url>" (HTTP 503, Timeout,
  ConnectionError).
- Retry-After below the limit: used instead of the backoff.
- Retry-After above MAX_WAIT_SECONDS: fails at once, no sleep, and the
  message contains the wait time.
- Invalid Retry-After: falls back to the normal backoff.
- TooManyRedirects: fails without retry.
- Any other exception (for example ValueError): passes through
  unchanged, no retry.

time.sleep is patched, so the tests run instantly and assert the exact
list of waits. Each test follows Arrange / Act / Assert.
"""

from unittest.mock import MagicMock, patch

import pytest
import requests

from src.agor.utils.http import MAX_WAIT_SECONDS, RequestFailed, with_retry

URL = "https://example.com/file.csv"


def http_error(status: int, headers: dict | None = None) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    for key, value in (headers or {}).items():
        response.headers[key] = value
    return requests.HTTPError(f"HTTP {status}", response=response)


@pytest.fixture
def sleep_mock():
    with patch("src.agor.utils.http.time.sleep") as mocked:
        yield mocked


def sleeps(sleep_mock) -> list:
    return [call.args[0] for call in sleep_mock.call_args_list]


# ---------- success ----------


def test_success_on_first_attempt_calls_action_once(sleep_mock):
    # Arrange
    action = MagicMock(return_value="ok")

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert action.call_count == 1
    sleep_mock.assert_not_called()


# ---------- errors that must not be retried ----------


@pytest.mark.parametrize("status", [400, 401, 403, 404, 410])
def test_non_retryable_http_status_fails_without_retry(sleep_mock, status):
    # Arrange
    action = MagicMock(side_effect=http_error(status))

    # Act
    with pytest.raises(RequestFailed) as exc_info:
        with_retry(action, URL)

    # Assert
    assert action.call_count == 1
    assert str(exc_info.value) == f"HTTP {status}: {URL}"
    sleep_mock.assert_not_called()


def test_too_many_redirects_fails_without_retry(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=requests.TooManyRedirects())

    # Act
    with pytest.raises(RequestFailed) as exc_info:
        with_retry(action, URL)

    # Assert
    assert action.call_count == 1
    assert str(exc_info.value) == f"Too many redirects: {URL}"
    sleep_mock.assert_not_called()


def test_unexpected_exception_is_not_wrapped_and_not_retried(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=ValueError("bug"))

    # Act / Assert
    with pytest.raises(ValueError, match="bug"):
        with_retry(action, URL)

    assert action.call_count == 1
    sleep_mock.assert_not_called()


# ---------- retryable errors ----------


def test_503_then_success_returns_result_after_one_sleep(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=[http_error(503), "ok"])

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert action.call_count == 2
    assert sleeps(sleep_mock) == [2]


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504])
def test_all_retryable_statuses_are_retried(sleep_mock, status):
    # Arrange
    action = MagicMock(side_effect=[http_error(status), "ok"])

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert action.call_count == 2


def test_503_always_fails_after_four_attempts(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=http_error(503))

    # Act
    with pytest.raises(RequestFailed) as exc_info:
        with_retry(action, URL)

    # Assert
    assert action.call_count == 4
    assert sleeps(sleep_mock) == [2, 4, 8]
    assert str(exc_info.value) == f"HTTP 503 after 3 retries: {URL}"


@pytest.mark.parametrize(
    "exception, label",
    [
        (requests.Timeout(), "Timeout"),
        (requests.ConnectionError(), "ConnectionError"),
    ],
)
def test_network_errors_are_retried_then_fail_with_correct_message(
    sleep_mock, exception, label
):
    # Arrange
    action = MagicMock(side_effect=exception)

    # Act
    with pytest.raises(RequestFailed) as exc_info:
        with_retry(action, URL)

    # Assert
    assert action.call_count == 4
    assert sleeps(sleep_mock) == [2, 4, 8]
    assert str(exc_info.value) == f"{label} after 3 retries: {URL}"


@pytest.mark.parametrize("exception", [requests.Timeout(), requests.ConnectionError()])
def test_network_error_then_success_returns_result(sleep_mock, exception):
    # Arrange
    action = MagicMock(side_effect=[exception, "ok"])

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert sleeps(sleep_mock) == [2]


# ---------- Retry-After handling ----------


def test_retry_after_below_max_is_used_instead_of_backoff(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=[http_error(429, {"Retry-After": "5"}), "ok"])

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert sleeps(sleep_mock) == [5]


def test_retry_after_equal_to_max_is_still_allowed(sleep_mock):
    # Arrange
    action = MagicMock(
        side_effect=[
            http_error(503, {"Retry-After": str(MAX_WAIT_SECONDS)}),
            "ok",
        ]
    )

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert sleeps(sleep_mock) == [MAX_WAIT_SECONDS]


def test_retry_after_above_max_fails_immediately_without_sleep(sleep_mock):
    # Arrange
    too_long = MAX_WAIT_SECONDS + 1
    action = MagicMock(side_effect=http_error(503, {"Retry-After": str(too_long)}))

    # Act
    with pytest.raises(RequestFailed) as exc_info:
        with_retry(action, URL)

    # Assert
    assert action.call_count == 1
    sleep_mock.assert_not_called()
    message = str(exc_info.value)
    assert f"{too_long}s" in message
    assert f"{MAX_WAIT_SECONDS}s" in message
    assert message.startswith("HTTP 503")


def test_invalid_retry_after_falls_back_to_backoff(sleep_mock):
    # Arrange
    action = MagicMock(side_effect=[http_error(503, {"Retry-After": "abc"}), "ok"])

    # Act
    result = with_retry(action, URL)

    # Assert
    assert result == "ok"
    assert sleeps(sleep_mock) == [2]
