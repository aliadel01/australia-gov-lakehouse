import time
import requests

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


MAX_RETRIES = 3

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}

BACKOFF_SECONDS = [2, 4, 8]

MAX_WAIT_SECONDS = 60

class RequestFailed(Exception):
    pass

# HTTP error handling layer
def get_retry_after(response: requests.Response) -> int | None:
    """
    Return the retry delay in seconds.

    Handles:
    - Integer values (delay in seconds).
    - HTTP-date values (converts the remaining time to UTC seconds).
    - Missing or invalid values (returns None).
    """
    value = response.headers.get("Retry-After")
    
    if value is None:
        return None
    
    if value.isdigit():
        return int(value)

    try:
        value_dt = parsedate_to_datetime(value)
        if value_dt.tzinfo is None:
            return None
        value_dt = value_dt.astimezone(timezone.utc)
        return max(
            0,
            int((value_dt - datetime.now(timezone.utc)).total_seconds())
        )
    except (TypeError, ValueError, OverflowError):
        return None
            

def with_retry(action, url: str):
    """Run action(). Retry temporary errors. Raise RequestFailed otherwise."""
    for attempt in range(MAX_RETRIES + 1):
        retry_after = None
        try:
            return action()
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if status not in RETRYABLE_STATUS:
                raise RequestFailed(f"HTTP {status}: {url}") from exc
            reason = f"HTTP {status}"
            retry_after = get_retry_after(exc.response)
        except (requests.Timeout, requests.ConnectionError) as exc:
            if isinstance(exc, requests.Timeout):
                reason = "Timeout"
            else:
                reason = "ConnectionError"
        except requests.TooManyRedirects as exc:
            raise RequestFailed(f"Too many redirects: {url}") from exc

        if attempt == MAX_RETRIES:
            raise RequestFailed(f"{reason} after {MAX_RETRIES} retries: {url}")

        wait = retry_after if retry_after is not None else BACKOFF_SECONDS[attempt]
        if wait > MAX_WAIT_SECONDS:
            raise RequestFailed(
                f"{reason}: wait of {wait}s is bigger than "
                f"max wait of {MAX_WAIT_SECONDS}s: {url}"
            )
        time.sleep(wait)