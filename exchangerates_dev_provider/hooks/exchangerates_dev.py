"""Hook for the exchangerates.dev currency rates API."""

from __future__ import annotations

import time
from collections.abc import Iterable
from datetime import date as date_type
from datetime import datetime
from typing import Any
from urllib.parse import quote as url_quote

import requests
from airflow.exceptions import AirflowException

try:  # Airflow 3
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2.10
    from airflow.hooks.base import BaseHook  # type: ignore[no-redef,attr-defined]

DEFAULT_BASE_URL = "https://api.exchangerates.dev"
# The API's default is 6 places, or 6 significant digits for a rate below 0.001. 12 places keeps more of a
# small rate, such as JPY to KWD (0.001920 by default, 0.001919679856 with 12).
DEFAULT_DECIMAL_PLACES = 12
_MAX_429_RETRIES = 2
_BURST_WAIT_SECONDS = 60.0
_MAX_WAIT_SECONDS = 60.0


def normalise_symbols(symbols: str | Iterable[str] | None) -> str | None:
    """Turn ``"eur, gbp"`` or ``["eur", "GBP"]`` into ``"EUR,GBP"``; ``None`` or empty stays ``None``."""
    if symbols is None:
        return None
    items = symbols.split(",") if isinstance(symbols, str) else list(symbols)
    codes = [str(s).strip().upper() for s in items if s is not None and str(s).strip()]
    return ",".join(codes) or None


def _iso(value: str | date_type) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    return value.isoformat() if isinstance(value, date_type) else str(value).strip()


def _seg(value: object) -> str:
    """One URL path segment: trimmed and percent-encoded, so a value cannot add path or query parts."""
    text = str(value).strip()
    if text in ("", ".", ".."):
        raise AirflowException(f"{text!r} is not a valid currency code, date or amount.")
    return url_quote(text, safe="")


class ExchangeratesDevHook(BaseHook):
    """Talk to the exchangerates.dev API.

    The connection's ``password`` field holds the API key; the other fields are unused.
    The key is sent in the ``X-API-Key`` header, never in the URL.

    Every method returns the ``data`` object of the API reply. A failed call raises
    ``AirflowException`` with the API's error code and message. HTTP 429 and 5xx replies
    and network errors are retried. A 429 is retried at most twice, waiting for ``Retry-After`` if the
    reply has one and otherwise 60 seconds (the burst limit is a one-minute window); a 429 that says the
    daily quota is spent is not retried. Other retries wait 1, 2, 4... seconds. No wait is longer
    than 60 seconds. Redirects are not followed.

    :param exchangerates_dev_conn_id: Airflow connection id (default ``exchangerates_dev_default``).
    :param timeout: Seconds to wait for each request.
    :param max_retries: Retries after the first attempt for 429, 5xx and network errors.
    """

    conn_name_attr = "exchangerates_dev_conn_id"
    default_conn_name = "exchangerates_dev_default"
    conn_type = "exchangerates_dev"
    hook_name = "exchangerates.dev"

    def __init__(
        self,
        exchangerates_dev_conn_id: str = default_conn_name,
        timeout: float = 30,
        max_retries: int = 5,
    ) -> None:
        super().__init__()
        self.exchangerates_dev_conn_id = exchangerates_dev_conn_id
        self.timeout = timeout
        self.max_retries = max_retries
        self._session: requests.Session | None = None

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        return {
            "hidden_fields": ["host", "port", "login", "schema", "extra"],
            "relabeling": {"password": "API key"},
            "placeholders": {"password": "Your exchangerates.dev API key"},
        }

    def get_conn(self) -> requests.Session:
        """Return a ``requests.Session`` that sends the API key from the Airflow connection."""
        if self._session is None:
            conn = self.get_connection(self.exchangerates_dev_conn_id)
            if not conn.password:
                raise AirflowException(
                    f"exchangerates.dev connection '{self.exchangerates_dev_conn_id}' has no API key. "
                    "Put the key in the connection's password field."
                )
            key = conn.password.strip()
            if not key.isascii() or not key.isprintable() or " " in key:
                raise AirflowException(
                    f"The API key in connection '{self.exchangerates_dev_conn_id}' has spaces, line breaks "
                    "or stray characters. Paste it again from your account."
                )
            session = requests.Session()
            session.headers["X-API-Key"] = key
            session.headers["Accept"] = "application/json"
            self._session = session
        return self._session

    def _get(
        self, path: str, params: dict[str, Any] | None = None, max_retries: int | None = None
    ) -> dict[str, Any]:
        session = self.get_conn()
        url = f"{DEFAULT_BASE_URL}{path}"
        clean = {k: v for k, v in (params or {}).items() if v is not None}
        retries = self.max_retries if max_retries is None else max_retries
        burst_retries = min(retries, _MAX_429_RETRIES)
        failures = 0
        rate_limited = 0
        while True:
            try:
                # Never follow a redirect: it would send the API key to another host.
                response = session.get(url, params=clean, timeout=self.timeout, allow_redirects=False)
            except (requests.exceptions.InvalidHeader, requests.exceptions.InvalidURL, UnicodeError):
                raise AirflowException(
                    "exchangerates.dev request not sent: the API key or a request value has characters "
                    "that cannot be sent. Check the connection's API key for spaces or stray characters."
                ) from None
            except requests.RequestException as exc:
                if failures >= retries:
                    raise AirflowException(
                        f"exchangerates.dev request failed: {type(exc).__name__}"
                    ) from None
                self._wait(failures, None)
                failures += 1
                continue
            status = response.status_code
            if status == 429 and rate_limited < burst_retries and not self._daily_quota_spent(response):
                # The API sends no Retry-After for its burst limit, which is a one-minute window.
                self._wait(None, response.headers.get("Retry-After"))
                rate_limited += 1
                continue
            if status >= 500 and failures < retries:
                self._wait(failures, response.headers.get("Retry-After"))
                failures += 1
                continue
            return self._unwrap(response)

    @staticmethod
    def _daily_quota_spent(response: requests.Response) -> bool:
        """A spent daily quota also returns 429, but waiting a minute will not help."""
        try:
            message = response.json()["error"]["message"]
        except (ValueError, KeyError, TypeError):
            return False
        return isinstance(message, str) and "daily" in message.lower()

    @staticmethod
    def _wait(attempt: int | None, retry_after: str | None) -> None:
        """Sleep ``Retry-After`` seconds if given, else 60 s (attempt None) or 1, 2, 4... s."""
        default = _BURST_WAIT_SECONDS if attempt is None else 2.0**attempt
        try:
            seconds = float(retry_after) if retry_after is not None else default
        except ValueError:
            seconds = default
        if seconds != seconds:  # "nan"
            seconds = default
        time.sleep(max(0.0, min(seconds, _MAX_WAIT_SECONDS)))

    @staticmethod
    def _unwrap(response: requests.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise AirflowException(
                f"exchangerates.dev returned HTTP {response.status_code} with a reply that is not JSON."
            )
        if response.ok and body.get("success") is True and isinstance(body.get("data"), dict):
            return body["data"]
        raw_error = body.get("error")
        error: dict[str, Any] = raw_error if isinstance(raw_error, dict) else {}
        raise AirflowException(
            f"exchangerates.dev HTTP {response.status_code} {error.get('code', 'error')}: "
            f"{error.get('message', 'no message in the reply')}"
        )

    def get_latest(
        self,
        base: str,
        symbols: str | Iterable[str] | None = None,
        decimal_places: int | None = DEFAULT_DECIMAL_PLACES,
    ) -> dict[str, Any]:
        """Latest rates of ``base``: ``{"base", "as_of", "rates"}``. No symbols: every active currency."""
        return self._get(
            f"/v1/rates/latest/{_seg(base.upper())}",
            {"symbols": normalise_symbols(symbols), "decimal_places": decimal_places},
        )

    def get_rate(
        self, base: str, quote: str, decimal_places: int | None = DEFAULT_DECIMAL_PLACES
    ) -> dict[str, Any]:
        """The latest rate for one pair (``{"base", "quote", "rate", "as_of"}``)."""
        return self._get(
            f"/v1/rates/{_seg(base.upper())}/{_seg(quote.upper())}",
            {"decimal_places": decimal_places},
        )

    def get_historical(
        self,
        base: str,
        on: str | date_type,
        symbols: str | Iterable[str] | None = None,
        decimal_places: int | None = DEFAULT_DECIMAL_PLACES,
    ) -> dict[str, Any]:
        """Rates of ``base`` on one day (``YYYY-MM-DD`` or a ``date``)."""
        return self._get(
            f"/v1/rates/historical/{_seg(base.upper())}/{_seg(_iso(on))}",
            {"symbols": normalise_symbols(symbols), "decimal_places": decimal_places},
        )

    def get_timeseries(
        self,
        base: str,
        start_date: str | date_type,
        end_date: str | date_type,
        symbols: str | Iterable[str],
        decimal_places: int | None = DEFAULT_DECIMAL_PLACES,
    ) -> dict[str, Any]:
        """Daily rates from ``start_date`` to ``end_date`` (at most 366 days, 1 to 10 symbols)."""
        return self._get(
            f"/v1/rates/timeseries/{_seg(base.upper())}",
            {
                "start_date": _iso(start_date),
                "end_date": _iso(end_date),
                "symbols": normalise_symbols(symbols),
                "decimal_places": decimal_places,
            },
        )

    def convert(
        self,
        amount: float | int | str,
        from_currency: str,
        to_currency: str,
        on: str | date_type | None = None,
        decimal_places: int | None = DEFAULT_DECIMAL_PLACES,
    ) -> dict[str, Any]:
        """Convert ``amount`` at the latest rate, or at the rate of day ``on``."""
        return self._get(
            f"/v1/convert/{_seg(from_currency.upper())}/{_seg(to_currency.upper())}/{_seg(amount)}",
            {"date": _iso(on) if on is not None else None, "decimal_places": decimal_places},
        )

    def get_currencies(self, status: str | None = None) -> dict[str, Any]:
        """Every currency code the API knows. ``status`` is ``active``, ``retired`` or ``None`` for both."""
        return self._get("/v1/rates/assets", {"status": status})

    def test_connection(self) -> tuple[bool, str]:
        """Used by the Airflow UI's Test button: one call, no retries, so the button answers fast."""
        try:
            self._get("/v1/rates/USD/EUR", max_retries=0)
        except AirflowException as exc:
            return False, str(exc)
        return True, "Connection successfully tested"
