"""Hook for the exchangerates.dev currency rates API."""

from __future__ import annotations

import time
from collections.abc import Iterable
from datetime import date as date_type
from typing import Any

import requests
from airflow.exceptions import AirflowException

try:  # Airflow 3
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2.10
    from airflow.hooks.base import BaseHook  # type: ignore[no-redef,attr-defined]

DEFAULT_BASE_URL = "https://api.exchangerates.dev"
_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
_MAX_WAIT_SECONDS = 60.0


def normalise_symbols(symbols: str | Iterable[str] | None) -> str | None:
    """Turn ``"eur, gbp"`` or ``["eur", "GBP"]`` into ``"EUR,GBP"``; ``None`` or empty stays ``None``."""
    if symbols is None:
        return None
    items = symbols.split(",") if isinstance(symbols, str) else list(symbols)
    codes = [str(s).strip().upper() for s in items if str(s).strip()]
    return ",".join(codes) or None


def _iso(value: str | date_type) -> str:
    return value.isoformat() if isinstance(value, date_type) else str(value).strip()


class ExchangeratesDevHook(BaseHook):
    """Talk to the exchangerates.dev API.

    The connection's ``password`` field holds the API key; the other fields are unused.
    The key is sent in the ``X-API-Key`` header, never in the URL.

    Every method returns the ``data`` object of the API reply. A failed call raises
    ``AirflowException`` with the API's error code and message. HTTP 429 and 5xx replies
    and network errors are retried, waiting for ``Retry-After`` (at most 60 seconds) and
    otherwise 1, 2, 4... seconds.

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
            session = requests.Session()
            session.headers["X-API-Key"] = conn.password
            session.headers["Accept"] = "application/json"
            self._session = session
        return self._session

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        session = self.get_conn()
        url = f"{DEFAULT_BASE_URL}{path}"
        clean = {k: v for k, v in (params or {}).items() if v is not None}
        for attempt in range(self.max_retries + 1):
            last = attempt == self.max_retries
            try:
                response = session.get(url, params=clean, timeout=self.timeout)
            except requests.RequestException as exc:
                if last:
                    raise AirflowException(
                        f"exchangerates.dev request failed: {type(exc).__name__}"
                    ) from None
                self._wait(attempt, None)
                continue
            if response.status_code in _RETRY_STATUSES and not last:
                self._wait(attempt, response.headers.get("Retry-After"))
                continue
            return self._unwrap(response)
        raise AirflowException("exchangerates.dev request failed")  # pragma: no cover

    @staticmethod
    def _wait(attempt: int, retry_after: str | None) -> None:
        try:
            seconds = float(retry_after) if retry_after is not None else 2.0**attempt
        except ValueError:
            seconds = 2.0**attempt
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
        decimal_places: int | None = None,
    ) -> dict[str, Any]:
        """Latest rates of ``base``: ``{"base", "as_of", "rates"}``. No symbols: every active currency."""
        return self._get(
            f"/v1/rates/latest/{base.strip().upper()}",
            {"symbols": normalise_symbols(symbols), "decimal_places": decimal_places},
        )

    def get_rate(self, base: str, quote: str, decimal_places: int | None = None) -> dict[str, Any]:
        """The latest rate for one pair (``{"base", "quote", "rate", "as_of"}``)."""
        return self._get(
            f"/v1/rates/{base.strip().upper()}/{quote.strip().upper()}",
            {"decimal_places": decimal_places},
        )

    def get_historical(
        self,
        base: str,
        on: str | date_type,
        symbols: str | Iterable[str] | None = None,
        decimal_places: int | None = None,
    ) -> dict[str, Any]:
        """Rates of ``base`` on one day (``YYYY-MM-DD`` or a ``date``)."""
        return self._get(
            f"/v1/rates/historical/{base.strip().upper()}/{_iso(on)}",
            {"symbols": normalise_symbols(symbols), "decimal_places": decimal_places},
        )

    def get_timeseries(
        self,
        base: str,
        start_date: str | date_type,
        end_date: str | date_type,
        symbols: str | Iterable[str],
        decimal_places: int | None = None,
    ) -> dict[str, Any]:
        """Daily rates from ``start_date`` to ``end_date`` (at most 366 days, 1 to 10 symbols)."""
        return self._get(
            f"/v1/rates/timeseries/{base.strip().upper()}",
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
        decimal_places: int | None = None,
    ) -> dict[str, Any]:
        """Convert ``amount`` at the latest rate, or at the rate of day ``on``."""
        return self._get(
            f"/v1/convert/{from_currency.strip().upper()}/{to_currency.strip().upper()}/{str(amount).strip()}",
            {"date": _iso(on) if on is not None else None, "decimal_places": decimal_places},
        )

    def get_currencies(self, status: str | None = None) -> dict[str, Any]:
        """Every currency code the API knows. ``status`` is ``active``, ``retired`` or ``None`` for both."""
        return self._get("/v1/rates/assets", {"status": status})

    def test_connection(self) -> tuple[bool, str]:
        """Used by the Airflow UI's Test button: one latest-rate call."""
        try:
            self.get_rate("USD", "EUR")
        except AirflowException as exc:
            return False, str(exc)
        return True, "Connection successfully tested"
