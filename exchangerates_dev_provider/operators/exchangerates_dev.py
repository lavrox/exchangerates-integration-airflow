"""Operators for the exchangerates.dev currency rates API."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow.exceptions import AirflowException

try:  # Airflow 3
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2.10
    from airflow.models import BaseOperator  # type: ignore[no-redef]

from exchangerates_dev_provider.hooks.exchangerates_dev import (
    DEFAULT_DECIMAL_PLACES,
    ExchangeratesDevHook,
    normalise_symbols,
)


class _ExchangeratesDevOperator(BaseOperator):
    """Shared connection settings."""

    def __init__(
        self,
        *,
        exchangerates_dev_conn_id: str = ExchangeratesDevHook.default_conn_name,
        decimal_places: int | None = DEFAULT_DECIMAL_PLACES,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.exchangerates_dev_conn_id = exchangerates_dev_conn_id
        self.decimal_places = decimal_places

    def _hook(self) -> ExchangeratesDevHook:
        return ExchangeratesDevHook(exchangerates_dev_conn_id=self.exchangerates_dev_conn_id)


class ExchangeratesDevRatesOperator(_ExchangeratesDevOperator):
    """Fetch the rates of one base currency and return them (the return value goes to XCom).

    Without ``date`` the latest rates are fetched; with ``date`` the rates of that day.
    The reply holds ``base``, ``as_of`` and ``rates``. For a past date the API keeps
    ``as_of`` at the day you asked for and lists any currency whose rate is from an
    earlier day in ``fallback_dates``.

    :param base_currency: Currency code the rates are quoted against, for example ``USD``.
    :param symbols: Codes to return, a list or ``"EUR,GBP"``. Empty returns every active currency.
    :param date: ``YYYY-MM-DD``, usually ``"{{ ds }}"``. Empty means latest.
    """

    template_fields: Sequence[str] = ("base_currency", "symbols", "date")

    def __init__(
        self,
        *,
        base_currency: str,
        symbols: str | Sequence[str] | None = None,
        date: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.base_currency = base_currency
        self.symbols = symbols
        self.date = date

    def execute(self, context: Any) -> dict[str, Any]:
        hook = self._hook()
        if self.date:
            data = hook.get_historical(self.base_currency, self.date, self.symbols, self.decimal_places)
        else:
            data = hook.get_latest(self.base_currency, self.symbols, self.decimal_places)
        self.log.info(
            "Got %d rates for %s as of %s", len(data.get("rates", {})), data.get("base"), data.get("as_of")
        )
        return data


class ExchangeratesDevTimeSeriesOperator(_ExchangeratesDevOperator):
    """Fetch daily rates between two dates and return them (the return value goes to XCom).

    One call counts as one request however many days it returns. The API takes 1 to 10
    currencies and at most 366 days a call. Days without a rate, such as weekends, are
    missing from ``rates``.

    :param base_currency: Currency code the rates are quoted against.
    :param symbols: 1 to 10 codes, a list or ``"EUR,GBP"``.
    :param from_date: First day, ``YYYY-MM-DD``. Not ``start_date``, which Airflow uses itself.
    :param to_date: Last day, ``YYYY-MM-DD``.
    """

    template_fields: Sequence[str] = ("base_currency", "symbols", "from_date", "to_date")

    def __init__(
        self,
        *,
        base_currency: str,
        symbols: str | Sequence[str],
        from_date: str,
        to_date: str,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.base_currency = base_currency
        self.symbols = symbols
        self.from_date = from_date
        self.to_date = to_date

    def execute(self, context: Any) -> dict[str, Any]:
        codes = normalise_symbols(self.symbols)
        if not codes or len(codes.split(",")) > 10:
            raise AirflowException("symbols must hold 1 to 10 currency codes for a time series.")
        data = self._hook().get_timeseries(
            self.base_currency, self.from_date, self.to_date, codes, self.decimal_places
        )
        self.log.info("Got %d days of rates for %s", len(data.get("rates", {})), data.get("base"))
        return data


class ExchangeratesDevConvertOperator(_ExchangeratesDevOperator):
    """Convert an amount between two currencies and return the reply (it goes to XCom).

    The reply holds ``from``, ``to``, ``amount``, ``rate``, ``result`` and ``as_of``.

    :param amount: The amount to convert.
    :param from_currency: Currency code of the amount.
    :param to_currency: Currency code to convert to.
    :param date: ``YYYY-MM-DD`` to convert at the rate of that day. Empty means the latest rate.
    """

    template_fields: Sequence[str] = ("amount", "from_currency", "to_currency", "date")

    def __init__(
        self,
        *,
        amount: float | int | str,
        from_currency: str,
        to_currency: str,
        date: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.amount = amount
        self.from_currency = from_currency
        self.to_currency = to_currency
        self.date = date

    def execute(self, context: Any) -> dict[str, Any]:
        data = self._hook().convert(
            self.amount, self.from_currency, self.to_currency, self.date or None, self.decimal_places
        )
        self.log.info(
            "%s %s = %s %s", data.get("amount"), data.get("from"), data.get("result"), data.get("to")
        )
        return data
