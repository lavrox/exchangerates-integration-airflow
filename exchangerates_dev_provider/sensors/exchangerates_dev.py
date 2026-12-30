"""Sensor for the exchangerates.dev currency rates API."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow.exceptions import AirflowException

try:  # Airflow 3
    from airflow.sdk import BaseSensorOperator
    from airflow.sdk.bases.sensor import PokeReturnValue
except ImportError:  # Airflow 2.10
    from airflow.sensors.base import BaseSensorOperator, PokeReturnValue  # type: ignore[no-redef]

from exchangerates_dev_provider.hooks.exchangerates_dev import ExchangeratesDevHook


class ExchangeratesDevRateSensor(BaseSensorOperator):
    """Wait until the latest rate of a currency pair is above and/or below a level.

    The latest rate is a daily reference value that the API can revise through the day, so
    poking about once an hour is enough. Each poke makes one request and counts as one request
    against your plan. A temporary API error (429, 5xx, network) fails that poke after one retry;
    set ``retries=`` on the task to try again later. The rate is pushed to XCom when the condition is met.
    Set ``above``, ``below`` or both; with both, the rate must be inside the range:
    ``above < rate < below``.

    :param base_currency: Currency code the rate is quoted against, for example ``USD``.
    :param quote_currency: Currency code of the rate, for example ``EUR``.
    :param above: Succeed only when the rate is higher than this.
    :param below: Succeed only when the rate is lower than this.
    :param exchangerates_dev_conn_id: Airflow connection id.
    """

    template_fields: Sequence[str] = ("base_currency", "quote_currency", "above", "below")

    def __init__(
        self,
        *,
        base_currency: str,
        quote_currency: str,
        above: float | None = None,
        below: float | None = None,
        exchangerates_dev_conn_id: str = ExchangeratesDevHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if above is None and below is None:
            raise AirflowException("Set above, below or both.")
        self.base_currency = base_currency
        self.quote_currency = quote_currency
        self.above = above
        self.below = below
        self.exchangerates_dev_conn_id = exchangerates_dev_conn_id

    def poke(self, context: Any) -> PokeReturnValue:
        # Few in-poke retries: a reschedule sensor must not hold its worker slot while waiting.
        hook = ExchangeratesDevHook(exchangerates_dev_conn_id=self.exchangerates_dev_conn_id, max_retries=1)
        data = hook.get_rate(self.base_currency, self.quote_currency)
        rate = float(data["rate"])
        above = float(self.above) if self.above is not None else None
        below = float(self.below) if self.below is not None else None
        if above is not None and below is not None and above >= below:
            raise AirflowException(
                f"above ({above}) must be lower than below ({below}), or the sensor never succeeds."
            )
        done = (above is None or rate > above) and (below is None or rate < below)
        self.log.info(
            "%s/%s is %s (above=%s, below=%s): %s",
            self.base_currency,
            self.quote_currency,
            rate,
            above,
            below,
            "met" if done else "not met",
        )
        return PokeReturnValue(is_done=done, xcom_value=rate if done else None)
