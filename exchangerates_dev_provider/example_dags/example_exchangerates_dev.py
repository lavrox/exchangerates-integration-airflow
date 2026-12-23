"""Example DAG: get rates, convert an amount, and wait for a rate to cross a level.

Create an Airflow connection with id ``exchangerates_dev_default``, type ``exchangerates.dev``,
and your API key in the password field.
"""

from __future__ import annotations

import pendulum

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.10
    from airflow import DAG  # type: ignore[no-redef,attr-defined]

from exchangerates_dev_provider.operators.exchangerates_dev import (
    ExchangeratesDevConvertOperator,
    ExchangeratesDevRatesOperator,
    ExchangeratesDevTimeSeriesOperator,
)
from exchangerates_dev_provider.sensors.exchangerates_dev import ExchangeratesDevRateSensor

with DAG(
    dag_id="example_exchangerates_dev",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "exchangerates.dev"],
) as dag:
    # The rates of the run's day. A day without a rate (a weekend) returns the last earlier one.
    rates = ExchangeratesDevRatesOperator(
        task_id="rates_on_run_date",
        base_currency="USD",
        symbols=["EUR", "GBP", "JPY"],
        date="{{ ds }}",
    )

    # Daily rates for the 7 days up to the run's day. One call, one request.
    week = ExchangeratesDevTimeSeriesOperator(
        task_id="last_7_days",
        base_currency="USD",
        symbols="EUR,GBP",
        from_date="{{ macros.ds_add(ds, -6) }}",
        to_date="{{ ds }}",
    )

    convert = ExchangeratesDevConvertOperator(
        task_id="convert_100_usd",
        amount=100,
        from_currency="USD",
        to_currency="EUR",
        date="{{ ds }}",
    )

    # Succeeds once 1 USD buys more than 0.90 EUR; checks every 10 minutes for up to a day.
    wait = ExchangeratesDevRateSensor(
        task_id="wait_for_eur_above_0_90",
        base_currency="USD",
        quote_currency="EUR",
        above=0.90,
        poke_interval=600,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )

    rates >> week >> convert >> wait
