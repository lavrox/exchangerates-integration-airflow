# airflow-provider-exchangerates-dev

An [Apache Airflow](https://airflow.apache.org) provider for [exchangerates.dev](https://exchangerates.dev), a currency exchange rates API. It gives a DAG a hook, three operators and a sensor to fetch rates, convert amounts and wait for a rate to cross a level.

This is a third-party package from Lavrox, which runs exchangerates.dev. It is not part of Apache Airflow and is not endorsed by the Apache Software Foundation.

## Install

```bash
pip install airflow-provider-exchangerates-dev
```

It needs Apache Airflow 2.10 or later (3.x included) and Python 3.10 or later. Install it in the environment where your workers run.

## Set up the connection

1. Create a free API key at [exchangerates.dev](https://exchangerates.dev).
2. In Airflow, create a connection with **Connection Id** `exchangerates_dev_default`, **Connection Type** `exchangerates.dev`, and the key in the **API key** field (the password).

Or set it in the environment (the key goes in `password`):

```bash
export AIRFLOW_CONN_EXCHANGERATES_DEV_DEFAULT='{"conn_type": "exchangerates_dev", "password": "<your key>"}'
```

The key is sent in the `X-API-Key` header, never in a URL. Pick another connection with `exchangerates_dev_conn_id=` on any operator, sensor or hook.

## Use it

```python
from exchangerates_dev_provider.operators.exchangerates_dev import (
    ExchangeratesDevConvertOperator,
    ExchangeratesDevRatesOperator,
    ExchangeratesDevTimeSeriesOperator,
)
from exchangerates_dev_provider.sensors.exchangerates_dev import ExchangeratesDevRateSensor

# The rates of the run's day, for three currencies.
rates = ExchangeratesDevRatesOperator(
    task_id="rates", base_currency="USD", symbols=["EUR", "GBP", "JPY"], date="{{ ds }}"
)

# Daily rates for a week: one call, one request.
week = ExchangeratesDevTimeSeriesOperator(
    task_id="week",
    base_currency="USD",
    symbols="EUR,GBP",
    from_date="{{ macros.ds_add(ds, -6) }}",
    to_date="{{ ds }}",
)

# Convert an amount.
convert = ExchangeratesDevConvertOperator(
    task_id="convert", amount=100, from_currency="USD", to_currency="EUR", date="{{ ds }}"
)

# Wait until 1 USD buys more than 0.90 EUR.
wait = ExchangeratesDevRateSensor(
    task_id="wait",
    base_currency="USD",
    quote_currency="EUR",
    above=0.90,
    poke_interval=600,
    mode="reschedule",
)
```

A full DAG is in [`exchangerates_dev_provider/example_dags/example_exchangerates_dev.py`](exchangerates_dev_provider/example_dags/example_exchangerates_dev.py).

### What each piece does

| Class | What it does | Returns (to XCom) |
|---|---|---|
| `ExchangeratesDevHook` | Calls the API: `get_latest`, `get_rate`, `get_historical`, `get_timeseries`, `convert`, `get_currencies`. | The `data` object of the reply |
| `ExchangeratesDevRatesOperator` | Latest rates, or the rates of one day when `date` is set. Empty `symbols` means every active currency. | `{"base", "as_of", "rates"}` |
| `ExchangeratesDevTimeSeriesOperator` | Daily rates between two dates, 1 to 10 currencies, at most 366 days. | `{"base", "start_date", "end_date", "rates": {day: {code: rate}}}` |
| `ExchangeratesDevConvertOperator` | Converts an amount at the latest rate, or the rate of `date`. | `{"from", "to", "amount", "rate", "result", "as_of"}` |
| `ExchangeratesDevRateSensor` | Succeeds when the latest rate is above and/or below a level. Each poke is one request. | The rate |

Templated fields: currencies, symbols, dates, amount and the sensor levels, so `{{ ds }}` works.

## Things to know

- **Weekends and holidays.** Asking for a past date returns that date as `as_of` even when the market was closed; currencies whose rate is from an earlier day are listed in `fallback_dates`. In a time series, days without a rate are left out.
- **Requests.** Every successful call counts as one request against your plan, however much data it returns. Errors never count. See the pricing page on [exchangerates.dev](https://exchangerates.dev) for what each plan allows.
- **Errors and retries.** A failed call raises `AirflowException` with the API's error code and message, for example `exchangerates.dev HTTP 400 invalid_asset: ...`. The hook retries HTTP 429, 5xx and network errors up to 5 times (`max_retries`), waiting for `Retry-After` (at most 60 seconds) or 1, 2, 4... seconds. Other 4xx errors are not retried, so a wrong key or currency code fails the task at once.
- **Floats.** Rates come back as JSON numbers. Pass `decimal_places` (0 to 18) to the operators to set the precision the API returns.
- The API's full reference is at [exchangerates.dev/docs](https://exchangerates.dev/docs/).

## Development

```bash
pip install -e ".[test,dev]"
pytest
ruff check . && ruff format --check . && mypy exchangerates_dev_provider
```

The tests mock the API and need no key.

## Licence

MIT. See [LICENSE](LICENSE).
