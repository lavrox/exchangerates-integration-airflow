"""Apache Airflow provider for the exchangerates.dev currency rates API.

Exposes:
- ``ExchangeratesDevHook`` (connection type ``exchangerates_dev``)
- ``ExchangeratesDevRatesOperator``, ``ExchangeratesDevTimeSeriesOperator``,
  ``ExchangeratesDevConvertOperator``
- ``ExchangeratesDevRateSensor``
"""

from __future__ import annotations

__version__ = "0.1.0"


def get_provider_info() -> dict:
    return {
        "package-name": "airflow-provider-exchangerates-dev",
        "name": "exchangerates.dev",
        "description": "exchangerates.dev provider for Apache Airflow: latest, historical and time series "
        "currency exchange rates, conversion, and a rate-threshold sensor.",
        "versions": [__version__],
        "connection-types": [
            {
                "connection-type": "exchangerates_dev",
                "hook-class-name": "exchangerates_dev_provider.hooks.exchangerates_dev.ExchangeratesDevHook",
            }
        ],
        "hooks": [
            {
                "integration-name": "exchangerates.dev",
                "python-modules": ["exchangerates_dev_provider.hooks.exchangerates_dev"],
            }
        ],
        "operators": [
            {
                "integration-name": "exchangerates.dev",
                "python-modules": ["exchangerates_dev_provider.operators.exchangerates_dev"],
            }
        ],
        "sensors": [
            {
                "integration-name": "exchangerates.dev",
                "python-modules": ["exchangerates_dev_provider.sensors.exchangerates_dev"],
            }
        ],
        "integrations": [
            {
                "integration-name": "exchangerates.dev",
                "external-doc-url": "https://exchangerates.dev/docs/",
                "tags": ["service"],
            }
        ],
    }
