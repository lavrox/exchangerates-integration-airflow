# Changelog

## 0.1.1

- Rates and conversions now ask for 12 decimal places by default. Before, the API's default of 6 left rates from a low-value base currency (VND, IRR) with only one or two significant digits. `decimal_places` still overrides it.

## 0.1.0

First release: `ExchangeratesDevHook` (connection type `exchangerates_dev`), `ExchangeratesDevRatesOperator`, `ExchangeratesDevTimeSeriesOperator`, `ExchangeratesDevConvertOperator` and `ExchangeratesDevRateSensor`, with an example DAG.
