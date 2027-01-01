# Changelog

## 0.1.1

- Rates and conversions now ask for 12 decimal places by default. Small rates, such as JPY to KWD, keep more digits than with the API's default of 6. `decimal_places` still overrides it.

## 0.1.0

First release: `ExchangeratesDevHook` (connection type `exchangerates_dev`), `ExchangeratesDevRatesOperator`, `ExchangeratesDevTimeSeriesOperator`, `ExchangeratesDevConvertOperator` and `ExchangeratesDevRateSensor`, with an example DAG.
