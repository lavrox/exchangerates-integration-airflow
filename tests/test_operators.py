import pytest
from airflow.exceptions import AirflowException

from exchangerates_dev_provider.operators.exchangerates_dev import (
    ExchangeratesDevConvertOperator,
    ExchangeratesDevRatesOperator,
    ExchangeratesDevTimeSeriesOperator,
)

API = "https://api.exchangerates.dev"


def ok(data):
    return {"json": {"success": True, "data": data}}


def test_rates_operator_latest(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD", **ok({"base": "USD", "as_of": "d", "rates": {"EUR": 0.9, "GBP": 0.8}})
    )
    out = ExchangeratesDevRatesOperator(task_id="t", base_currency="USD", symbols=["EUR", "GBP"]).execute({})
    assert out["rates"] == {"EUR": 0.9, "GBP": 0.8}
    assert requests_mock.last_request.qs == {"symbols": ["eur,gbp"], "decimal_places": ["12"]}


def test_rates_operator_historical_when_date_is_set(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/historical/USD/2026-12-18",
        **ok({"base": "USD", "as_of": "d", "rates": {"EUR": 0.93}}),
    )
    out = ExchangeratesDevRatesOperator(
        task_id="t", base_currency="USD", symbols="EUR", date="2026-12-18", decimal_places=3
    ).execute({})
    assert out["rates"] == {"EUR": 0.93}
    assert requests_mock.last_request.qs["decimal_places"] == ["3"]


def test_rates_operator_empty_date_means_latest(requests_mock):
    requests_mock.get(f"{API}/v1/rates/latest/USD", **ok({"rates": {}}))
    ExchangeratesDevRatesOperator(task_id="t", base_currency="USD", date="").execute({})


def test_timeseries_operator(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/timeseries/USD", **ok({"base": "USD", "rates": {"2026-12-17": {"EUR": 0.93}}})
    )
    out = ExchangeratesDevTimeSeriesOperator(
        task_id="t", base_currency="USD", symbols="EUR,GBP", from_date="2026-12-17", to_date="2026-12-18"
    ).execute({})
    assert "2026-12-17" in out["rates"]


@pytest.mark.parametrize("symbols", ["", [], ",".join(f"C{i:02d}" for i in range(11))])
def test_timeseries_operator_rejects_bad_symbol_counts_before_calling_the_api(requests_mock, symbols):
    op = ExchangeratesDevTimeSeriesOperator(
        task_id="t", base_currency="USD", symbols=symbols, from_date="a", to_date="b"
    )
    with pytest.raises(AirflowException, match="1 to 10"):
        op.execute({})
    assert requests_mock.call_count == 0


def test_convert_operator(requests_mock):
    requests_mock.get(
        f"{API}/v1/convert/USD/EUR/100",
        **ok({"from": "USD", "to": "EUR", "amount": 100, "rate": 0.9355, "result": 93.55, "as_of": "d"}),
    )
    out = ExchangeratesDevConvertOperator(
        task_id="t", amount=100, from_currency="usd", to_currency="eur"
    ).execute({})
    assert out["result"] == 93.55
    assert requests_mock.last_request.qs == {"decimal_places": ["12"]}


def test_convert_operator_with_date(requests_mock):
    requests_mock.get(
        f"{API}/v1/convert/USD/EUR/12.5", **ok({"from": "USD", "to": "EUR", "amount": 12.5, "result": 11.0})
    )
    ExchangeratesDevConvertOperator(
        task_id="t", amount="12.5", from_currency="USD", to_currency="EUR", date="2026-12-18"
    ).execute({})
    assert requests_mock.last_request.qs == {"date": ["2026-12-18"], "decimal_places": ["12"]}


def test_template_fields_render():
    op = ExchangeratesDevRatesOperator(task_id="t", base_currency="USD", date="{{ ds }}")
    assert "date" in op.template_fields and "symbols" in op.template_fields
    ts = ExchangeratesDevTimeSeriesOperator(
        task_id="t2", base_currency="USD", symbols="EUR", from_date="{{ ds }}", to_date="{{ ds }}"
    )
    assert {"from_date", "to_date"} <= set(ts.template_fields)


def test_custom_connection_id_is_used(monkeypatch, requests_mock):
    import json

    monkeypatch.setenv(
        "AIRFLOW_CONN_MY_FX", json.dumps({"conn_type": "exchangerates_dev", "password": "other-key"})
    )
    requests_mock.get(f"{API}/v1/rates/latest/USD", **ok({"rates": {}}))
    ExchangeratesDevRatesOperator(
        task_id="t", base_currency="USD", exchangerates_dev_conn_id="my_fx"
    ).execute({})
    assert requests_mock.last_request.headers["X-API-Key"] == "other-key"


def test_operators_leave_airflows_own_start_and_end_date_alone():
    # BaseOperator keeps start_date/end_date for scheduling; our date range must not overwrite them.
    ts = ExchangeratesDevTimeSeriesOperator(
        task_id="t", base_currency="USD", symbols="EUR", from_date="2026-12-01", to_date="2026-12-07"
    )
    assert ts.start_date is None or not isinstance(ts.start_date, str)
    assert ts.end_date is None or not isinstance(ts.end_date, str)
