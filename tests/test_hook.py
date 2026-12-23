import pytest
import requests
from airflow.exceptions import AirflowException

from exchangerates_dev_provider.hooks.exchangerates_dev import ExchangeratesDevHook, normalise_symbols
from tests.conftest import KEY

API = "https://api.exchangerates.dev"


def ok(data):
    return {"json": {"success": True, "data": data}}


def test_normalise_symbols():
    assert normalise_symbols("eur, gbp") == "EUR,GBP"
    assert normalise_symbols([" eur", "GBP "]) == "EUR,GBP"
    assert normalise_symbols("") is None
    assert normalise_symbols([]) is None
    assert normalise_symbols(None) is None


def test_get_latest_sends_key_in_header_not_url(requests_mock):
    m = requests_mock.get(
        f"{API}/v1/rates/latest/USD", **ok({"base": "USD", "as_of": "x", "rates": {"EUR": 0.9}})
    )
    data = ExchangeratesDevHook().get_latest("usd", ["eur", "gbp"], decimal_places=4)
    assert data["rates"] == {"EUR": 0.9}
    req = m.last_request
    assert req.headers["X-API-Key"] == KEY
    assert KEY not in req.url
    assert req.qs == {"symbols": ["eur,gbp"], "decimal_places": ["4"]}  # requests-mock lowercases the query


def test_none_params_are_not_sent(requests_mock):
    m = requests_mock.get(f"{API}/v1/rates/latest/USD", **ok({"rates": {}}))
    ExchangeratesDevHook().get_latest("USD")
    assert m.last_request.qs == {}


def test_get_rate_historical_timeseries_convert_currencies(requests_mock):
    requests_mock.get(f"{API}/v1/rates/EUR/GBP", **ok({"rate": 0.83}))
    requests_mock.get(f"{API}/v1/rates/historical/USD/2026-12-18", **ok({"rates": {"EUR": 0.93}}))
    requests_mock.get(f"{API}/v1/rates/timeseries/USD", **ok({"rates": {}}))
    requests_mock.get(f"{API}/v1/convert/USD/EUR/100", **ok({"result": 93.5}))
    requests_mock.get(f"{API}/v1/rates/assets", **ok({"EUR": {}}))
    h = ExchangeratesDevHook()
    assert h.get_rate("eur", "gbp")["rate"] == 0.83
    assert h.get_historical("USD", "2026-12-18", "EUR")["rates"] == {"EUR": 0.93}
    h.get_timeseries("USD", "2026-12-01", "2026-12-07", "eur")
    assert requests_mock.last_request.qs == {
        "start_date": ["2026-12-01"],
        "end_date": ["2026-12-07"],
        "symbols": ["eur"],
    }
    h.convert(100, "usd", "eur", on="2026-12-18")
    assert requests_mock.last_request.qs == {"date": ["2026-12-18"]}
    h.get_currencies("retired")
    assert requests_mock.last_request.qs == {"status": ["retired"]}


def test_date_objects_are_accepted(requests_mock):
    import datetime

    requests_mock.get(f"{API}/v1/rates/historical/USD/2026-12-18", **ok({"rates": {}}))
    ExchangeratesDevHook().get_historical("USD", datetime.date(2026, 12, 18))


def test_error_reply_raises_with_code_and_message_but_not_key(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        status_code=400,
        json={
            "success": False,
            "error": {
                "code": "invalid_asset",
                "message": "The requested currency asset ZZZ is not supported.",
            },
        },
    )
    with pytest.raises(AirflowException) as e:
        ExchangeratesDevHook().get_latest("USD", "ZZZ")
    assert "HTTP 400 invalid_asset" in str(e.value) and "ZZZ" in str(e.value)
    assert KEY not in str(e.value)
    assert requests_mock.call_count == 1  # 4xx is not retried


def test_401_is_not_retried(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        status_code=401,
        json={"success": False, "error": {"code": "invalid_api_key", "message": "bad key"}},
    )
    with pytest.raises(AirflowException, match="invalid_api_key"):
        ExchangeratesDevHook().get_latest("USD")
    assert requests_mock.call_count == 1


def test_429_and_5xx_are_retried(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        [
            {"status_code": 429, "headers": {"Retry-After": "3"}, "json": {"success": False}},
            {"status_code": 503, "text": "oops"},
            {"status_code": 200, "json": {"success": True, "data": {"rates": {"EUR": 1}}}},
        ],
    )
    assert ExchangeratesDevHook().get_latest("USD")["rates"] == {"EUR": 1}
    assert requests_mock.call_count == 3
    assert waits == [3.0, 2.0]  # Retry-After first, then 2 ** attempt (attempt 1)


def test_retry_after_is_capped(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        [
            {"status_code": 429, "headers": {"Retry-After": "86400"}, "json": {}},
            {"status_code": 200, "json": {"success": True, "data": {}}},
        ],
    )
    ExchangeratesDevHook().get_latest("USD")
    assert waits == [60.0]


def test_gives_up_after_max_retries(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        status_code=429,
        json={"success": False, "error": {"code": "rate_limited", "message": "slow down"}},
    )
    with pytest.raises(AirflowException, match="429 rate_limited"):
        ExchangeratesDevHook(max_retries=2).get_latest("USD")
    assert requests_mock.call_count == 3


def test_network_error_is_retried_then_reported_without_url_or_key(requests_mock):
    requests_mock.get(f"{API}/v1/rates/latest/USD", exc=requests.ConnectionError(f"boom {KEY}"))
    with pytest.raises(AirflowException) as e:
        ExchangeratesDevHook(max_retries=1).get_latest("USD")
    assert requests_mock.call_count == 2
    assert KEY not in str(e.value)


def test_non_json_reply(requests_mock):
    requests_mock.get(f"{API}/v1/rates/latest/USD", text="<html>nope</html>")
    with pytest.raises(AirflowException, match="not JSON"):
        ExchangeratesDevHook().get_latest("USD")


def test_missing_key(requests_mock):
    with pytest.raises(AirflowException, match="no API key"):
        ExchangeratesDevHook(exchangerates_dev_conn_id="no_key").get_latest("USD")


def test_test_connection(requests_mock):
    requests_mock.get(f"{API}/v1/rates/USD/EUR", **ok({"rate": 0.9}))
    assert ExchangeratesDevHook().test_connection() == (True, "Connection successfully tested")
    requests_mock.get(
        f"{API}/v1/rates/USD/EUR",
        status_code=401,
        json={"success": False, "error": {"code": "invalid_api_key", "message": "bad key"}},
    )
    ok_, msg = ExchangeratesDevHook().test_connection()
    assert ok_ is False and "invalid_api_key" in msg
