import re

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
    ExchangeratesDevHook().get_latest("USD", decimal_places=None)
    assert m.last_request.qs == {}


def test_low_value_base_keeps_its_digits(requests_mock):
    # Without decimal_places the API rounds this rate to 0.000001, almost double the real one.
    requests_mock.get(f"{API}/v1/rates/latest/IRR", **ok({"rates": {"USD": 0.000001}}))
    requests_mock.get(
        f"{API}/v1/rates/latest/IRR?decimal_places=12", **ok({"rates": {"USD": 0.000000512292}})
    )
    assert ExchangeratesDevHook().get_latest("IRR", "USD")["rates"] == {"USD": 0.000000512292}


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
        "decimal_places": ["12"],
    }
    h.convert(100, "usd", "eur", on="2026-12-18")
    assert requests_mock.last_request.qs == {"date": ["2026-12-18"], "decimal_places": ["12"]}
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
    assert waits == [3.0, 1.0]  # Retry-After first, then 2 ** 0 for the first 5xx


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
        json={"success": False, "error": {"code": "rate_limit_exceeded", "message": "slow down"}},
    )
    with pytest.raises(AirflowException, match="429 rate_limit_exceeded"):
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


def test_429_without_retry_after_waits_a_minute_and_retries_at_most_twice(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    body = {
        "success": False,
        "error": {
            "code": "rate_limit_exceeded",
            "message": "Burst rate limit exceeded. Slow down and retry in a minute.",
        },
    }
    requests_mock.get(f"{API}/v1/rates/latest/USD", status_code=429, json=body)
    with pytest.raises(AirflowException, match="429 rate_limit_exceeded"):
        ExchangeratesDevHook(max_retries=5).get_latest("USD")
    assert requests_mock.call_count == 3 and waits == [60.0, 60.0]


def test_spent_daily_quota_is_not_retried(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    body = {
        "success": False,
        "error": {
            "code": "rate_limit_exceeded",
            "message": "Daily request quota exceeded. Try again tomorrow or upgrade your plan.",
        },
    }
    requests_mock.get(f"{API}/v1/rates/latest/USD", status_code=429, json=body)
    with pytest.raises(AirflowException, match="Daily request quota"):
        ExchangeratesDevHook().get_latest("USD")
    assert requests_mock.call_count == 1 and waits == []


@pytest.mark.parametrize("status", [500, 501, 502, 503, 504, 520, 522, 524])
def test_every_5xx_is_retried(requests_mock, status):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        [
            {"status_code": status, "text": "x"},
            {"status_code": 200, "json": {"success": True, "data": {"rates": {}}}},
        ],
    )
    ExchangeratesDevHook().get_latest("USD")
    assert requests_mock.call_count == 2


def test_test_connection_makes_one_call_and_never_retries(requests_mock):
    requests_mock.get(f"{API}/v1/rates/USD/EUR", status_code=503, text="x")
    ok_, msg = ExchangeratesDevHook().test_connection()
    assert ok_ is False and "503" in msg and requests_mock.call_count == 1


def test_redirects_are_not_followed_so_the_key_stays_on_our_host(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/latest/USD", status_code=302, headers={"Location": "https://evil.example/x"}, text=""
    )
    other = requests_mock.get("https://evil.example/x", json={"success": True, "data": {}})
    with pytest.raises(AirflowException, match="302"):
        ExchangeratesDevHook().get_latest("USD")
    assert other.call_count == 0


def test_datetime_is_sent_as_a_plain_date(requests_mock):
    import datetime

    m = requests_mock.get(f"{API}/v1/rates/historical/USD/2026-12-18", **ok({"rates": {}}))
    ExchangeratesDevHook().get_historical(
        "USD", datetime.datetime(2026, 12, 18, 3, 0, tzinfo=datetime.timezone.utc)
    )
    assert m.called
    m2 = requests_mock.get(f"{API}/v1/convert/USD/EUR/5", **ok({"result": 1}))
    ExchangeratesDevHook().convert(5, "USD", "EUR", on=datetime.datetime(2026, 12, 18, 3, 0))
    assert m2.last_request.qs == {"date": ["2026-12-18"], "decimal_places": ["12"]}


def test_path_values_are_encoded(requests_mock):
    m = requests_mock.get(
        re.compile(r"https://api\.exchangerates\.dev/v1/convert/.*"),
        **ok({"result": 1}),
    )
    ExchangeratesDevHook().convert("1,000/7?x=1", "USD", "EUR")
    assert m.last_request.path.startswith("/v1/convert/usd/eur/1%2c000%2f7%3fx%3d1")
    assert m.last_request.qs == {"decimal_places": ["12"]}


def test_key_whitespace_is_trimmed(monkeypatch, requests_mock):
    import json

    monkeypatch.setenv(
        "AIRFLOW_CONN_PADDED", json.dumps({"conn_type": "exchangerates_dev", "password": f" {KEY}\n"})
    )
    m = requests_mock.get(f"{API}/v1/rates/latest/USD", **ok({"rates": {}}))
    ExchangeratesDevHook("padded").get_latest("USD")
    assert m.last_request.headers["X-API-Key"] == KEY


def test_unsendable_key_fails_at_once_without_leaking_it(monkeypatch):
    import json

    monkeypatch.setenv(
        "AIRFLOW_CONN_CURLY",
        json.dumps({"conn_type": "exchangerates_dev", "password": "key\u201cwith-curly-quote"}),
    )
    with pytest.raises(AirflowException, match="stray characters") as e:
        ExchangeratesDevHook("curly").get_latest("USD")
    assert "with-curly" not in str(e.value)
    ok_, msg = ExchangeratesDevHook("curly").test_connection()
    assert ok_ is False and "with-curly" not in msg


def test_none_in_symbols_is_skipped():
    assert normalise_symbols(["EUR", None, " gbp "]) == "EUR,GBP"


@pytest.mark.parametrize("value", ["", " ", ".", ".."])
def test_empty_and_dot_segments_are_refused(requests_mock, value):
    with pytest.raises(AirflowException, match="not a valid"):
        ExchangeratesDevHook().get_rate(value, "EUR")
    assert requests_mock.call_count == 0


def test_retry_after_nan_falls_back_to_the_default_wait(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    requests_mock.get(
        f"{API}/v1/rates/latest/USD",
        [
            {"status_code": 429, "headers": {"Retry-After": "nan"}, "json": {}},
            {"status_code": 200, "json": {"success": True, "data": {"rates": {}}}},
        ],
    )
    ExchangeratesDevHook().get_latest("USD")
    assert waits == [60.0]


def test_key_with_a_line_break_inside_is_refused_and_not_chained(monkeypatch):
    import json

    monkeypatch.setenv(
        "AIRFLOW_CONN_NEWLINE",
        json.dumps({"conn_type": "exchangerates_dev", "password": "abc\ndef-secret-part"}),
    )
    with pytest.raises(AirflowException) as e:
        ExchangeratesDevHook("newline").get_latest("USD")
    assert "secret-part" not in repr(e.value) + repr(e.value.__context__) + repr(e.value.__cause__)
