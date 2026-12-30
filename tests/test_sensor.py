import pytest
from airflow.exceptions import AirflowException

from exchangerates_dev_provider.sensors.exchangerates_dev import ExchangeratesDevRateSensor

API = "https://api.exchangerates.dev"


def rate(requests_mock, value):
    requests_mock.get(
        f"{API}/v1/rates/USD/EUR",
        json={"success": True, "data": {"base": "USD", "quote": "EUR", "rate": value, "as_of": "d"}},
    )


@pytest.mark.parametrize(
    "above,below,value,done",
    [
        (0.90, None, 0.93, True),
        (0.90, None, 0.90, False),  # strictly above
        (0.90, None, 0.85, False),
        (None, 0.90, 0.85, True),
        (None, 0.90, 0.90, False),  # strictly below
        (0.90, 0.95, 0.93, True),
        (0.90, 0.95, 0.96, False),
        (0.90, 0.95, 0.89, False),
    ],
)
def test_poke(requests_mock, above, below, value, done):
    rate(requests_mock, value)
    result = ExchangeratesDevRateSensor(
        task_id="s", base_currency="USD", quote_currency="EUR", above=above, below=below
    ).poke({})
    assert result.is_done is done
    assert result.xcom_value == (value if done else None)


def test_needs_a_level():
    with pytest.raises(AirflowException, match="above, below or both"):
        ExchangeratesDevRateSensor(task_id="s", base_currency="USD", quote_currency="EUR")


def test_api_error_fails_the_poke(requests_mock):
    requests_mock.get(
        f"{API}/v1/rates/USD/EUR",
        status_code=401,
        json={"success": False, "error": {"code": "invalid_api_key", "message": "bad"}},
    )
    with pytest.raises(AirflowException, match="invalid_api_key"):
        ExchangeratesDevRateSensor(task_id="s", base_currency="USD", quote_currency="EUR", above=1).poke({})


def test_impossible_range_is_rejected(requests_mock):
    rate(requests_mock, 0.93)
    with pytest.raises(AirflowException, match="must be lower than"):
        ExchangeratesDevRateSensor(
            task_id="s", base_currency="USD", quote_currency="EUR", above=0.95, below=0.90
        ).poke({})


def test_sensor_hook_retries_little(requests_mock, monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    requests_mock.get(f"{API}/v1/rates/USD/EUR", status_code=503, text="x")
    with pytest.raises(AirflowException):
        ExchangeratesDevRateSensor(task_id="s", base_currency="USD", quote_currency="EUR", above=1).poke({})
    assert requests_mock.call_count == 2 and waits == [1.0]
