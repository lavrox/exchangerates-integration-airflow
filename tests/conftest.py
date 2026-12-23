import json

import pytest

KEY = "test-key-not-real"


@pytest.fixture(autouse=True)
def _connection(monkeypatch):
    monkeypatch.setenv(
        "AIRFLOW_CONN_EXCHANGERATES_DEV_DEFAULT",
        json.dumps({"conn_type": "exchangerates_dev", "password": KEY}),
    )
    monkeypatch.setenv("AIRFLOW_CONN_NO_KEY", json.dumps({"conn_type": "exchangerates_dev"}))
    monkeypatch.setattr("time.sleep", lambda s: None)
