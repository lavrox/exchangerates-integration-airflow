import importlib

from exchangerates_dev_provider import __version__, get_provider_info


def test_provider_info_points_at_real_modules_and_classes():
    info = get_provider_info()
    assert info["package-name"] == "airflow-provider-exchangerates-dev"
    assert info["versions"] == [__version__]
    for group in ("hooks", "operators", "sensors"):
        for entry in info[group]:
            for module in entry["python-modules"]:
                importlib.import_module(module)
    conn = info["connection-types"][0]
    module, _, cls = conn["hook-class-name"].rpartition(".")
    hook = getattr(importlib.import_module(module), cls)
    assert hook.conn_type == conn["connection-type"]
    assert hook.default_conn_name == "exchangerates_dev_default"


def test_example_dag_loads():
    from exchangerates_dev_provider.example_dags.example_exchangerates_dev import dag

    assert [t.task_id for t in dag.tasks] == [
        "rates_on_run_date",
        "last_7_days",
        "convert_100_usd",
        "wait_for_eur_above_0_90",
    ]
    assert dag.task_dict["last_7_days"].downstream_task_ids == {"convert_100_usd"}
