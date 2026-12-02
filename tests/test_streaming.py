import pytest

from retail.config import Names
from retail.streaming import is_schema_change_error, run_with_schema_retry


class FakeAutoLoaderError(Exception):
    pass


def test_retries_schema_change_then_succeeds():
    calls = []

    def run():
        calls.append(1)
        if len(calls) == 1:
            raise FakeAutoLoaderError("[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH] ...")

    assert run_with_schema_retry(run, log=lambda m: None) == 2


def test_other_errors_are_not_retried():
    calls = []

    def run():
        calls.append(1)
        raise RuntimeError("PERMISSION_DENIED")

    with pytest.raises(RuntimeError):
        run_with_schema_retry(run, log=lambda m: None)
    assert len(calls) == 1


def test_gives_up_after_attempts():
    def run():
        raise FakeAutoLoaderError("UnknownFieldException")

    with pytest.raises(FakeAutoLoaderError):
        run_with_schema_retry(run, attempts=2, log=lambda m: None)


def test_classifier():
    assert is_schema_change_error(Exception("DELTA_SCHEMA_CHANGED: restart"))
    assert not is_schema_change_error(Exception("FILE_NOT_FOUND"))


def test_names():
    n = Names("dev")
    assert n.bronze_table("pos_sales") == "dev.retail_bronze.pos_sales"
    assert n.landing_path == "/Volumes/dev/retail_ops/landing"
    assert n.checkpoint("silver", "orders") == "/Volumes/dev/retail_ops/checkpoints/silver/orders"
