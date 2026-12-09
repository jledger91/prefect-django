import datetime
from unittest import mock

import pytest
from django.db import connection, transaction
from django.test import override_settings

from prefect_django import db, flow, task


@pytest.fixture
def calls(monkeypatch):
    """Records each `close_old_connections` the decorators make."""
    calls = []
    monkeypatch.setattr(db, "close_old_connections", lambda: calls.append("close"))
    with override_settings(PREFECT_DJANGO={"CLOSE_OLD_CONNECTIONS": True}):
        yield calls


@pytest.mark.parametrize("decorator", [task, task(retries=1), flow(deploy=False)])
def test_closes_old_connections_around_each_run(decorator, calls):
    @decorator
    def double(x: int) -> int:
        calls.append("run")
        return x * 2

    assert double.fn(2) == 4
    assert calls == ["close", "run", "close"]


def test_closes_old_connections_when_the_run_fails(calls):
    @task
    def broken():
        raise ValueError("broken")

    with pytest.raises(ValueError, match="broken"):
        broken.fn()
    assert calls == ["close", "close"]


def test_can_be_turned_off(calls):
    @task
    def noop():
        calls.append("run")

    with override_settings(PREFECT_DJANGO={"CLOSE_OLD_CONNECTIONS": False}):
        noop.fn()
    assert calls == ["run"]


def test_leaves_async_and_generator_functions_alone():
    async def fetch(): ...

    def pages():
        yield 1

    assert db.with_fresh_connections(fetch) is fetch
    assert db.with_fresh_connections(pages) is pages


def test_keeps_the_function_for_prefect(prefect_api):
    from prefect.runtime import task_run

    @task(task_run_name="double {x}")
    def double(x: int) -> str:
        return f"{task_run.name} = {x * 2}"

    @flow(deploy=False)
    def run(x: int) -> str:
        return double(x)

    # Prefect reads the name and parameters through the wrapper.
    assert (double.name, run.name) == ("double", "run")
    assert list(run.parameters.properties) == ["x"]
    assert run(x=3) == "double 3 = 6"


def test_resolves_string_annotations_in_the_function_s_module(prefect_api):
    from tests.annotated import day_after

    # Prefect validates the parameters against their annotations, which it
    # would otherwise look up in the wrapper's module and not find.
    assert day_after(day="2026-12-09") == datetime.date(2026, 12, 10)


@pytest.mark.django_db(transaction=True)
class TestCloseOldConnections:
    def test_closes_unusable_or_obsolete_connections(self):
        connection.ensure_connection()
        with mock.patch.object(connection, "close_if_unusable_or_obsolete") as close:
            db.close_old_connections()
        close.assert_called_once()

    def test_leaves_a_connection_in_a_transaction(self):
        with (
            transaction.atomic(),
            mock.patch.object(connection, "close_if_unusable_or_obsolete") as close,
        ):
            db.close_old_connections()
        close.assert_not_called()
