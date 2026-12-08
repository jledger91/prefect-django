import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.test import override_settings
from prefect import get_client
from prefect.flows import load_flow_from_entrypoint

from prefect_django import apps as prefect_django_apps


def test_autodiscover_finds_flows_defined_in_flows_modules(registry):
    registry.autodiscover()

    assert {e.flow.name: e.entrypoint for e in registry} == {
        "plain": "tests.demo.flows.plain",
        # Under the attribute it is first found by, not its function name.
        "demo-hourly": "tests.demo.flows._hourly_impl",
    }
    assert "imported-flow" not in registry
    assert "disabled" not in registry


def test_autodiscover_records_each_flows_app(registry):
    registry.autodiscover()
    assert {e.app for e in registry} == {"tests.demo"}


def test_deployment_options_are_kept(registry):
    registry.autodiscover()
    entry = next(e for e in registry if e.flow.name == "demo-hourly")
    assert entry.options == {"name": "hourly", "cron": "0 * * * *", "tags": ["demo"]}


def test_duplicate_flow_names_are_refused(registry):
    from prefect import flow

    @flow(name="plain")
    def other():
        pass

    from tests.demo.flows import plain

    registry.register(plain, "tests.demo.flows.plain")
    with pytest.raises(ValueError, match="Two flows are named 'plain'"):
        registry.register(other, "elsewhere.plain")


def test_deploy_requires_a_work_pool(registry):
    registry.autodiscover()
    with pytest.raises(ValueError, match="No work pool"):
        registry.deploy()


def test_deploy_registers_module_entrypoint_deployments(registry, prefect_api):
    registry.autodiscover()
    ids = registry.deploy(work_pool_name="pool-a", defaults={"tags": ["base"]})

    with get_client(sync_client=True) as client:
        plain = client.read_deployment(ids["plain"])
        hourly = client.read_deployment(ids["demo-hourly"])

    assert plain.name == "plain"
    assert plain.entrypoint == "tests.demo.flows.plain"
    assert plain.work_pool_name == "pool-a"
    assert plain.tags == ["base"]

    assert hourly.name == "hourly"
    assert hourly.entrypoint == "tests.demo.flows._hourly_impl"
    assert hourly.tags == ["demo"]
    assert [s.schedule.cron for s in hourly.schedules] == ["0 * * * *"]

    # A worker can load the flow back from the entrypoint.
    assert load_flow_from_entrypoint(hourly.entrypoint).name == "demo-hourly"

    # Deploying again updates rather than duplicates.
    assert registry.deploy(work_pool_name="pool-a") == ids


def test_work_pool_comes_from_the_flow_then_its_app_then_the_fallbacks(
    registry, prefect_api
):
    from prefect import flow

    @flow(name="own-pool")
    def own_pool():
        pass

    @flow(name="no-app")
    def no_app():
        pass

    registry.autodiscover()  # plain and demo-hourly, from tests.demo
    registry.register(
        own_pool, "tests.own_pool", app="tests.demo", work_pool_name="auto-pool"
    )
    registry.register(no_app, "tests.no_app")

    ids = registry.deploy(
        work_pool_name="pool-a",
        work_pools={"tests.demo": "pool-b"},
        defaults={"work_pool_name": "auto-pool"},
    )

    with get_client(sync_client=True) as client:
        pools = {
            name: client.read_deployment(id).work_pool_name for name, id in ids.items()
        }
    assert pools == {
        "plain": "pool-b",
        "demo-hourly": "pool-b",
        "own-pool": "auto-pool",
        # No app pool, so DEPLOYMENT_DEFAULTS beats WORK_POOL.
        "no-app": "auto-pool",
    }


@pytest.fixture
def fresh_auto_deploy(monkeypatch):
    monkeypatch.setattr(prefect_django_apps, "_deployed", False)
    monkeypatch.delenv("PREFECT__FLOW_RUN_ID", raising=False)
    from prefect_django.registry import registry

    registry.clear()
    yield registry
    registry.clear()


def ready():
    from django.apps import apps

    apps.get_app_config("prefect_django").ready()


def test_startup_does_nothing_without_auto_deploy(fresh_auto_deploy):
    ready()
    assert len(fresh_auto_deploy) == 0


@override_settings(PREFECT_DJANGO={"AUTO_DEPLOY": True, "WORK_POOL": "auto-pool"})
def test_startup_auto_deploys_once(fresh_auto_deploy, prefect_api):
    ready()
    with get_client(sync_client=True) as client:
        deployment = client.read_deployment_by_name("plain/plain")
    assert deployment.work_pool_name == "auto-pool"

    fresh_auto_deploy.clear()
    ready()  # Already deployed in this process.
    assert len(fresh_auto_deploy) == 0


@override_settings(PREFECT_DJANGO={"AUTO_DEPLOY": True, "WORK_POOL": "auto-pool"})
def test_startup_skips_flow_run_processes(fresh_auto_deploy, monkeypatch):
    monkeypatch.setenv("PREFECT__FLOW_RUN_ID", "some-id")
    ready()
    assert len(fresh_auto_deploy) == 0


@override_settings(PREFECT_DJANGO={"AUTO_DEPLOY": True})
def test_startup_raises_on_missing_work_pool(fresh_auto_deploy):
    with pytest.raises(ImproperlyConfigured, match="No work pool"):
        ready()


@override_settings(PREFECT_DJANGO={"AUTO_DEPLOY": True, "WORK_POOL": "auto-pool"})
def test_startup_logs_api_failures(fresh_auto_deploy, caplog):
    from prefect.settings import PREFECT_API_URL, temporary_settings

    with temporary_settings({PREFECT_API_URL: "http://127.0.0.1:9/api"}):
        ready()  # Doesn't raise.
    assert "auto-deploying flows failed" in caplog.text


@override_settings(
    PREFECT_DJANGO={"AUTO_DEPLOY": True, "WORK_POOLS": {"tests.demo": "auto-pool"}}
)
def test_startup_uses_app_work_pools(fresh_auto_deploy, prefect_api):
    ready()
    with get_client(sync_client=True) as client:
        deployment = client.read_deployment_by_name("plain/plain")
    assert deployment.work_pool_name == "auto-pool"


@override_settings(PREFECT_DJANGO={"WORK_POOLS": {"tests.demo": "a", "nope": "b"}})
def test_work_pools_for_apps_not_installed_are_refused():
    from prefect_django.conf import get_settings

    with pytest.raises(ImproperlyConfigured, match="nope"):
        get_settings()


@override_settings(PREFECT_DJANGO={"BOGUS": 1})
def test_unknown_settings_are_refused(fresh_auto_deploy):
    with pytest.raises(ImproperlyConfigured, match="BOGUS"):
        ready()


def test_deploy_flows_command_lists(capsys):
    call_command("deploy_flows", "--list")
    out = capsys.readouterr().out
    assert "plain  tests.demo.flows.plain" in out
    assert "demo-hourly  tests.demo.flows._hourly_impl" in out


def test_flow_decorator_passes_flow_kwargs_through():
    from prefect import Flow

    from prefect_django import flow
    from prefect_django.registry import OPTIONS_ATTR

    @flow
    def bare():
        pass

    @flow(retries=3, deploy={"cron": "* * * * *"})
    def configured():
        pass

    assert isinstance(bare, Flow)
    assert getattr(bare, OPTIONS_ATTR) == {"enabled": True}
    assert configured.retries == 3
    assert getattr(configured, OPTIONS_ATTR) == {
        "enabled": True,
        "cron": "* * * * *",
    }


@override_settings(
    PREFECT_DJANGO={
        "AUTO_DEPLOY": True,
        "WORK_POOL": "auto-pool",
        "DEPLOYMENT_DEFAULTS": {"crom": "* * * * *"},
    }
)
def test_startup_raises_on_unknown_deployment_option(fresh_auto_deploy):
    with pytest.raises(ImproperlyConfigured, match="crom"):
        ready()
