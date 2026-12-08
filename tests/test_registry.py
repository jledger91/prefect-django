import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import CommandError, call_command
from django.test import override_settings
from prefect import get_client
from prefect.flows import load_flow_from_entrypoint


def test_autodiscover_finds_flows_defined_in_flows_modules(registry):
    registry.autodiscover()

    assert {e.flow.name: e.entrypoint for e in registry} == {
        "plain": "tests.demo.flows.plain",
        # Under the name it is defined with, not the alias `hourly`.
        "demo-hourly": "tests.demo.flows._hourly_impl",
    }
    # A plain Prefect flow, and one made with deploy=False.
    assert "imported-flow" not in registry
    assert "disabled" not in registry


@override_settings(INSTALLED_APPS=["prefect_django", "tests.demo_package"])
def test_autodiscover_finds_flows_in_a_flows_package(registry):
    registry.autodiscover()

    assert {
        e.flow.name: e.entrypoint for e in registry if e.app == "tests.demo_package"
    } == {
        # Re-exported from the package's __init__, but registered where defined.
        "nightly": "tests.demo_package.flows.nightly.nightly",
        "weekly": "tests.demo_package.flows.reports.weekly.weekly",
    }
    # Importing another app's flow doesn't move it.
    plain = next(e for e in registry if e.flow.name == "plain")
    assert (plain.entrypoint, plain.app) == ("tests.demo.flows.plain", "tests.demo")

    nightly = next(e for e in registry if e.flow.name == "nightly")
    assert nightly.options == {"cron": "0 0 * * *"}
    assert (
        load_flow_from_entrypoint("tests.demo_package.flows.nightly.nightly").name
        == "nightly"
    )


def test_flows_defined_in_a_function_are_not_registered(registry):
    from prefect_django import flow

    @flow(name="local")
    def local():
        pass

    assert "local" not in registry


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


def test_deploy_flows_command_deploys(prefect_api, capsys):
    call_command("deploy_flows", "--work-pool", "auto-pool")
    with get_client(sync_client=True) as client:
        deployment = client.read_deployment_by_name("plain/plain")
    assert deployment.work_pool_name == "auto-pool"
    assert "Deployed plain:" in capsys.readouterr().out


@override_settings(PREFECT_DJANGO={"WORK_POOLS": {"tests.demo": "auto-pool"}})
def test_deploy_flows_command_uses_app_work_pools(prefect_api):
    call_command("deploy_flows")
    with get_client(sync_client=True) as client:
        deployment = client.read_deployment_by_name("plain/plain")
    assert deployment.work_pool_name == "auto-pool"


@override_settings(PREFECT_DJANGO={})
def test_deploy_flows_command_requires_a_work_pool():
    with pytest.raises(CommandError, match="No work pool"):
        call_command("deploy_flows")


@override_settings(PREFECT_DJANGO={"WORK_POOLS": {"tests.demo": "a", "nope": "b"}})
def test_work_pools_for_apps_not_installed_are_refused():
    from prefect_django.conf import get_settings

    with pytest.raises(ImproperlyConfigured, match="nope"):
        get_settings()


@override_settings(PREFECT_DJANGO={"BOGUS": 1})
def test_unknown_settings_are_refused():
    from prefect_django.conf import get_settings

    with pytest.raises(ImproperlyConfigured, match="BOGUS"):
        get_settings()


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
        "WORK_POOL": "auto-pool",
        "DEPLOYMENT_DEFAULTS": {"crom": "* * * * *"},
    }
)
def test_deploy_flows_command_refuses_unknown_deployment_options():
    with pytest.raises(CommandError, match="crom"):
        call_command("deploy_flows")
