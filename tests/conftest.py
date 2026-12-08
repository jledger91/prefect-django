import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="session")
def prefect_api():
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate

    with prefect_test_harness():
        with get_client(sync_client=True) as client:
            for name in ("pool-a", "pool-b", "auto-pool"):
                client.create_work_pool(WorkPoolCreate(name=name, type="process"))
        yield


@pytest.fixture(autouse=True)
def registry():
    """
    The global registry, holding the demo app's flows. Flows register
    themselves only when their module is first imported, so each test's
    changes are undone rather than the registry being emptied.
    """
    import sys

    import tests.demo.flows  # noqa: F401
    from prefect_django.registry import registry

    flows = dict(registry._flows)
    modules = set(sys.modules)
    yield registry

    registry._flows.clear()
    registry._flows.update(flows)
    # So modules first imported by a test register their flows again later.
    for name in set(sys.modules) - modules:
        if name.startswith("tests."):
            del sys.modules[name]
