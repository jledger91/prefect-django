from prefect_django import flow

from .helpers import imported_flow  # noqa: F401  (defined elsewhere: skipped)


@flow
def plain():
    return "plain"


@flow(
    name="demo-hourly",
    deploy={"name": "hourly", "cron": "0 * * * *", "tags": ["demo"]},
)
def _hourly_impl(n: int = 1):
    return n


hourly = _hourly_impl


@flow(deploy=False)
def disabled():
    pass
