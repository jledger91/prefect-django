from prefect_django import flow

from tests.demo.flows import plain  # noqa: F401  (another app's flow: skipped)

from .shared import double


@flow(deploy={"cron": "0 0 * * *"})
def nightly():
    return double(1)
