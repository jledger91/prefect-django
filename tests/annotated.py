"""Flows and tasks whose annotations are strings, as `from __future__` makes them."""

from __future__ import annotations

import datetime

from prefect_django import flow, task


@task
def next_day(day: datetime.date) -> datetime.date:
    return day + datetime.timedelta(days=1)


@flow(deploy=False)
def day_after(day: datetime.date) -> datetime.date:
    return next_day(day)
