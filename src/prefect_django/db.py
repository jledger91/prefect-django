"""
Database connection housekeeping for flows and tasks.

Django closes stale or broken connections around each request, and Celery's
Django integration does the same around each task. Nothing does it for
Prefect flows and tasks, which run on threads the task runner reuses. So a
connection the database has since dropped (a restart, an idle timeout) would
be reused and fail, and so would every retry on that thread. The `flow` and
`task` decorators run `close_old_connections` before and after each run,
unless `PREFECT_DJANGO["CLOSE_OLD_CONNECTIONS"]` is off.
"""

import functools
import inspect
from collections.abc import Callable

from django.db import connections

from prefect_django.conf import get_settings


def close_old_connections() -> None:
    """
    Closes this thread's database connections that are unusable or have
    outlived `CONN_MAX_AGE`, as Django does around each request.

    Unlike Django's version, it leaves alone a connection that is inside a
    transaction: whoever opened the transaction (a test, or code that calls
    a task directly inside `atomic()`) is still using it, and closing it
    would only mark the transaction for rollback.
    """
    for connection in connections.all(initialized_only=True):
        if not connection.in_atomic_block:
            connection.close_if_unusable_or_obsolete()


def with_fresh_connections[F: Callable](fn: F) -> F:
    """
    Wraps `fn` so `close_old_connections` runs before and after it.

    Async and generator functions are returned as they are: Django's ORM
    can't be used synchronously from the former, and the latter run after
    the call returns.
    """
    if (
        inspect.iscoroutinefunction(fn)
        or inspect.isgeneratorfunction(fn)
        or inspect.isasyncgenfunction(fn)
    ):
        return fn

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        # Read on each run, so settings overridden in tests apply.
        if not get_settings().close_old_connections:
            return fn(*args, **kwargs)

        close_old_connections()
        try:
            return fn(*args, **kwargs)
        finally:
            close_old_connections()

    # Prefect resolves string annotations (as `from __future__ import
    # annotations` makes them) in the function's module, which for the
    # wrapper would be this one. So it gets them already resolved, unless
    # they can't be yet (names imported only for type checking, say).
    try:
        wrapper.__signature__ = inspect.signature(fn, eval_str=True)  # type: ignore[attr-defined]
    except (NameError, TypeError):
        pass

    return wrapper  # type: ignore[return-value]


__all__ = ["close_old_connections", "with_fresh_connections"]
