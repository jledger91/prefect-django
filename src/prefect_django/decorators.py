from collections.abc import Callable
from typing import TYPE_CHECKING, Any, overload

import prefect

from prefect_django.db import with_fresh_connections
from prefect_django.registry import OPTIONS_ATTR, registry

if TYPE_CHECKING:
    from prefect import Flow, Task


@overload
def flow[**P, R](fn: Callable[P, R], /) -> "Flow[P, R]": ...


@overload
def flow[**P, R](
    *, deploy: dict[str, Any] | bool = True, **flow_kwargs: Any
) -> Callable[[Callable[P, R]], "Flow[P, R]"]: ...


def flow(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    deploy: dict[str, Any] | bool = True,
    **flow_kwargs: Any,
) -> Any:
    """
    Prefect's `@flow`, plus how the flow is deployed:

        @flow(name="sync-users", deploy={"name": "hourly", "cron": "0 * * * *"})
        def sync_users(): ...

        @flow(deploy=False)  # never deployed
        def one_off(): ...

    Like Celery's `@shared_task`, it registers the flow with
    `prefect_django.registry` as it is defined, under the module path it is
    defined at, for `deploy_flows` to deploy. Flows defined inside a
    function can't be imported by a worker, so aren't registered; nor are
    plain Prefect flows.

    Like `task`, it closes stale database connections before and after
    each run (see `prefect_django.db`).

    `flow_kwargs` go to `prefect.flow`. `deploy` takes `Flow.to_deployment()`
    keyword arguments, which override `PREFECT_DJANGO["DEPLOYMENT_DEFAULTS"]`;
    `True` (the default) deploys with the defaults alone.
    """
    if fn is None:
        return lambda fn: flow(fn, deploy=deploy, **flow_kwargs)

    result: Flow[..., Any] = prefect.flow(with_fresh_connections(fn), **flow_kwargs)
    options = deploy if isinstance(deploy, dict) else {}
    setattr(result, OPTIONS_ATTR, {"enabled": deploy is not False, **options})
    if deploy is not False and "<locals>" not in fn.__qualname__:
        registry.register(result, f"{fn.__module__}.{fn.__qualname__}")
    return result


@overload
def task[**P, R](fn: Callable[P, R], /) -> "Task[P, R]": ...


@overload
def task[**P, R](
    **task_kwargs: Any,
) -> Callable[[Callable[P, R]], "Task[P, R]"]: ...


def task(fn: Callable[..., Any] | None = None, /, **task_kwargs: Any) -> Any:
    """
    Prefect's `@task`, closing stale database connections before and after
    each run, as Celery's Django integration does around its tasks (see
    `prefect_django.db`). `task_kwargs` go to `prefect.task`.
    """
    if fn is None:
        return lambda fn: task(fn, **task_kwargs)

    return prefect.task(with_fresh_connections(fn), **task_kwargs)


__all__ = ["flow", "task"]
