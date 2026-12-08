from collections.abc import Callable
from typing import TYPE_CHECKING, Any, overload

import prefect

from prefect_django.registry import OPTIONS_ATTR, registry

if TYPE_CHECKING:
    from prefect import Flow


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

    `flow_kwargs` go to `prefect.flow`. `deploy` takes `Flow.to_deployment()`
    keyword arguments, which override `PREFECT_DJANGO["DEPLOYMENT_DEFAULTS"]`;
    `True` (the default) deploys with the defaults alone.
    """
    if fn is None:
        return lambda fn: flow(fn, deploy=deploy, **flow_kwargs)

    result: Flow[..., Any] = prefect.flow(fn, **flow_kwargs)
    options = deploy if isinstance(deploy, dict) else {}
    setattr(result, OPTIONS_ATTR, {"enabled": deploy is not False, **options})
    if deploy is not False and "<locals>" not in fn.__qualname__:
        registry.register(result, f"{fn.__module__}.{fn.__qualname__}")
    return result


__all__ = ["flow"]
