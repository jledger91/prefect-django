"""
A registry of the Prefect flows in a Django project's installed apps.

`autodiscover()` imports `<app>.flows` for every installed app and registers
each flow defined there. `deploy()` registers a deployment for each one with
the Prefect API, using a module entrypoint (`myapp.flows.my_flow`), so workers
run the flows from the project code they already have installed: nothing is
built or pushed.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from importlib import import_module
from typing import TYPE_CHECKING, Any
from uuid import UUID

if TYPE_CHECKING:
    from prefect import Flow

logger = logging.getLogger(__name__)

# The attribute `prefect_django.flow(deploy=...)` stores a flow's deployment options under.
OPTIONS_ATTR = "__prefect_django_deployment__"


@dataclass(frozen=True)
class RegisteredFlow:
    flow: Flow
    # The module path a worker imports the flow from, e.g. "myapp.flows.sync".
    entrypoint: str
    options: dict[str, Any] = field(default_factory=dict)
    # The installed app the flow was found in (its AppConfig.name), if any.
    app: str | None = None


class FlowRegistry:
    def __init__(self) -> None:
        self._flows: dict[str, RegisteredFlow] = {}
        self._discovered: set[str] = set()

    def __iter__(self) -> Iterator[RegisteredFlow]:
        return iter(self._flows.values())

    def __len__(self) -> int:
        return len(self._flows)

    def __contains__(self, flow_name: object) -> bool:
        return flow_name in self._flows

    def register(
        self, flow: Flow, entrypoint: str, *, app: str | None = None, **options: Any
    ) -> RegisteredFlow:
        """
        Register `flow`, importable from the module path `entrypoint`, from
        the installed app named `app`. Options given here override those set
        with `flow(deploy=...)`.
        """
        existing = self._flows.get(flow.name)
        if existing and existing.flow is flow and not options:
            # The same flow bound to a second name: keep the first.
            return existing

        options = {**getattr(flow, OPTIONS_ATTR, {}), **options}
        options.pop("enabled", None)
        if existing and existing.entrypoint != entrypoint:
            raise ValueError(
                f"Two flows are named {flow.name!r}: {existing.entrypoint} and "
                f"{entrypoint}. Give one of them another name with "
                "@flow(name=...)."
            )

        entry = RegisteredFlow(
            flow=flow, entrypoint=entrypoint, options=options, app=app
        )
        self._flows[flow.name] = entry
        return entry

    def unregister(self, flow_name: str) -> None:
        self._flows.pop(flow_name, None)

    def clear(self) -> None:
        self._flows.clear()
        self._discovered.clear()

    def autodiscover(self, module_name: str = "flows") -> None:
        """
        Import `<app>.<module_name>` for every installed app and register the
        flows defined in it. Flows a module only imports from elsewhere are
        skipped, as are those made with `flow(deploy=False)`.
        """
        from django.apps import apps
        from django.utils.module_loading import module_has_submodule

        for app_config in apps.get_app_configs():
            path = f"{app_config.name}.{module_name}"
            if path in self._discovered:
                continue
            if not module_has_submodule(app_config.module, module_name):
                continue
            self.register_module(import_module(path), app=app_config.name)
            self._discovered.add(path)

    def register_module(self, module: Any, app: str | None = None) -> None:
        """
        Register the flows defined at the top level of `module`, from the
        installed app named `app`.
        """
        from prefect import Flow

        for attr, value in vars(module).items():
            if not isinstance(value, Flow):
                continue
            if getattr(value.fn, "__module__", None) != module.__name__:
                continue
            if not getattr(value, OPTIONS_ATTR, {}).get("enabled", True):
                continue
            self.register(value, f"{module.__name__}.{attr}", app=app)

    def deploy(
        self,
        *,
        work_pool_name: str | None = None,
        work_pools: dict[str, str] | None = None,
        defaults: dict[str, Any] | None = None,
    ) -> dict[str, UUID]:
        """
        Create or update a deployment for each registered flow. Returns the
        deployment IDs by flow name.

        `defaults` are `Flow.to_deployment()` keyword arguments for every
        flow; a flow's own options override them. A deployment is named
        after its flow unless the options say otherwise.

        A flow's work pool is the first of: its own `work_pool_name`, its
        app's entry in `work_pools` (keyed by AppConfig.name), the one in
        `defaults`, then `work_pool_name`.
        """
        from prefect.deployments.runner import EntrypointType

        ids: dict[str, UUID] = {}
        for entry in self:
            options = {"name": entry.flow.name, **(defaults or {}), **entry.options}
            options["work_pool_name"] = (
                entry.options.get("work_pool_name")
                or (work_pools or {}).get(entry.app)
                or options.get("work_pool_name")
                or work_pool_name
            )
            if not options["work_pool_name"]:
                raise ValueError(
                    f"No work pool for flow {entry.flow.name!r}: set "
                    'PREFECT_DJANGO["WORK_POOL"] or ["WORK_POOLS"], or pass '
                    "work_pool_name."
                )

            # `_sync=True` keeps these calls synchronous even when Django is
            # set up inside Prefect's plugin hooks, which run in an event loop.
            runner_deployment = entry.flow.to_deployment(
                entrypoint_type=EntrypointType.MODULE_PATH, _sync=True, **options
            )
            # Prefect derives the entrypoint from the function's name; use the
            # module attribute the flow was found under instead.
            runner_deployment.entrypoint = entry.entrypoint
            ids[entry.flow.name] = runner_deployment.apply(
                work_pool_name=options["work_pool_name"], _sync=True
            )
            logger.info(
                "Deployed %s (%s) to work pool %r",
                runner_deployment.full_name,
                entry.entrypoint,
                options["work_pool_name"],
            )
        return ids


registry = FlowRegistry()
