"""
The `PREFECT_DJANGO` setting, a dict:

    PREFECT_DJANGO = {
        # The module each installed app's flows live in.
        "FLOWS_MODULE": "flows",
        # The work pool deployments go to, unless a flow or its app names one.
        "WORK_POOL": None,
        # Work pools by installed app (its AppConfig.name), e.g.
        # {"billing": "billing-pool"}. A flow's own work pool wins.
        "WORK_POOLS": {},
        # Flow.to_deployment() keyword arguments for every flow.
        "DEPLOYMENT_DEFAULTS": {},
        # Close stale database connections around each flow and task run.
        # Turn it off in test settings, as Django's test client does: under
        # pytest-django, the check would trip its block on database access.
        "CLOSE_OLD_CONNECTIONS": True,
    }
"""

from dataclasses import dataclass, field
from typing import Any

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured

DEFAULTS: dict[str, Any] = {
    "FLOWS_MODULE": "flows",
    "WORK_POOL": None,
    "WORK_POOLS": {},
    "DEPLOYMENT_DEFAULTS": {},
    "CLOSE_OLD_CONNECTIONS": True,
}


@dataclass(frozen=True)
class Settings:
    flows_module: str = "flows"
    work_pool: str | None = None
    work_pools: dict[str, str] = field(default_factory=dict)
    deployment_defaults: dict[str, Any] = field(default_factory=dict)
    close_old_connections: bool = True


def get_settings() -> Settings:
    configured = getattr(settings, "PREFECT_DJANGO", {})
    if unknown := set(configured) - set(DEFAULTS):
        raise ImproperlyConfigured(
            f"Unknown PREFECT_DJANGO keys: {', '.join(sorted(unknown))}"
        )
    values = {**DEFAULTS, **configured}

    from django.apps import apps

    installed = {app_config.name for app_config in apps.get_app_configs()}
    if unknown := set(values["WORK_POOLS"]) - installed:
        raise ImproperlyConfigured(
            'PREFECT_DJANGO["WORK_POOLS"] names apps that aren\'t installed: '
            f"{', '.join(sorted(unknown))}"
        )

    return Settings(
        flows_module=values["FLOWS_MODULE"],
        work_pool=values["WORK_POOL"],
        work_pools=dict(values["WORK_POOLS"]),
        deployment_defaults=dict(values["DEPLOYMENT_DEFAULTS"]),
        close_old_connections=bool(values["CLOSE_OLD_CONNECTIONS"]),
    )
