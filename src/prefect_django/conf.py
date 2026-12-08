"""
The `PREFECT_DJANGO` setting, a dict:

    PREFECT_DJANGO = {
        # Deploy every discovered flow when Django starts up.
        "AUTO_DEPLOY": False,
        # The module each installed app's flows live in.
        "FLOWS_MODULE": "flows",
        # The work pool deployments go to, unless a flow or its app names one.
        "WORK_POOL": None,
        # Work pools by installed app (its AppConfig.name), e.g.
        # {"billing": "billing-pool"}. A flow's own work pool wins.
        "WORK_POOLS": {},
        # Flow.to_deployment() keyword arguments for every flow.
        "DEPLOYMENT_DEFAULTS": {},
    }
"""

from dataclasses import dataclass, field
from typing import Any

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured

DEFAULTS: dict[str, Any] = {
    "AUTO_DEPLOY": False,
    "FLOWS_MODULE": "flows",
    "WORK_POOL": None,
    "WORK_POOLS": {},
    "DEPLOYMENT_DEFAULTS": {},
}


@dataclass(frozen=True)
class Settings:
    auto_deploy: bool = False
    flows_module: str = "flows"
    work_pool: str | None = None
    work_pools: dict[str, str] = field(default_factory=dict)
    deployment_defaults: dict[str, Any] = field(default_factory=dict)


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
        auto_deploy=bool(values["AUTO_DEPLOY"]),
        flows_module=values["FLOWS_MODULE"],
        work_pool=values["WORK_POOL"],
        work_pools=dict(values["WORK_POOLS"]),
        deployment_defaults=dict(values["DEPLOYMENT_DEFAULTS"]),
    )
