"""
A Prefect plugin that calls `django.setup()` when Prefect is imported, so
flows can use the ORM without any boilerplate.

Prefect runs plugin `setup_environment` hooks on `import prefect` in every
process (workers, `serve()`, flow-run subprocesses and scripts) when
`PREFECT_PLUGINS_ENABLED=true`. This one does nothing unless
`DJANGO_SETTINGS_MODULE` is set, e.g. on the Prefect server itself.
"""

import os

from prefect.plugins import HookContext, SetupResult, register_hook

PREFECT_PLUGIN_API_REQUIRES = ">=0.1,<1"


@register_hook
def setup_environment(*, ctx: HookContext) -> SetupResult | None:
    settings_module = os.environ.get("DJANGO_SETTINGS_MODULE")
    if not settings_module:
        return None

    from django.apps import apps

    if apps.ready or apps.loading:
        return None

    import django

    django.setup()

    return SetupResult(env={}, note=f"django.setup() with {settings_module}")
