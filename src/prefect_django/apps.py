import logging
import os

from django.apps import AppConfig
from django.core.exceptions import ImproperlyConfigured

logger = logging.getLogger(__name__)

_deployed = False


class PrefectDjangoConfig(AppConfig):
    name = "prefect_django"
    verbose_name = "Prefect"

    def ready(self) -> None:
        from .conf import get_settings

        conf = get_settings()
        if not conf.auto_deploy:
            return
        auto_deploy(conf)


def auto_deploy(conf) -> None:
    """
    Deploy the discovered flows, once per process. Skipped in flow-run
    processes, which set Django up only to run a flow. A bad deployment option
    (no work pool or a misspelled argument, say) raises; any other failure,
    such as the Prefect API being unreachable, is logged so it can't stop
    Django starting.
    """
    global _deployed
    if _deployed or os.environ.get("PREFECT__FLOW_RUN_ID"):
        return
    _deployed = True

    from .registry import registry

    registry.autodiscover(conf.flows_module)
    try:
        registry.deploy(
            work_pool_name=conf.work_pool,
            work_pools=conf.work_pools,
            defaults=conf.deployment_defaults,
        )
    except (ValueError, TypeError) as e:
        raise ImproperlyConfigured(f"prefect-django: {e}") from e
    except Exception:
        logger.exception("prefect-django: auto-deploying flows failed")
