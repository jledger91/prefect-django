from django.core.management.base import BaseCommand, CommandError

from prefect_django.conf import get_settings
from prefect_django.registry import registry


class Command(BaseCommand):
    help = "Deploy the Prefect flows in every installed app's flows module."

    def add_arguments(self, parser):
        parser.add_argument(
            "--work-pool",
            help=(
                "The work pool for flows that don't name one, and whose app "
                'has none in PREFECT_DJANGO["WORK_POOLS"]. Defaults to '
                'PREFECT_DJANGO["WORK_POOL"].'
            ),
        )
        parser.add_argument(
            "--list",
            action="store_true",
            dest="list_only",
            help="List the discovered flows without deploying them.",
        )

    def handle(self, *args, work_pool=None, list_only=False, **options):
        conf = get_settings()
        registry.autodiscover(conf.flows_module)

        if not len(registry):
            self.stdout.write(
                f"No flows found in any installed app's {conf.flows_module} module."
            )
            return

        if list_only:
            for entry in registry:
                self.stdout.write(f"{entry.flow.name}  {entry.entrypoint}")
            return

        try:
            ids = registry.deploy(
                work_pool_name=work_pool or conf.work_pool,
                work_pools=conf.work_pools,
                defaults=conf.deployment_defaults,
            )
        except (ValueError, TypeError) as e:
            raise CommandError(str(e)) from e

        for flow_name, deployment_id in ids.items():
            self.stdout.write(
                self.style.SUCCESS(f"Deployed {flow_name}: {deployment_id}")
            )
