# prefect-django

A [Prefect](https://docs.prefect.io/) plugin that calls `django.setup()` when
Prefect is imported, so flows can use the Django ORM without boilerplate.

Prefect runs plugin `setup_environment` hooks on `import prefect` in every
process (workers, `serve()`, flow-run subprocesses and scripts). This plugin
sets Django up in each of them.

## Usage

Install it alongside Django and Prefect 3.9+, for example with uv:

```
uv add "prefect-django @ git+https://github.com/jledger91/prefect-django@v0.1.0"
```

Then, in each process that runs flows, set:

```
PREFECT_PLUGINS_ENABLED=true
DJANGO_SETTINGS_MODULE=myproject.settings
```

It does nothing when `DJANGO_SETTINGS_MODULE` isn't set (on the Prefect
server, say), or when Django is already set up, as under `manage.py` or
pytest-django.

## Deploying flows automatically

Add the package to `INSTALLED_APPS` and it finds the flows in each installed
app's `flows.py`. With auto-deploy on, it registers a deployment for each one
with the Prefect API when Django starts:

```python
INSTALLED_APPS = [..., "prefect_django"]

PREFECT_DJANGO = {
    "AUTO_DEPLOY": True,         # default False
    "WORK_POOL": "django-pool",  # must already exist
    "WORK_POOLS": {              # by app, overriding WORK_POOL
        "billing": "billing-pool",
    },
    "FLOWS_MODULE": "flows",     # default
    "DEPLOYMENT_DEFAULTS": {},   # Flow.to_deployment() kwargs for every flow
}
```

A flow's work pool is the first of: its own `work_pool_name` (see below),
its app's entry in `WORK_POOLS`, the one in `DEPLOYMENT_DEFAULTS`, then
`WORK_POOL`. `WORK_POOLS` is keyed by the name the app has in
`INSTALLED_APPS`, and every key must be an installed app.

Deployments use a module entrypoint such as `myapp.flows.sync_users`, so
nothing is built or pushed: the workers must have the project installed and
importable, with the plugin enabled so Django is set up before the flow
module is imported. Each deployment is named after its flow (so
`sync-users/sync-users`) unless you say otherwise.

Use `prefect_django.flow` in place of Prefect's `flow` to set a flow's own
deployment options with `deploy=` (`Flow.to_deployment()` arguments):

```python
from prefect_django import flow

@flow(retries=2, deploy={"name": "hourly", "cron": "0 * * * *", "tags": ["sync"]})
def sync_users(): ...

@flow(deploy=False)  # never deployed
def one_off(): ...
```

Every other argument goes to Prefect's `flow`. A plain Prefect `@flow` is
deployed too, with the defaults alone.

Only flows defined in a `flows` module are picked up, not ones it imports
from elsewhere. Two flows with the same name are an error.

Auto-deploy runs once per process, in every process that sets Django up (web
workers, `manage.py` commands, Prefect workers), but not in flow-run
processes. A bad option, such as no work pool or a misspelled argument,
raises `ImproperlyConfigured`; any other failure, such as the Prefect API
being down, is logged and Django starts anyway.

To deploy as a release step instead, leave `AUTO_DEPLOY` off and run:

```
python manage.py deploy_flows [--work-pool NAME] [--list]
```
