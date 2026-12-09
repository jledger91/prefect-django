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

## Deploying flows

Add the package to `INSTALLED_APPS` and the `deploy_flows` management command
finds the flows in each installed app's `flows` module and registers a deployment
for each one with the Prefect API:

```
python manage.py deploy_flows [--work-pool NAME] [--list]
```

Run it as a release step, or whenever your flows change. It reads its
options from settings:

```python
INSTALLED_APPS = [..., "prefect_django"]

PREFECT_DJANGO = {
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
`--work-pool` or `WORK_POOL`. `WORK_POOLS` is keyed by the name the app has in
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

Every other argument goes to Prefect's `flow`.

Like Celery's `@shared_task`, `prefect_django.flow` registers each flow as
it is defined, under the module path it is defined at, and `deploy_flows`
imports each installed app's `flows` module so that its flows are defined.
Plain Prefect flows, flows made with `deploy=False` and flows defined inside
a function aren't deployed. Two flows with the same name are an error.

`flows` can also be a package, to give each flow a file of its own. As with a
Celery `tasks` package, its `__init__.py` must import the modules the flows
are defined in:

```python
# myapp/flows/__init__.py
from myapp.flows.sync_users import sync_users
from myapp.flows.reports import weekly_report
```

`python manage.py deploy_flows --list` shows what was found.

## Database connections

Django closes stale or broken database connections around each request,
and Celery's Django integration does the same around each task. Prefect
doesn't, and its task runners reuse threads, so a connection the database
has since dropped (a restart, an idle timeout) would be reused and fail,
along with every retry on that thread.

`prefect_django.flow` and `prefect_django.task` close them before and after
each run. Use `task` in place of Prefect's:

```python
from prefect_django import flow, task

@task(retries=2)
def save_users(users): ...
```

A connection inside a transaction is left alone, so a task called within
`atomic()` keeps it. Async and generator functions aren't wrapped.

pytest-django blocks database access in tests without its `django_db` mark,
and the check trips that block on a connection an earlier test left open.
Turn it off in test settings, as Django's test client does:

```python
PREFECT_DJANGO = {..., "CLOSE_OLD_CONNECTIONS": False}
```
