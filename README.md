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
