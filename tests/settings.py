SECRET_KEY = "test"
INSTALLED_APPS = ["prefect_django", "tests.demo"]
DATABASES = {"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}
USE_TZ = True
PREFECT_DJANGO = {
    "WORK_POOL": "test-pool",
    # As a project's test settings would, for pytest-django.
    "CLOSE_OLD_CONNECTIONS": False,
}
