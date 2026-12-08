SECRET_KEY = "test"
INSTALLED_APPS = ["prefect_django", "tests.demo"]
DATABASES = {"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}
USE_TZ = True
PREFECT_DJANGO = {"WORK_POOL": "test-pool"}
