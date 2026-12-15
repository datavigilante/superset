# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# This file is included in the final Docker image and SHOULD be overridden when
# deploying the image to prod. Settings configured here are intended for use in local
# development environments. Also note that superset_config_docker.py is imported
# as a final step as a means to override "defaults" configured here
#
import logging
import os
import sys

from celery.schedules import crontab
from flask_caching.backends.filesystemcache import FileSystemCache

logger = logging.getLogger()

os.environ["TZ"] = "America/New_York"

DATABASE_DIALECT = os.getenv("DATABASE_DIALECT")
DATABASE_USER = os.getenv("DATABASE_USER")
DATABASE_PASSWORD = os.getenv("DATABASE_PASSWORD")
DATABASE_HOST = os.getenv("DATABASE_HOST")
DATABASE_PORT = os.getenv("DATABASE_PORT")
DATABASE_DB = os.getenv("DATABASE_DB")

EXAMPLES_USER = os.getenv("EXAMPLES_USER")
EXAMPLES_PASSWORD = os.getenv("EXAMPLES_PASSWORD")
EXAMPLES_HOST = os.getenv("EXAMPLES_HOST")
EXAMPLES_PORT = os.getenv("EXAMPLES_PORT")
EXAMPLES_DB = os.getenv("EXAMPLES_DB")

# The SQLAlchemy connection string.
SQLALCHEMY_DATABASE_URI = (
    f"{DATABASE_DIALECT}://"
    f"{DATABASE_USER}:{DATABASE_PASSWORD}@"
    f"{DATABASE_HOST}:{DATABASE_PORT}/{DATABASE_DB}"
)

# Use environment variable if set, otherwise construct from components
# This MUST take precedence over any other configuration
SQLALCHEMY_EXAMPLES_URI = os.getenv(
    "SUPERSET__SQLALCHEMY_EXAMPLES_URI",
    (
        f"{DATABASE_DIALECT}://"
        f"{EXAMPLES_USER}:{EXAMPLES_PASSWORD}@"
        f"{EXAMPLES_HOST}:{EXAMPLES_PORT}/{EXAMPLES_DB}"
    ),
)

SQLALCHEMY_POOL_SIZE = 10           # Number of VIP connections per worker
SQLALCHEMY_MAX_OVERFLOW = 10        # Number of backup connections allowed when busy
SQLALCHEMY_POOL_TIMEOUT = 30        # Seconds to wait in line for a connection
SQLALCHEMY_POOL_RECYCLE = 3600      # Recycle connections after 1 hour to prevent stale drops

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = os.getenv("REDIS_PORT", "6379")
REDIS_CELERY_DB = os.getenv("REDIS_CELERY_DB", "0")
REDIS_RESULTS_DB = os.getenv("REDIS_RESULTS_DB", "1")

RESULTS_BACKEND = FileSystemCache("/app/superset_home/sqllab")

CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_",
    "CACHE_REDIS_HOST": REDIS_HOST,
    "CACHE_REDIS_PORT": REDIS_PORT,
    "CACHE_REDIS_DB": REDIS_RESULTS_DB,
}
DATA_CACHE_CONFIG = CACHE_CONFIG
THUMBNAIL_CACHE_CONFIG = CACHE_CONFIG

class CeleryConfig:
    broker_url = f"redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_CELERY_DB}"
    imports = (
        "superset.sql_lab",
        "superset.tasks.scheduler",
        "superset.tasks.thumbnails",
        "superset.tasks.cache",
    )
    result_backend = f"redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_RESULTS_DB}"
    worker_prefetch_multiplier = 1
    task_acks_late = False
    beat_schedule = {
        "reports.scheduler": {
            "task": "reports.scheduler",
            "schedule": crontab(minute="*", hour="*"),
        },
        "reports.prune_log": {
            "task": "reports.prune_log",
            "schedule": crontab(minute=10, hour=0),
        },
    }

CELERY_CONFIG = CeleryConfig

ALERT_REPORTS_NOTIFICATION_DRY_RUN = False  # Set to True to prevent actual sending of emails, useful for testing

TALISMAN_ENABLED = False
ENABLE_PROXY_FIX = True
PROXY_FIX_CONFIG = {
    "x_for": 20,
    "x_proto": 1,
    "x_host": 1,
    "x_port": 0,
    "x_prefix": 1,
}
GUNICORN_KEEPALIVE = 120

WEBDRIVER_TYPE = "chrome" 
WEBDRIVER_OPTION_ARGS = [
    "--headless",
    "--no-sandbox",             
    # "--disable-dev-shm-usage", 
    "--disable-gpu"
]
WEBDRIVER_WINDOW = {
    "dashboard": (1600, 8000),
    "slice": (3000, 1200),
    "window": (1600, 2000)
}

# WEBDRIVER_BASEURL = f"http://superset_app{os.environ.get('SUPERSET_APP_ROOT', '/')}/"  # When using docker compose baseurl should be http://superset_nginx{ENV{BASEPATH}}/  # noqa: E501
# WEBDRIVER_BASEURL = "http://superset:8089/"
WEBDRIVER_BASEURL = "http://nginx/"
# WEBDRIVER_BASEURL_USER_FRIENDLY = (
#     f"http://localhost:8888/{os.environ.get('SUPERSET_APP_ROOT', '/')}/"
# )
WEBDRIVER_BASEURL_USER_FRIENDLY = "http://ss.ntherm.com/"

SUPERSET_WEBSERVER_TIMEOUT = 180
SCREENSHOT_SELENIUM_HEADSTART = 5
SCREENSHOT_LOCATE_WAIT = 60
SCREENSHOT_LOAD_WAIT = 180
SCREENSHOT_SELENIUM_ANIMATION_WAIT = 5

SQLLAB_CTAS_NO_LIMIT = True

log_level_text = os.getenv("SUPERSET_LOG_LEVEL", "INFO")
LOG_LEVEL = getattr(logging, log_level_text.upper(), logging.INFO)

if os.getenv("CYPRESS_CONFIG") == "true":
    # When running the service as a cypress backend, we need to import the config
    # located @ tests/integration_tests/superset_test_config.py
    base_dir = os.path.dirname(__file__)
    module_folder = os.path.abspath(
        os.path.join(base_dir, "../../tests/integration_tests/")
    )
    sys.path.insert(0, module_folder)
    from superset_test_config import *  # noqa

    sys.path.pop(0)

#
# Optionally import superset_config_docker.py (which will have been included on
# the PYTHONPATH) in order to allow for local settings to be overridden
#
try:
    import superset_config_docker
    from superset_config_docker import *  # noqa: F403

    logger.info(
        "Loaded your Docker configuration at [%s]", superset_config_docker.__file__
    )
except ImportError:
    logger.info("Using default Docker config...")

# CUSTOM CODE
# Define a function to initialize plugins
def init_plugins(appbuilder):
    from superset.custom_plugins.save_query_export.save_query_export_plugin import SaveQueryExportPlugin

    # Initialize your plugin
    plugin = SaveQueryExportPlugin(appbuilder)
    plugin.init_app()
    print("CONFIG: Custom plugin initialized")

FEATURE_FLAGS = {
    "DATASET_FOLDERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ALLOW_FULL_CSV_EXPORT": True,
    "ALLOW_ADHOC_SUBQUERY": True,
    "DASHBOARD_RBAC": True,
    "ENABLE_WELCOME_PAGE": False,
    "GLOBAL_ASYNC_QUERIES": False,
    "ENABLE_TEMPLATE_PROCESSING": True, 
    "ALERT_REPORTS": True
}

SMTP_HOST = "smtp.sendgrid.net"
SMTP_PORT = 587
SMTP_STARTTLS = True
SMTP_USER = "apikey" 
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
SMTP_MAIL_FROM = "no-reply@ntherm.com"

# GLOBAL_ASYNC_QUERIES_JWT_SECRET = "CHANGE-ME-IN-PRODUCTION-GOTTA-BE-LONG-AND-SECRET"

# # 3. Tell the UI where to connect via the proxy
# GLOBAL_ASYNC_QUERIES_WEBSOCKET_URL = "wss://staging.ss.ntherm.com/ws"

# # 4. Force secure cookies because you are using an HTTPS proxy
# GLOBAL_ASYNC_QUERIES_JWT_COOKIE_SECURE = True
# GLOBAL_ASYNC_QUERIES_JWT_COOKIE_DOMAIN = "staging.ss.ntherm.com"


# SUPERSET_WEBSERVER_REDIRECT_ROOT = "/dashboard/list/"
from flask import redirect, g
from flask_appbuilder import expose, IndexView
from superset.utils.core import get_user_id
from superset.superset_typing import FlaskResponse

class SupersetIndexView(IndexView):
    @expose("/")
    def index(self) -> FlaskResponse:
        if not g.user or not get_user_id():
            return redirect("/login")
        return redirect("/dashboard/list")

FAB_INDEX_VIEW = f"{SupersetIndexView.__module__}.{SupersetIndexView.__name__}"

print("CONFIG: Superset configuration loading complete")