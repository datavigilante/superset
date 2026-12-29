import logging
import os

from flask import g, redirect
from flask_appbuilder import IndexView, expose
from superset.superset_typing import FlaskResponse
from superset.utils.core import get_user_id

logger = logging.getLogger(__name__)

os.environ["TZ"] = "America/New_York"

# SQLAlchemy pool tuning
SQLALCHEMY_POOL_SIZE = 10
SQLALCHEMY_MAX_OVERFLOW = 10
SQLALCHEMY_POOL_TIMEOUT = 30
SQLALCHEMY_POOL_RECYCLE = 3600

# Proxy, Talisman, and Gunicorn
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
SUPERSET_WEBSERVER_TIMEOUT = 180

# Alerts, Reports & WebDriver
ALERT_REPORTS_NOTIFICATION_DRY_RUN = False
WEBDRIVER_TYPE = "chrome"
WEBDRIVER_OPTION_ARGS = [
    "--headless",
    "--no-sandbox",
    # "--disable-dev-shm-usage",
    "--disable-gpu",
]
WEBDRIVER_WINDOW = {
    "dashboard": (1600, 8000),
    "slice": (3000, 1200),
    "window": (1600, 2000),
}
WEBDRIVER_BASEURL = "http://nginx/"
WEBDRIVER_BASEURL_USER_FRIENDLY = os.getenv(
    "WEBDRIVER_BASEURL_USER_FRIENDLY", "http://ss.ntherm.com/"
)

SCREENSHOT_SELENIUM_HEADSTART = 5
SCREENSHOT_LOCATE_WAIT = 60
SCREENSHOT_LOAD_WAIT = 180
SCREENSHOT_SELENIUM_ANIMATION_WAIT = 5

# Playwright screenshot tuning (timeout is in milliseconds)
SCREENSHOT_PLAYWRIGHT_DEFAULT_TIMEOUT = 180000
SCREENSHOT_PLAYWRIGHT_WAIT_EVENT = "domcontentloaded"

# Feature flags
FEATURE_FLAGS = {
    "DATASET_FOLDERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ALLOW_FULL_CSV_EXPORT": True,
    "ALLOW_ADHOC_SUBQUERY": True,
    "DASHBOARD_RBAC": True,
    "ENABLE_WELCOME_PAGE": False,
    "GLOBAL_ASYNC_QUERIES": False,
    "ENABLE_TEMPLATE_PROCESSING": True,
    "ALERT_REPORTS": True,
    "PLAYWRIGHT_REPORTS_AND_THUMBNAILS": True,
}

# SMTP
SMTP_HOST = "smtp.sendgrid.net"
SMTP_PORT = 587
SMTP_STARTTLS = True
SMTP_USER = "apikey"
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
SMTP_MAIL_FROM = "no-reply@ntherm.com"


# Redirect root "/" to dashboard list
class SupersetIndexView(IndexView):
    @expose("/")
    def index(self) -> FlaskResponse:
        if not g.user or not get_user_id():
            return redirect("/login")
        return redirect("/dashboard/list")


FAB_INDEX_VIEW = f"{SupersetIndexView.__module__}.{SupersetIndexView.__name__}"


# Initialize custom impact-analysis plugin without patching superset/app.py
def FLASK_APP_MUTATOR(app):
    from superset.extensions import appbuilder
    from superset.custom_plugins.save_query_export.save_query_export_plugin import (
        SaveQueryExportPlugin,
    )

    plugin = SaveQueryExportPlugin(appbuilder)
    plugin.init_app()
    logger.info("CONFIG: SaveQueryExportPlugin initialized via FLASK_APP_MUTATOR")


logger.info("CONFIG: superset_config_docker.py loaded")