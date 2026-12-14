"""Loaded only from the local Airflow UI's PYTHONPATH."""

import os
import sys

if (
    sys.platform == "darwin"
    and os.getenv("AIRFLOW__CORE__TASK_RUNNER") == "local_runner.LocalTaskRunner"
):
    # Use setproctitle's Python fallback. Its native extension calls CoreFoundation
    # in forked Gunicorn workers, which can crash before the first HTTP request.
    sys.modules["setproctitle._setproctitle"] = None
