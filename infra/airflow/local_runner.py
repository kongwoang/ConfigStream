"""Start Airflow 2.10 tasks in a fresh interpreter for the local demo."""

from airflow.task.task_runner.standard_task_runner import StandardTaskRunner


class LocalTaskRunner(StandardTaskRunner):
    def _start_by_fork(self):
        # On macOS, setproctitle can hang in CoreFoundation after a fork.
        return self._start_by_exec()
