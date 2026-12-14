"""Cancel the local RIS experiment if the guest runs out of resources."""

import subprocess
import threading

from experiments.benchmarks.resources import directory_bytes


def guest_resources():
    disk = (
        subprocess.run(
            ["limactl", "shell", "k", "--", "df", "-B1", "/"],
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        .stdout.splitlines()[-1]
        .split()
    )
    memory = (
        subprocess.run(
            ["limactl", "shell", "k", "--", "free", "-b"],
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        .stdout.splitlines()[1]
        .split()
    )
    return {"guest_free_disk_bytes": int(disk[3]), "guest_available_memory_bytes": int(memory[-1])}


class GuestGuard:
    def __init__(self, session, output=None):
        self.session = session
        self.samples = []
        self.failure = None
        self.stop = threading.Event()
        self.initial = guest_resources()
        self.output = output
        self.initial_host_bytes = directory_bytes(output) if output is not None else 0
        self.thread = threading.Thread(target=self.sample, daemon=True)

    def sample(self):
        while not self.stop.is_set():
            try:
                value = guest_resources()
                host_growth = (
                    max(0, directory_bytes(self.output) - self.initial_host_bytes)
                    if self.output is not None
                    else 0
                )
                self.samples.append(value)
                if (
                    value["guest_free_disk_bytes"] < 20 * 1024**3
                    or host_growth
                    + max(0, self.initial["guest_free_disk_bytes"] - value["guest_free_disk_bytes"])
                    > 15 * 1024**3
                    or (
                        self.output is not None
                        and directory_bytes(self.output.parent) > 50 * 1024**3
                    )
                    or value["guest_available_memory_bytes"] < 512 * 1024**2
                ):
                    raise RuntimeError("Guest resource guard exceeded")
            except (OSError, ValueError, subprocess.SubprocessError, RuntimeError) as error:
                self.failure = type(error).__name__
                self.session.sparkContext.cancelAllJobs()
                return
            self.stop.wait(10)

    def check(self):
        if self.failure:
            raise RuntimeError("Guest resource sampling/limit failed")
