"""Start ConfigStream's local demo and optionally run one recorded workflow.

The cluster is deliberately kept behind the existing Make targets. This file is
only a repeatable entry point for a presentation rehearsal, so the same commands
remain visible in the terminal and in the Airflow graph.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_URL = "http://127.0.0.1:13000/operations/?flow=rpki"
ROUTER_URL = "http://127.0.0.1:13000/operations/?flow=router"


def make(*targets: str, env: dict[str, str] | None = None) -> None:
    """Run Make from the repository root and preserve its live output."""

    command = ["make", *targets]
    print("$ " + " ".join(command), flush=True)
    environment = os.environ.copy()
    if env:
        environment.update(env)
    subprocess.run(command, cwd=ROOT, env=environment, check=True)


def open_url(url: str) -> None:
    """Open a URL when the host provides a desktop opener."""

    opener = shutil.which("open") or shutil.which("xdg-open")
    if opener is None:
        print(f"Open this URL in a browser: {url}")
        return
    subprocess.Popen([opener, url], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def start_dashboard(url: str, *, open_browser: bool) -> None:
    make("up")
    print(f"Dashboard: {url}")
    print("Airflow:   http://127.0.0.1:18080")
    print("Grafana:   http://127.0.0.1:13001/d/configstream")
    if open_browser:
        open_url(url)


def run_rpki(args: argparse.Namespace) -> None:
    start_dashboard(DASHBOARD_URL, open_browser=args.open_browser)
    make(
        "rpki-demo",
        f"RPKI_LIMIT={args.limit}",
        f"RPKI_LOSE_EXECUTOR={'true' if args.replace_executor else 'false'}",
    )
    print("\nChecking the three layers and the published mart")
    make("rpki-layers")
    make("rpki-show")
    print(f"Reopen the RPKI flow if needed: {DASHBOARD_URL}")


def run_router(args: argparse.Namespace) -> None:
    start_dashboard(ROUTER_URL, open_browser=args.open_browser)
    make("lakehouse-demo", f"DEMO_COPIES={args.copies}")
    print(f"Reopen the router recovery flow if needed: {ROUTER_URL}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Start the one-node ConfigStream demo and run a presentation workflow"
    )
    parser.add_argument(
        "action",
        nargs="?",
        choices=("up", "rpki", "router", "competency", "status", "down"),
        default="up",
        help="up starts services; rpki/router run workflows; competency runs Spark coverage",
    )
    parser.add_argument("--limit", type=int, choices=(500, 1000, 2000), default=1000)
    parser.add_argument("--copies", type=int, choices=(100, 500, 1000), default=100)
    parser.add_argument(
        "--replace-executor",
        action="store_true",
        help="inject the RPKI executor interruption and show replacement recovery",
    )
    parser.add_argument(
        "--no-open",
        dest="open_browser",
        action="store_false",
        help="start the services without opening a browser window",
    )
    parser.set_defaults(open_browser=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.action == "up":
        start_dashboard(DASHBOARD_URL, open_browser=args.open_browser)
    elif args.action == "rpki":
        run_rpki(args)
    elif args.action == "router":
        run_router(args)
    elif args.action == "competency":
        make("spark-competency")
    else:
        make(args.action)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
