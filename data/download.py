"""Download the exact 14 RIPE NCC archives used by both Spark runs."""

import json
from hashlib import sha256
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "workloads/results/dataset-feasibility/rpki.json"
CACHE = ROOT / ".cache/phase13"


def download():
    CACHE.mkdir(exist_ok=True, parents=True)
    for archive in json.loads(SOURCE.read_text())["artifacts"]:
        target = CACHE / archive["file"]
        if not target.exists():
            with urlopen(archive["url"], timeout=90) as response:
                data = response.read(archive["artifact_bytes"] + 1)
            if sha256(data).hexdigest() != archive["sha256"]:
                raise ValueError(f"Download mismatch for {target.name}")
            target.write_bytes(data)
        if sha256(target.read_bytes()).hexdigest() != archive["sha256"]:
            raise ValueError(f"Check cached file {target.name}")
    print("Verified 14 RIPE NCC archives")


if __name__ == "__main__":
    download()
