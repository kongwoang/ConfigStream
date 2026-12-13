"""Fetch the matching Spark 4 / Scala 2.13 GraphFrames artifacts into a local cache."""

import hashlib
import subprocess
from pathlib import Path

CACHE = Path(".cache/graphframes")
VERSION = "0.10.0"
WHEEL = f"graphframes_py-{VERSION}-py3-none-any.whl"
ARTIFACTS = {
    WHEEL: (
        "https://files.pythonhosted.org/packages/19/53/"
        "437fc588e3336533b66404ce29b7aee0623d257e85e09d4c7637520b7850/" + WHEEL,
        "2bbfc38f80ea0d6ce5bf0fedfa5c5a324ba2f48a5bdb3001fa0a6cc71f742fd8",
    )
}
for artifact, digest in (
    ("graphframes-spark4_2.13", "bf68d960d057ab69becabbf6c81cda78f38a47b6b65ac0653699c8107d479013"),
    (
        "graphframes-graphx-spark4_2.13",
        "1b91ff17aaefb6acbd70b582ced3f92af9770ec318cd592e1b44911edd44513e",
    ),
):
    filename = f"{artifact}-{VERSION}.jar"
    ARTIFACTS[filename] = (
        f"https://repo.maven.apache.org/maven2/io/graphframes/{artifact}/{VERSION}/{filename}",
        digest,
    )


def verify(path, digest):
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise RuntimeError(f"GraphFrames checksum mismatch for {path.name}")


def setup():
    CACHE.mkdir(exist_ok=True, parents=True)
    for name, (url, digest) in ARTIFACTS.items():
        target = CACHE / name
        if not target.exists():
            temporary = target.with_suffix(".part")
            subprocess.run(
                ["curl", "-fsSL", "--max-time", "90", "--retry", "2", url, "-o", str(temporary)],
                check=True,
            )
            verify(temporary, digest)
            temporary.replace(target)
        verify(target, digest)
    # Spark extras already supply numpy. The upstream nose dependency is test-only.
    subprocess.run(
        [
            ".tools/uv/bin/uv",
            "pip",
            "install",
            "--offline",
            "--no-deps",
            "--cache-dir",
            ".cache/uv",
            "--target",
            str(CACHE / "python"),
            str(CACHE / WHEEL),
        ],
        check=True,
    )


if __name__ == "__main__":
    setup()
