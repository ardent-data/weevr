"""Run the TLA+ model checker (TLC) from a pinned, checksum-verified release.

The jar is ``tla2tools.jar`` from https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4 (the
release publishes no checksum; the sha256 below was computed from that download and matches an
earlier independent download of the same file). It is fetched once into a cache directory
(``WEEVR_TLC_CACHE``, default ``~/.cache/weevr/tlc``) and checked before every use: a jar whose
sha256 differs is deleted and refused, never run. CI caches the directory with a key on this
file, so a version or checksum change here is a new cache entry.

Running needs Java on ``PATH``. A missing Java, or no network with nothing cached, is an error
that says what is missing; a check never skips for it.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path

VERSION = "1.7.4"
URL = f"https://github.com/tlaplus/tlaplus/releases/download/v{VERSION}/tla2tools.jar"
SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
CACHE_ENV = "WEEVR_TLC_CACHE"
DOWNLOAD_TIMEOUT = 60
CHECK_TIMEOUT = 600  # seconds for one scenario; the whole sweep takes well under a minute

_VIOLATED = re.compile(r"^Error: Invariant (\w+) is violated\.", re.M)
_DISTINCT = re.compile(r"(\d[\d,]*) distinct states found")
_CLEAN = "Model checking completed. No error has been found."


class TlcError(Exception):
    """TLC can't run: no Java, no jar, a checksum mismatch, or TLC itself failed."""


@dataclass(frozen=True)
class Result:
    """How a model check ended.

    ``outcome`` is ``clean`` (no invariant violated within the bounds) or ``violated``;
    ``invariant`` names the violated one; ``output`` is TLC's full output, trace included.
    """

    outcome: str
    invariant: str | None
    distinct_states: int | None
    output: str


def cache_dir() -> Path:
    """Where the jar is kept between runs."""
    configured = os.environ.get(CACHE_ENV)
    return Path(configured) if configured else Path.home() / ".cache" / "weevr" / "tlc"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _verified(path: Path) -> bool:
    """``path`` holds the pinned jar (a missing file, even one removed meanwhile, doesn't)."""
    try:
        return _sha256(path) == SHA256
    except FileNotFoundError:
        return False


def jar() -> Path:
    """The verified jar, downloading it first when the cache doesn't hold a valid one.

    Each caller downloads into a file of its own and checks it before an atomic replace, so
    test workers starting together on a cold cache never see each other's partial files.
    """
    path = cache_dir() / f"tla2tools-{VERSION}.jar"
    if _verified(path):
        return path
    # Not cached, or corrupt: a verified download replaces it atomically (a corrupt entry is
    # never run, and never deleted under another caller).
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(dir=path.parent, suffix=".partial")
    partial = Path(name)
    try:
        with os.fdopen(handle, "wb") as out:
            try:
                with urllib.request.urlopen(URL, timeout=DOWNLOAD_TIMEOUT) as response:
                    out.write(response.read())
            except OSError as error:
                raise TlcError(f"can't download TLC {VERSION} from {URL}: {error}") from error
        digest = _sha256(partial)
        if digest != SHA256:
            raise TlcError(f"TLC jar checksum mismatch: got {digest}, pinned {SHA256}; not used")
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)
    return path


def java() -> str:
    """The Java executable TLC runs on."""
    found = shutil.which("java")
    if found is None:
        raise TlcError("TLC needs Java on PATH (the Spark tests' Java 17 will do)")
    return found


def parse(output: str, returncode: int = 0) -> Result:
    """Read TLC's output: clean, a violated invariant, or an error."""
    distinct = _DISTINCT.findall(output)
    states = int(distinct[-1].replace(",", "")) if distinct else None
    violated = _VIOLATED.search(output)
    if violated:
        return Result("violated", violated.group(1), states, output)
    if _CLEAN in output:
        return Result("clean", None, states, output)
    raise TlcError(f"TLC ended without a result (exit {returncode}):\n{output[-4000:]}")


def check(spec: Path, config: str, *, workers: int = 2) -> Result:
    """Run TLC on ``spec`` with the config text ``config`` and return how it ended.

    TLC reads the config by name beside the spec, so both are written to a working
    directory of their own.
    """
    with tempfile.TemporaryDirectory() as work:
        here = Path(work)
        shutil.copy(spec, here / spec.name)
        (here / f"{spec.stem}.cfg").write_text(config)
        command = [
            java(),
            "-XX:+UseParallelGC",
            "-cp",
            str(jar()),
            "tlc2.TLC",
            "-workers",
            str(workers),
            "-metadir",
            str(here / "states"),
            "-config",
            f"{spec.stem}.cfg",
            spec.name,
        ]
        try:
            done = subprocess.run(
                command, capture_output=True, text=True, cwd=here, timeout=CHECK_TIMEOUT
            )
        except subprocess.TimeoutExpired as error:
            raise TlcError(f"TLC didn't finish within {CHECK_TIMEOUT} s") from error
    return parse(done.stdout + done.stderr, done.returncode)
