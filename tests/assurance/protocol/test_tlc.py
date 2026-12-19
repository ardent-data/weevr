"""The TLC runner: result parsing and the pinned jar (no Java, no network)."""

from __future__ import annotations

import hashlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from assurance.protocol import tlc

CLEAN = """TLC2 Version 2.19 of 08 August 2024
Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
9,118 states generated, 4,331 distinct states found, 0 states left on queue.
"""
VIOLATED = """Error: Invariant NoDuplicate is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
918 states generated, 608 distinct states found, 240 states left on queue.
"""


def test_a_clean_check_reports_its_states() -> None:
    result = tlc.parse(CLEAN)
    assert (result.outcome, result.invariant, result.distinct_states) == ("clean", None, 4331)


def test_a_violation_names_its_invariant() -> None:
    result = tlc.parse(VIOLATED)
    assert (result.outcome, result.invariant, result.distinct_states) == (
        "violated",
        "NoDuplicate",
        608,
    )


def test_output_without_a_result_is_an_error_with_the_exit_code() -> None:
    with pytest.raises(tlc.TlcError, match=r"without a result \(exit 150\)"):
        tlc.parse("Error: Parsing or semantic analysis failed.\n", 150)


class _Download:
    """A stand-in for the release download, serving ``body``."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    def __call__(self, *args: object, **kwargs: object) -> _Download:
        return self

    def __enter__(self) -> _Download:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def read(self) -> bytes:
        return self.body


def test_a_cached_jar_with_the_wrong_checksum_is_replaced_by_a_verified_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(tlc.CACHE_ENV, str(tmp_path))
    body = b"the release"
    monkeypatch.setattr(tlc, "SHA256", hashlib.sha256(body).hexdigest())
    monkeypatch.setattr(tlc.urllib.request, "urlopen", _Download(body))
    (tmp_path / f"tla2tools-{tlc.VERSION}.jar").write_bytes(b"corrupt")
    assert tlc.jar().read_bytes() == body


def test_a_download_with_the_wrong_checksum_is_refused_and_not_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(tlc.CACHE_ENV, str(tmp_path))
    monkeypatch.setattr(tlc.urllib.request, "urlopen", _Download(b"not the release"))
    with pytest.raises(tlc.TlcError, match="checksum mismatch"):
        tlc.jar()
    assert list(tmp_path.iterdir()) == []


def test_workers_downloading_together_each_get_the_verified_jar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(tlc.CACHE_ENV, str(tmp_path))
    body = b"the release" * 10_000
    monkeypatch.setattr(tlc, "SHA256", hashlib.sha256(body).hexdigest())
    monkeypatch.setattr(tlc.urllib.request, "urlopen", _Download(body))
    with ThreadPoolExecutor(max_workers=8) as pool:
        jars = list(pool.map(lambda _: tlc.jar(), range(16)))
    assert {jar.read_bytes() for jar in jars} == {body}
    assert [p.name for p in tmp_path.iterdir()] == [f"tla2tools-{tlc.VERSION}.jar"]


def test_a_failed_download_says_what_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(tlc.CACHE_ENV, str(tmp_path))

    def offline(*args: object, **kwargs: object) -> object:
        raise OSError("network unreachable")

    monkeypatch.setattr(tlc.urllib.request, "urlopen", offline)
    with pytest.raises(tlc.TlcError, match="can't download TLC"):
        tlc.jar()


def test_no_java_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tlc.shutil, "which", lambda name: None)
    with pytest.raises(tlc.TlcError, match="needs Java"):
        tlc.java()
