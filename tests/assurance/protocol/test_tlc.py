"""The TLC runner: result parsing and the pinned jar (no Java, no network)."""

from __future__ import annotations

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


def test_output_without_a_result_is_an_error() -> None:
    with pytest.raises(tlc.TlcError, match="without a result"):
        tlc.parse("Error: Parsing or semantic analysis failed.\n")


def test_a_jar_with_the_wrong_checksum_is_removed_and_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(tlc.CACHE_ENV, str(tmp_path))
    jar = tmp_path / f"tla2tools-{tlc.VERSION}.jar"
    jar.write_bytes(b"not the release")
    with pytest.raises(tlc.TlcError, match="checksum mismatch"):
        tlc.jar()
    assert not jar.exists()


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
