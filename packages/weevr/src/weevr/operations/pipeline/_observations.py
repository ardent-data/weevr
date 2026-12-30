"""Observation registry — lazy per-step statistics collection.

Step handlers attach :class:`pyspark.sql.Observation` objects to their
output DataFrames instead of running eager fact-scale aggregations. The
observations are fulfilled as a byproduct of whatever action later
executes the plan (normally the target write), and the executor harvests
them afterward into thread telemetry. The registry also counts the rows
entering the pipeline and leaving each step, which become the
:class:`~weevr.telemetry.tree.StepRecord` row counts.
"""

from __future__ import annotations

import contextlib
import logging
import queue
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Observation

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.telemetry.tree import StepRecord

logger = logging.getLogger(__name__)

# Post-write the observations are already fulfilled, so `.get` returns
# immediately; the timeout only guards pathological callers that harvest
# before any action executed the observed plan.
_HARVEST_TIMEOUT_S = 30.0

WORKER_NAME = "weevr-obs-harvest"
"""Name of the reader's worker thread."""

_TIMEOUT_LABELS_SHOWN = 5


class ObservationTimeout(TimeoutError):
    """An observation read did not finish in time, or was skipped behind one that didn't."""


@dataclass
class _Read:
    """One queued read and its outcome; ``done`` is guarded by the worker's condition."""

    observation: Any
    done: bool = False
    value: dict[str, Any] | None = None
    error: BaseException | None = None


class _SharedWorker:
    """One daemon worker thread that reads observations, safe to share across threads.

    Submissions, the parked flag and the worker's start are guarded by one
    condition. A caller waits until its read is done, the worker parks, or its
    timeout passes; the first timeout parks the worker and wakes every waiter,
    and every read after that is refused at once. After :meth:`close` every
    read is refused too, so a closed worker is never replaced.
    """

    def __init__(self, timeout: float) -> None:
        self.timeout = timeout
        self._cond = threading.Condition()
        self._jobs: queue.SimpleQueue[_Read | None] = queue.SimpleQueue()
        self._worker: threading.Thread | None = None
        self._parked = False
        self._closed = False

    def _serve(self) -> None:
        """Worker loop: read each queued observation until the stop sentinel."""
        while True:
            job = self._jobs.get()
            if job is None:
                return
            value: dict[str, Any] | None = None
            error: BaseException | None = None
            try:
                value = dict(job.observation.get)
            except Exception as exc:
                error = exc
            finally:
                if value is None and error is None:
                    # Something beyond Exception (SystemExit) is ending the worker:
                    # release the waiting caller as a skipped read before it goes.
                    error = ObservationTimeout("observation read skipped: worker stopped")
                with self._cond:
                    job.value, job.error, job.done = value, error, True
                    self._cond.notify_all()

    def read(self, observation: Any) -> dict[str, Any]:
        """Read one observation; see :meth:`ObservationReader.read`."""
        job = _Read(observation)
        with self._cond:
            if self._closed:
                raise ObservationTimeout("observation read skipped: reader closed")
            if self._parked:
                raise ObservationTimeout("observation read skipped: worker parked")
            if self._worker is None:
                self._worker = threading.Thread(target=self._serve, daemon=True, name=WORKER_NAME)
                self._worker.start()
            self._jobs.put(job)
            finished = self._cond.wait_for(lambda: job.done or self._parked, self.timeout)
            if not job.done:
                if finished:
                    raise ObservationTimeout("observation read skipped: worker parked")
                self._parked = True
                self._cond.notify_all()
                raise ObservationTimeout("observation read timed out")
        if job.error is not None:
            raise job.error
        return job.value if job.value is not None else {}

    def close(self) -> None:
        """Stop the worker.

        A parked worker cannot stop now; it is a daemon, and it exits on the
        queued stop sentinel if its blocked read ever returns.
        """
        with self._cond:
            if self._worker is not None and not self._closed:
                self._jobs.put(None)
            self._closed = True


class ObservationReader:
    """Reads observations on one shared, bounded worker thread.

    ``Observation.get`` blocks until fulfilled and the JVM side exposes no
    non-blocking probe, so reads run off the caller's thread with a timeout.
    Every read goes through the same daemon worker. When a read times out the
    worker stays parked on it, and every later read — from any thread — is
    refused at once instead of starting another thread: a reader leaves at
    most one parked worker behind, and a daemon never blocks interpreter
    shutdown.

    One reader serves one run. Each thread execution reads through its own
    :meth:`scope`, which shares the worker but records its own timed-out and
    refused reads in ``timed_out`` — so each thread's E113 names only its own
    reads. The worker is safe to share across threads; a single reader or
    scope's ``timed_out`` list belongs to one caller thread.

    A read after :meth:`close` is refused (raises :class:`ObservationTimeout`).

    Args:
        timeout: Seconds to wait for each read; defaults to the module's
            harvest timeout. Ignored with ``_shared``.
        _shared: Internal — the worker to share; set by :meth:`scope`. A
            reader built on a shared worker does not own it.
    """

    def __init__(
        self, timeout: float | None = None, *, _shared: _SharedWorker | None = None
    ) -> None:
        self._owns_worker = _shared is None
        self._shared = (
            _shared
            if _shared is not None
            else _SharedWorker(_HARVEST_TIMEOUT_S if timeout is None else timeout)
        )
        self.timed_out: list[str] = []

    @property
    def timeout(self) -> float:
        """Seconds each read waits."""
        return self._shared.timeout

    def scope(self) -> ObservationReader:
        """A reader that shares this one's worker but keeps its own ``timed_out``.

        Closing a scope leaves the worker running; its owner closes it.

        Returns:
            The scoped reader.
        """
        return ObservationReader(_shared=self._shared)

    def read(self, observation: Observation, label: str) -> dict[str, Any]:
        """Read one observation's values.

        Args:
            observation: The observation to read.
            label: What the read is for, recorded when it times out.

        Returns:
            The observed values by metric name.

        Raises:
            ObservationTimeout: If the read timed out, or the worker is parked
                on an earlier read that did.
            Exception: Whatever ``Observation.get`` raised.
        """
        try:
            return self._shared.read(observation)
        except ObservationTimeout:
            self.timed_out.append(label)
            raise

    def drain_timeouts(self) -> list[str]:
        """Return the labels of timed-out reads recorded so far, and forget them."""
        labels, self.timed_out = self.timed_out, []
        return labels

    def close(self) -> None:
        """Stop the worker if this reader owns it; a scope leaves it running."""
        if self._owns_worker:
            self._shared.close()

    def __enter__(self) -> ObservationReader:
        """Return the reader."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close the reader."""
        self.close()


def timeout_diagnostic(labels: Sequence[str], *, timeout: float, node: str) -> Diagnostic | None:
    """The E113 diagnostic for observation reads that timed out, or None without any.

    Args:
        labels: The timed-out reads, from :attr:`ObservationReader.timed_out`.
        timeout: The per-read timeout in seconds.
        node: The loom/weave/thread path the reads belong to.

    Returns:
        One warning naming the first few reads, or None when ``labels`` is empty.
    """
    if not labels:
        return None
    shown = ", ".join(labels[:_TIMEOUT_LABELS_SHOWN])
    more = len(labels) - _TIMEOUT_LABELS_SHOWN
    if more > 0:
        shown += f" and {more} more"
    noun = "read" if len(labels) == 1 else "reads"
    return diagnostic(
        "E113",
        f"{len(labels)} observation {noun} timed out after {timeout:g}s; "
        f"their values are absent: {shown}",
        node=node,
    )


def read_observation(
    observation: Observation, reader: ObservationReader | None = None, label: str = "observation"
) -> dict[str, Any] | None:
    """Best-effort read of one observation's values.

    Never raises: a failed, timed-out or unfulfilled read yields None.

    Args:
        observation: The observation to read.
        reader: The run's reader; a one-off reader is used and closed when
            omitted.
        label: What the read is for, recorded on the reader on timeout.

    Returns:
        The observed values, or None.
    """
    own = reader is None
    active = reader if reader is not None else ObservationReader()
    try:
        return active.read(observation, label)
    except Exception:
        logger.debug("Observation read failed for '%s'", label, exc_info=True)
        return None
    finally:
        if own:
            active.close()


@dataclass
class _PlannedStep:
    """A step joined to the plan, with the observations counting its rows."""

    record: StepRecord
    rows_in: Observation | None
    rows_out: Observation | None = None


@dataclass
class _Entry:
    """A registered stat observation and the step it belongs to."""

    key: str
    stat: str
    observation: Observation
    extras: dict[str, Any] = field(default_factory=dict)
    derive: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    step: _PlannedStep | None = None


_ROWS = "rows"


class ObservationRegistry:
    """Collects step observations for post-action harvest.

    Observation names are namespaced ``__weevr_obs_<scope>_<step>_<name>``
    so that main-pipeline, CTE sub-pipeline, and batch-item observations
    never collide within one thread's plan.

    The registry also records each pipeline step as it joins the plan
    (:meth:`begin_step`); :meth:`harvest_steps` turns the steps and their
    stats into :class:`StepRecord` values. With ``step_rows`` on, it also
    counts the rows entering the pipeline and leaving every step
    (:meth:`observe_input`, :meth:`observe_step_output`). Off by default:
    each count is one more ``CollectMetrics`` node in the plan, which splits
    whole-stage code generation and stops filters being pushed below it.

    Args:
        scope: Pipeline scope label — ``"main"`` for the primary pipeline,
            the CTE name for ``with:`` sub-pipelines.
        step_rows: Whether to count rows in and out of every step; the run
            sets it from its config's ``telemetry.step_rows`` (or a verbose
            or debug level).
    """

    def __init__(self, scope: str = "main", *, step_rows: bool = False) -> None:
        self._scope = scope
        self.step_rows = step_rows
        self._entries: list[_Entry] = []
        self._names: set[str] = set()
        self._steps: list[_PlannedStep] = []
        self._current: _PlannedStep | None = None
        self._last_rows: Observation | None = None

    def _unique(self, step: str, name: str) -> tuple[str, str, str]:
        """Reserve a unique observation name; returns (obs name, key, stat name)."""
        base = f"__weevr_obs_{self._scope}_{step}_{name}"
        obs_name, stat = base, name
        suffix = 1
        while obs_name in self._names:
            obs_name = f"{base}_{suffix}"
            stat = f"{name}_{suffix}"
            suffix += 1
        self._names.add(obs_name)
        return obs_name, f"{self._scope}.{step}.{stat}", stat

    def create(
        self,
        step: str,
        name: str,
        *,
        extras: dict[str, Any] | None = None,
        derive: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> Observation:
        """Create and register a uniquely named Observation.

        The observation's stats belong to the step begun last (see
        :meth:`begin_step`) and are harvested into its ``extras``.

        Args:
            step: Step kind (e.g. ``"resolve"``, ``"map"``).
            name: Step-local stat name (e.g. the FK column name).
            extras: Values known at attach time, merged into the harvested
                row before ``derive`` runs.
            derive: Optional finalizer mapping the raw harvested values to
                the published stats dict.

        Returns:
            The Observation to pass to ``DataFrame.observe``.
        """
        obs_name, key, stat = self._unique(step, name)
        obs = Observation(obs_name)
        self._entries.append(
            _Entry(
                key=key,
                stat=stat,
                observation=obs,
                extras=dict(extras or {}),
                derive=derive,
                step=self._current,
            )
        )
        return obs

    def _observe_rows(self, df: DataFrame, name: str) -> tuple[DataFrame, Observation]:
        """Attach a row-count observation to ``df``."""
        obs_name, _, _ = self._unique(_ROWS, name)
        obs = Observation(obs_name)
        return df.observe(obs, F.count(F.lit(1)).alias("n")), obs

    def observe_input(self, df: DataFrame) -> DataFrame:
        """Count the rows entering the pipeline; they are the first step's ``rows_in``.

        Args:
            df: The pipeline's input DataFrame.

        Returns:
            ``df`` with the row-count observation attached; ``df`` unchanged
            when ``step_rows`` is off.
        """
        self._current = None
        self._last_rows = None
        if not self.step_rows:
            return df
        df, self._last_rows = self._observe_rows(df, "input")
        return df

    def begin_step(self, index: int, step: Any) -> None:
        """Record a step joining the plan; later :meth:`create` calls belong to it.

        Args:
            index: Zero-based position of the step in its pipeline.
            step: The pipeline step model.
        """
        planned = _PlannedStep(
            record=StepRecord.planned(index, step, scope=self._scope),
            rows_in=self._last_rows,
        )
        self._steps.append(planned)
        self._current = planned

    def observe_step_output(self, df: DataFrame) -> DataFrame:
        """Count the rows leaving the step begun last; they are the next step's ``rows_in``.

        Args:
            df: The step's output DataFrame.

        Returns:
            ``df`` with the row-count observation attached; ``df`` unchanged
            when ``step_rows`` is off.
        """
        if self._current is None or not self.step_rows:
            return df
        df, obs = self._observe_rows(df, str(self._current.record.index))
        self._current.rows_out = obs
        self._last_rows = obs
        return df

    def planned_steps(self) -> list[StepRecord]:
        """The steps that joined the plan, in plan order, without row counts or stats."""
        return [planned.record for planned in self._steps]

    def __bool__(self) -> bool:
        """Whether any stat observation or step is registered."""
        return bool(self._entries) or bool(self._steps)

    def merge(self, other: ObservationRegistry) -> None:
        """Absorb another registry's entries and steps (e.g. a CTE sub-pipeline's)."""
        self._entries.extend(other._entries)
        self._names.update(other._names)
        self._steps.extend(other._steps)

    def _read_entry(self, entry: _Entry, reader: ObservationReader) -> dict[str, Any] | None:
        """Read and finalize one entry's stats; a failed read warns and yields None."""
        try:
            values = reader.read(entry.observation, entry.key)
        except Exception as exc:
            logger.warning(
                "Step statistics harvest failed for '%s' (%s); stats absent.",
                entry.key,
                type(exc).__name__,
            )
            return None
        values.update(entry.extras)
        if entry.derive is not None:
            values = entry.derive(values)
        return values

    def harvest(self, reader: ObservationReader | None = None) -> dict[str, dict[str, Any]]:
        """Read every registered stat observation into a stats mapping.

        Best-effort: a failed or timed-out read logs a warning and yields
        an absent entry — harvest never raises.

        Args:
            reader: The run's reader; a one-off reader is used when omitted.

        Returns:
            Stats keyed ``<scope>.<step>.<name>``.
        """
        with _reader_for(reader) as active:
            stats: dict[str, dict[str, Any]] = {}
            for entry in self._entries:
                values = self._read_entry(entry, active)
                if values is not None:
                    stats[entry.key] = values
            return stats

    def harvest_steps(self, reader: ObservationReader | None = None) -> list[StepRecord]:
        """Read row counts and step stats into one :class:`StepRecord` per step.

        Best-effort like :meth:`harvest`: an unread count stays ``None`` and
        an unread stat is left out of ``extras``. Each observation is read
        once, though it is one step's ``rows_out`` and the next's ``rows_in``.

        Args:
            reader: The run's reader; a one-off reader is used when omitted.

        Returns:
            The steps in plan order.
        """
        with _reader_for(reader) as active:
            counts: dict[int, int | None] = {}

            def _rows(obs: Observation | None, label: str) -> int | None:
                """One row count, read once however many steps share it."""
                if obs is None:
                    return None
                if id(obs) not in counts:
                    values = read_observation(obs, active, label)
                    n = values.get("n") if values else None
                    counts[id(obs)] = int(n) if n is not None else None
                return counts[id(obs)]

            extras: dict[int, dict[str, dict[str, Any]]] = {}
            for entry in self._entries:
                if entry.step is None:
                    continue
                values = self._read_entry(entry, active)
                if values is not None:
                    extras.setdefault(id(entry.step), {})[entry.stat] = values

            records: list[StepRecord] = []
            for planned in self._steps:
                where = f"{planned.record.scope}.{planned.record.index}"
                records.append(
                    planned.record.model_copy(
                        update={
                            "rows_in": _rows(planned.rows_in, f"{where}.rows_in"),
                            "rows_out": _rows(planned.rows_out, f"{where}.rows_out"),
                            "extras": extras.get(id(planned), {}),
                        }
                    )
                )
            return records


def _reader_for(
    reader: ObservationReader | None,
) -> ObservationReader | contextlib.nullcontext[ObservationReader]:
    """The caller's reader, left open, or a one-off reader closed on exit.

    The caller's reader is used as-is, not through a :meth:`~ObservationReader.scope`,
    so its timeouts land in the caller's own ``timed_out`` for its E113.
    """
    return ObservationReader() if reader is None else contextlib.nullcontext(reader)


def count_failed(
    df: DataFrame, failed: Mapping[str, Column], observations: ObservationRegistry, step: str
) -> DataFrame:
    """Count the values a step is about to null because they are bad.

    The counts become the step's ``failed`` statistic when the thread's write
    runs, at no extra Spark action. With Fabric's native engine a Delta write
    can leave every observed metric at 0, the row total among them; the counts
    are then None, since 0 would say the data was clean.

    Args:
        df: The frame the values are read from.
        failed: Whether a row's value is bad, by the name to count it under.
        observations: The thread's step observations; the step has begun.
        step: The step's key in the config.

    Returns:
        ``df`` with the counting attached.
    """
    names = list(failed)
    native = _native_engine(df)

    def counts(seen: dict[str, Any]) -> dict[str, Any]:
        if native and not seen.get("rows"):
            return dict.fromkeys(names)
        return {name: int(seen.get(f"failed_{i}") or 0) for i, name in enumerate(names)}

    metrics = [
        F.count(F.when(bad, 1)).alias(f"failed_{i}") for i, bad in enumerate(failed.values())
    ]
    observation = observations.create(step=step, name="failed", derive=counts)
    return df.observe(observation, F.count(F.lit(1)).alias("rows"), *metrics)


def _native_engine(df: DataFrame) -> bool:
    """Whether Fabric's native engine is on in the session."""
    try:
        return (df.sparkSession.conf.get("spark.native.enabled", "false") or "").lower() == "true"
    except Exception:
        logger.debug("Could not read whether the native engine is on", exc_info=True)
        return False
