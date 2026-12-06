"""The ``eventhouse`` sink: a run's records and spans, streamed into two Eventhouse tables.

When the run ends the sink writes one row per record to its records table and
one row per span to its spans table, through the Eventhouse's streaming
ingestion endpoint (``/v1/rest/ingest``, MultiJSON). Rows carry the run's
``run_id`` and ``correlation_id``: the two tables join on ``trace_id``, and to
Fabric's Job Events through ``correlation_id``.

The tables' columns are published (:data:`RECORD_COLUMNS`, :data:`SPAN_COLUMNS`):
one per field of :class:`~weevr.telemetry.record.TelemetryRecord` and of
:class:`~weevr.telemetry.span.ExecutionSpan`, plus the run columns. A sink
creates its tables with ``.create-merge table`` before its first write, which
adds missing columns and never drops one, so the schemas only grow.

Streaming ingestion is on by default in an Eventhouse database; where it was
turned off, the write fails with an error naming the policy. Rows are sent in
requests under the 4 MB streaming limit (:data:`MAX_REQUEST_BYTES`). The token
is fetched when the run is written: from the sink's ``token_provider``, else
the running user's in Fabric (``notebookutils``), else ``azure-identity``'s
default credential when it is installed. Like every sink failure, a failed
write costs the run nothing (``E120``). Outside Fabric the sink needs
``requests``, which the ``weevr[eventhouse]`` extra installs.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import quote

from weevr.errors import failure_reason
from weevr.model.execution import LogLevel
from weevr.model.telemetry import EventhouseSinkDeclaration, SinkDeclaration
from weevr.telemetry.record import TelemetryRecord
from weevr.telemetry.sink import RunContextInfo
from weevr.telemetry.summary import RunArtifact, RunSummary
from weevr.telemetry.tree import RunTelemetry

__all__ = [
    "EXTRA",
    "MAX_REQUEST_BYTES",
    "RECORD_COLUMNS",
    "SPAN_COLUMNS",
    "EventhouseSink",
    "build_eventhouse_sink",
]

EXTRA = "weevr[eventhouse]"
"""The extra that installs what the sink needs outside Fabric."""

MAX_REQUEST_BYTES = 3_500_000
"""The most bytes of rows in one streaming-ingest request (the service takes up to 4 MB)."""

KUSTO_AUDIENCE = "kusto"
"""The audience Fabric's ``notebookutils.credentials.getToken`` issues Eventhouse tokens for."""

_AZURE_SCOPE = "https://kusto.kusto.windows.net/.default"
_TIMEOUT_S = 60

RECORD_COLUMNS: tuple[tuple[str, str], ...] = (
    ("timestamp", "datetime"),
    ("observed_timestamp", "datetime"),
    ("severity_number", "int"),
    ("severity_text", "string"),
    ("body", "dynamic"),
    ("attributes", "dynamic"),
    ("trace_id", "string"),
    ("span_id", "string"),
    ("trace_flags", "int"),
    ("event_name", "string"),
    ("dropped_attributes_count", "int"),
    ("run_id", "string"),
    ("correlation_id", "string"),
)
"""The records table's columns and their Kusto types: the record's fields, then the run's."""

SPAN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("trace_id", "string"),
    ("span_id", "string"),
    ("parent_span_id", "string"),
    ("name", "string"),
    ("kind", "string"),
    ("status", "string"),
    ("status_message", "string"),
    ("start_time", "datetime"),
    ("end_time", "datetime"),
    ("duration_ms", "real"),
    ("attributes", "dynamic"),
    ("events", "dynamic"),
    ("links", "dynamic"),
    ("trace_flags", "int"),
    ("trace_state", "string"),
    ("dropped_attributes_count", "int"),
    ("dropped_events_count", "int"),
    ("dropped_links_count", "int"),
    ("resource", "dynamic"),
    ("scope_name", "string"),
    ("scope_version", "string"),
    ("run_id", "string"),
    ("correlation_id", "string"),
)
"""The spans table's columns and their Kusto types: the span's fields, its resource and scope,
then the run's."""


class _Response(Protocol):
    """What the sink reads from an HTTP response."""

    @property
    def status_code(self) -> int:
        """The HTTP status."""
        raise NotImplementedError

    @property
    def text(self) -> str:
        """The response body."""
        raise NotImplementedError


class HttpSession(Protocol):
    """The part of ``requests.Session`` the sink uses."""

    def post(
        self,
        url: str,
        *,
        data: bytes | None = None,
        json: Any = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> _Response:
        """Send a POST request."""
        raise NotImplementedError


def _create_command(table: str, columns: Sequence[tuple[str, str]]) -> str:
    """``.create-merge table`` for ``table`` with ``columns``, every name bracket-quoted."""
    listed = ", ".join(f"['{name}']:{kind}" for name, kind in columns)
    return f".create-merge table ['{table}'] ({listed})"


def _batches(rows: Iterable[Mapping[str, Any]], limit: int) -> list[bytes]:
    """``rows`` as MultiJSON request bodies of at most ``limit`` bytes (a larger row goes alone)."""
    bodies: list[bytes] = []
    lines: list[bytes] = []
    size = 0
    for row in rows:
        line = json.dumps(row, separators=(",", ":"), ensure_ascii=False).encode()
        if lines and size + len(line) + 1 > limit:
            bodies.append(b"\n".join(lines))
            lines, size = [], 0
        lines.append(line)
        size += len(line) + (1 if size else 0)
    if lines:
        bodies.append(b"\n".join(lines))
    return bodies


def _default_token() -> str:
    """The running user's Eventhouse token in Fabric, else ``azure-identity``'s.

    Raises:
        RuntimeError: Neither is available.
    """
    try:
        import notebookutils  # type: ignore[import-not-found]
    except ImportError:
        pass
    else:
        return notebookutils.credentials.getToken(KUSTO_AUDIENCE)
    try:
        from azure.identity import DefaultAzureCredential  # type: ignore[import-not-found]
    except ImportError:
        raise RuntimeError(
            "The eventhouse sink has no token: outside Fabric, pass "
            "EventhouseSink(token_provider=...) or install azure-identity"
        ) from None
    return DefaultAzureCredential().get_token(_AZURE_SCOPE).token


def _refused(what: str, table: str, status: int, text: str) -> str:
    """The message of a refused request, with a hint when streaming ingestion is off."""
    message = f"Eventhouse {what} into {table} failed: HTTP {status}: {text[:500]}"
    if "streaming" in text.lower():
        message += (
            "; enable the streaming ingestion policy on the table or database "
            "(.alter database <name> policy streamingingestion enable)"
        )
    return message


class EventhouseSink:
    """Streams each run's records and spans into two Eventhouse tables when the run ends.

    Args:
        uri: The Eventhouse's query URI.
        database: The KQL database the tables are in.
        records_table: Table the records are written to.
        spans_table: Table the spans are written to.
        name: Names the sink in logs and in ``E120``.
        level: The lowest level of record written.
        token_provider: Returns a bearer token for the Eventhouse, called
            once per run as it is written; ``None`` uses the running user's
            token in Fabric, else ``azure-identity``.
        session: The HTTP session to send requests with; ``None`` opens a
            ``requests`` session per run.
        max_request_bytes: The most bytes of rows in one request.
    """

    def __init__(
        self,
        *,
        uri: str,
        database: str,
        records_table: str = "weevr_records",
        spans_table: str = "weevr_spans",
        name: str = "eventhouse",
        level: LogLevel | str = LogLevel.STANDARD,
        token_provider: Callable[[], str] | None = None,
        session: HttpSession | None = None,
        max_request_bytes: int = MAX_REQUEST_BYTES,
    ) -> None:
        """Create the sink; nothing is imported or connected until a run opens."""
        self.uri = uri.rstrip("/")
        self.database = database
        self.records_table = records_table
        self.spans_table = spans_table
        self._name = name
        self._level = LogLevel(level)
        self._token_provider = token_provider or _default_token
        self._given_session = session
        self._max_request_bytes = max_request_bytes
        self._created: set[str] = set()
        self._session: HttpSession | None = None
        self._run: RunContextInfo | None = None
        self._records: list[TelemetryRecord] = []
        self._telemetry: RunTelemetry | None = None

    @property
    def name(self) -> str:
        """Names the sink in logs and in ``E120``."""
        return self._name

    @property
    def level(self) -> str:
        """The sink's level."""
        return self._level.value

    def open(self, run: RunContextInfo) -> None:
        """Start holding the run's records.

        Raises:
            ImportError: No session was given and ``requests`` is not
                installed (``pip install 'weevr[eventhouse]'``).
        """
        self._run, self._records, self._telemetry, self._session = None, [], None, None
        if self._given_session is not None:
            self._session = self._given_session
        else:
            try:
                import requests
            except ImportError as exc:
                raise ImportError(
                    f"The eventhouse telemetry sink needs requests; install it with: "
                    f"pip install '{EXTRA}'"
                ) from exc
            self._session = requests.Session()
        self._run = run

    def emit(self, record: TelemetryRecord) -> None:
        """Hold the record until the run closes."""
        if self._run is not None:
            self._records.append(record)

    def artifacts(self) -> Sequence[RunArtifact]:
        """Nothing: the sink writes no run artifacts."""
        return []

    def receive_telemetry(self, telemetry: RunTelemetry | None) -> None:
        """Keep the run's span tree; ``None`` when the run recorded no spans."""
        self._telemetry = telemetry

    def close(self, summary: RunSummary) -> None:
        """Write the run's records and spans, then release what the run opened.

        Raises:
            RuntimeError: A table could not be created, a write was refused,
                or there is no token.
        """
        run, session = self._run, self._session
        if run is None or session is None:
            return  # open failed, and was reported then
        try:
            self._write(run, session)
        finally:
            if self._given_session is None:
                close = getattr(session, "close", None)
                if callable(close):
                    close()
            self._run, self._records, self._telemetry, self._session = None, [], None, None

    def _write(self, run: RunContextInfo, session: HttpSession) -> None:
        """Create the tables once, then stream the rows; every table is tried before raising."""
        records = [self._record_row(r, run) for r in self._records]
        spans = self._span_rows(run)
        if not records and not spans:
            return
        token = self._token_provider()
        for table, columns in (
            (self.records_table, RECORD_COLUMNS),
            (self.spans_table, SPAN_COLUMNS),
        ):
            if table not in self._created:
                self._management(session, token, _create_command(table, columns), table)
                self._created.add(table)
        failures: list[str] = []
        for table, rows in ((self.records_table, records), (self.spans_table, spans)):
            for body in _batches(rows, self._max_request_bytes):
                try:
                    response = session.post(
                        f"{self.uri}/v1/rest/ingest/{quote(self.database)}/{quote(table)}"
                        "?streamFormat=MultiJSON",
                        data=body,
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Content-Type": "application/json",
                        },
                        timeout=_TIMEOUT_S,
                    )
                except Exception as exc:  # a dropped connection must not cost the other table
                    failures.append(f"Eventhouse ingest into {table} failed: {failure_reason(exc)}")
                    break
                if response.status_code != 200:
                    failures.append(_refused("ingest", table, response.status_code, response.text))
                    break
        if failures:
            raise RuntimeError("; ".join(failures))

    def _management(self, session: HttpSession, token: str, command: str, table: str) -> None:
        """Run a management command against the database.

        Raises:
            RuntimeError: The command was refused.
        """
        response = session.post(
            f"{self.uri}/v1/rest/mgmt",
            json={"db": self.database, "csl": command},
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=_TIMEOUT_S,
        )
        if response.status_code != 200:
            raise RuntimeError(_refused("table create", table, response.status_code, response.text))

    @staticmethod
    def _record_row(record: TelemetryRecord, run: RunContextInfo) -> dict[str, Any]:
        """One records-table row: the record's fields, then the run's."""
        return {
            **record.model_dump(mode="json"),
            "run_id": run.run_id,
            "correlation_id": run.correlation_id,
        }

    def _span_rows(self, run: RunContextInfo) -> list[dict[str, Any]]:
        """The spans-table rows of the run's tree; none without one."""
        telemetry = self._telemetry
        if telemetry is None:
            return []
        resource = dict(telemetry.resource.attributes)
        scope = telemetry.scope
        return [
            {
                **span.model_dump(mode="json"),
                "resource": resource,
                "scope_name": scope.name if scope is not None else None,
                "scope_version": scope.version if scope is not None else None,
                "run_id": run.run_id,
                "correlation_id": run.correlation_id,
            }
            for span in telemetry.to_spans()
        ]


def build_eventhouse_sink(name: str, declaration: SinkDeclaration) -> EventhouseSink:
    """The eventhouse sink a ``telemetry.sinks`` entry declares.

    Raises:
        TypeError: ``declaration`` is not an ``eventhouse`` sink's.
    """
    if not isinstance(declaration, EventhouseSinkDeclaration):
        raise TypeError(f"A {declaration.type!r} sink is not an eventhouse sink")
    return EventhouseSink(
        uri=declaration.uri,
        database=declaration.database,
        records_table=declaration.records_table,
        spans_table=declaration.spans_table,
        name=name,
        level=declaration.level or LogLevel.STANDARD,
    )
