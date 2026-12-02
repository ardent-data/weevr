"""Every connection reference in a loaded config, and the checks run over them.

A connection is referenced by name from a thread's sources, target and
exports, and from the source of each lookup and column set at any scope
(thread, weave, loom, project). ``run_store.connection`` is not listed: it
resolves against the connections of every config a ``Context`` has loaded,
which one load can't see, and keeps its own ``R201`` when the store resolves. Each
reference resolves in the effective connections of the scope that holds it:
a thread its own merged view, a weave or loom its declarations over the
enclosing tiers' and the project's.

:func:`connection_references` lists them, Spark-free, from the resolved tree.
:func:`undefined_connection_diagnostics` is the load-time check (``R201``,
``R202``) and :func:`session_dependent_diagnostics` the validate-time one
(``R205``) for references whose value only the session supplies.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from weevr.config.connection_registry import ConnectionRegistry, SessionSeed
from weevr.config.document import ResolvedDocument
from weevr.config.inheritance import merge_connections
from weevr.config.root import PROJECT_FILE
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.diagnostics.positions import json_pointer
from weevr.errors.exceptions import ConfigLocationError
from weevr.model.connection import DEFAULT_CONNECTION, OneLakeConnection
from weevr.model.thread import Thread

Connections = Mapping[str, OneLakeConnection] | None


@dataclass(frozen=True)
class ConnectionReference:
    """One place a config names a connection.

    Attributes:
        name: The connection name referenced.
        node: The loom, weave or thread that holds the reference (its
            effective name), or ``"project"``.
        file: The file the referencing config is written in.
        pointer: JSON pointer to the ``connection`` key in the resolved config.
        view: The connections the reference resolves in, by name.
        scope: The tiers whose declarations the view merges, nearest first,
            e.g. ``("thread 'orders'", "weave 'sales'", "loom 'nightly'",
            "project")``.
        standalone: The reference is in a thread loaded from its own file, so
            a weave or loom that declares the name can't be seen.
    """

    name: str
    node: str
    file: str
    pointer: str
    view: Mapping[str, OneLakeConnection]
    scope: tuple[str, ...]
    standalone: bool = False


def _named(model: Any, attr: str) -> Iterator[tuple[str, Any]]:
    """``(name, source)`` for each lookup or column set of ``model`` that has a source."""
    for name, entry in sorted((getattr(model, attr, None) or {}).items()):
        source = getattr(entry, "source", None)
        if source is not None:
            yield name, source


def _registry_references(
    model: Any, node: str, file: str, view: Connections, scope: tuple[str, ...], **kw: Any
) -> Iterator[ConnectionReference]:
    """References from ``model``'s own lookups and column sets."""
    for attr in ("lookups", "column_sets"):
        for name, source in _named(model, attr):
            if source.connection is not None:
                yield ConnectionReference(
                    source.connection,
                    node,
                    file,
                    json_pointer((attr, name, "source", "connection")),
                    dict(view or {}),
                    scope,
                    **kw,
                )


def _thread_references(
    document: ResolvedDocument, scope: tuple[str, ...], standalone: bool
) -> Iterator[ConnectionReference]:
    """References from a thread's sources, target, exports, lookups and column sets."""
    thread = document.model
    assert isinstance(thread, Thread)
    view = dict(thread.connections or {})
    trail = (f"thread '{document.name}'", *scope)

    def ref(name: str, *path: str | int) -> ConnectionReference:
        return ConnectionReference(
            name,
            document.name,
            document.source_ref,
            json_pointer(path),
            view,
            trail,
            standalone=standalone,
        )

    for alias, source in sorted(thread.sources.items()):
        if source.connection is not None:
            yield ref(source.connection, "sources", alias, "connection")
    if thread.target.connection is not None:
        yield ref(thread.target.connection, "target", "connection")
    for index, export in enumerate(thread.exports or []):
        if export.connection is not None:
            yield ref(export.connection, "exports", index, "connection")
    yield from _registry_references(
        thread, document.name, document.source_ref, view, trail, standalone=standalone
    )


def connection_references(document: ResolvedDocument) -> list[ConnectionReference]:
    """Every connection reference in a loaded config tree, in tree order.

    Args:
        document: The loaded config: the root of the tree a load returns.

    Returns:
        The references: the project's lookups and column sets first, then the
        loaded config's and its children's.
    """
    found: list[ConnectionReference] = []
    project_view = dict(document.project_connections or {})
    project = document.project
    if project is not None:
        root = document.project_root
        project_file = f"{root.rstrip('/')}/{PROJECT_FILE}" if root else ""
        found.extend(
            _registry_references(project, "project", project_file, project_view, ("project",))
        )

    model = document.model
    if document.kind == "thread":
        found.extend(_thread_references(document, ("project",), standalone=True))
        return found

    if document.kind == "weave":
        weaves = [(document, model, ("project",))]
    else:
        loom_scope = (f"loom '{document.name}'", "project")
        loom_view = merge_connections(project_view, model.connections)
        found.extend(
            _registry_references(model, document.name, document.source_ref, loom_view, loom_scope)
        )
        weaves = [(child, child.model, loom_scope) for child in document.children.values()]

    for weave_doc, weave, outer in weaves:
        scope = (f"weave '{weave_doc.name}'", *outer)
        enclosing = [] if document.kind == "weave" else [document.model.connections]
        view = merge_connections(project_view, *enclosing, weave.connections)
        found.extend(_registry_references(weave, weave_doc.name, weave_doc.source_ref, view, scope))
        for thread_doc in weave_doc.children.values():
            found.extend(_thread_references(thread_doc, scope, standalone=False))
    return found


def _undefined(ref: ConnectionReference) -> Diagnostic:
    """``R201`` (or ``R202`` for a standalone thread) for an undeclared name."""
    names = sorted(ref.view)
    where = " > ".join(ref.scope)
    if ref.standalone:
        return diagnostic(
            "R202",
            f"'{ref.pointer}' references connection '{ref.name}', which this thread and "
            f"the project don't declare; it must come from a weave or loom",
            node=ref.node,
            file=ref.file or None,
            resolved_path=ref.pointer,
        )
    return diagnostic(
        "R201",
        f"'{ref.pointer}' references undefined connection '{ref.name}' "
        f"(looked up in {where}); available connections: {names or '(none)'}",
        node=ref.node,
        file=ref.file or None,
        resolved_path=ref.pointer,
        expected=names,
    )


def undefined_connection_diagnostics(document: ResolvedDocument) -> list[Diagnostic]:
    """The load-time check: every reference names a connection its scope declares.

    ``default`` is never undefined here: the session seeds it at run time.

    Args:
        document: The loaded config tree.

    Returns:
        ``R201`` (error) per undeclared name, or ``R202`` (warning) for one in
        a thread loaded on its own.
    """
    return [
        _undefined(ref)
        for ref in connection_references(document)
        if ref.name not in ref.view and ref.name != DEFAULT_CONNECTION
    ]


def session_dependent_diagnostics(
    document: ResolvedDocument, seed: SessionSeed | None
) -> list[Diagnostic]:
    """``R205`` (info) per reference that needs a session value this run lacks.

    A reference to ``default`` with no declaration and no session lakehouse,
    or to a connection that omits ``workspace`` with no session workspace,
    can't be checked, only reported. Undeclared names are the load's
    (:func:`undefined_connection_diagnostics`).

    Args:
        document: The loaded config tree.
        seed: The run's session values; ``None`` when it has none.

    Returns:
        One ``R205`` per such reference, in tree order.
    """
    found: list[Diagnostic] = []
    for ref in connection_references(document):
        try:
            ConnectionRegistry(ref.view, seed).resolve(ref.name)
        except ConfigLocationError as exc:
            if exc.diagnostics[0].code not in ("R203", "R204"):
                continue
            found.append(
                diagnostic(
                    "R205",
                    f"'{ref.pointer}' uses connection '{ref.name}', which needs a value the "
                    f"session supplies and this run doesn't have: {exc}",
                    node=ref.node,
                    file=ref.file or None,
                    resolved_path=ref.pointer,
                )
            )
    return found
