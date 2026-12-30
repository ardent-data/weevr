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
(``R205``) for ``default`` references a run without an attached lakehouse can't
check. :func:`mixed_form_diagnostics` rejects name/GUID mixes (``R207``).
:func:`fuse_write_diagnostics` warns (``R206``) about mount-path writes.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from weevr.config.attribution import AuthoredPlaces, TreePath
from weevr.config.connection_registry import ConnectionRegistry, SessionSeed
from weevr.config.document import ResolvedDocument
from weevr.config.onelake import check_same_form
from weevr.config.param_provenance import RegistryDeclaration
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
        path: Where the config holding the reference sits in the tree;
            ``None`` for the project.
        declaration: Where the name is declared, by the provenance of the
            config holding the reference; ``None`` when it records none.
    """

    name: str
    node: str
    file: str
    pointer: str
    view: Mapping[str, OneLakeConnection]
    scope: tuple[str, ...]
    standalone: bool = False
    path: TreePath | None = None
    declaration: RegistryDeclaration | None = None


def _named(model: Any, attr: str) -> Iterator[tuple[str, Any]]:
    """``(name, source)`` for each lookup or column set of ``model`` that has a source."""
    for name, entry in sorted((getattr(model, attr, None) or {}).items()):
        source = getattr(entry, "source", None)
        if source is not None:
            yield name, source


def _registry_references(
    model: Any,
    node: str,
    file: str,
    view: Connections,
    scope: tuple[str, ...],
    declared: Mapping[str, RegistryDeclaration],
    **kw: Any,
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
                    declaration=declared.get(source.connection),
                    **kw,
                )


def _thread_references(
    document: ResolvedDocument, scope: tuple[str, ...], standalone: bool, path: TreePath
) -> Iterator[ConnectionReference]:
    """References from a thread's sources, target, exports, lookups and column sets."""
    thread = document.model
    assert isinstance(thread, Thread)
    view = dict(thread.connections or {})
    trail = (f"thread '{document.name}'", *scope)
    declared = document.provenance.connections

    def ref(name: str, *segments: str | int) -> ConnectionReference:
        return ConnectionReference(
            name,
            document.name,
            document.source_ref,
            json_pointer(segments),
            view,
            trail,
            standalone=standalone,
            path=path,
            declaration=declared.get(name),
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
        thread,
        document.name,
        document.source_ref,
        view,
        trail,
        declared,
        standalone=standalone,
        path=path,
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
        # The project's own: the loaded file's provenance may name one that shadows it.
        declared = {
            name: RegistryDeclaration("project", project_file, json_pointer(("connections", name)))
            for name in project_view
        }
        found.extend(
            _registry_references(
                project, "project", project_file, project_view, ("project",), declared
            )
        )

    model = document.model
    if document.kind == "thread":
        found.extend(_thread_references(document, ("project",), standalone=True, path=()))
        return found

    if document.kind == "weave":
        weaves = [(document, model, ("project",), ())]
    else:
        loom_scope = (f"loom '{document.name}'", "project")
        loom_view = document.effective.connections
        found.extend(
            _registry_references(
                model,
                document.name,
                document.source_ref,
                loom_view,
                loom_scope,
                document.provenance.connections,
                path=(),
            )
        )
        weaves = [
            (child, child.model, loom_scope, (name,)) for name, child in document.children.items()
        ]

    for weave_doc, weave, outer, path in weaves:
        scope = (f"weave '{weave_doc.name}'", *outer)
        view = weave_doc.effective.connections
        found.extend(
            _registry_references(
                weave,
                weave_doc.name,
                weave_doc.source_ref,
                view,
                scope,
                weave_doc.provenance.connections,
                path=path,
            )
        )
        for name, thread_doc in weave_doc.children.items():
            found.extend(
                _thread_references(thread_doc, scope, standalone=False, path=(*path, name))
            )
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


def undefined_connection_diagnostics(
    document: ResolvedDocument, places: AuthoredPlaces
) -> list[Diagnostic]:
    """The load-time check: every reference names a connection its scope declares.

    ``default`` is never undefined here: the session seeds it at run time.

    Args:
        document: The loaded config tree.
        places: Where the tree's configs are written.

    Returns:
        ``R201`` (error) per undeclared name, or ``R202`` (warning) for one in
        a thread loaded on its own, each where the reference is written.
    """
    return [
        places.place(ref.path, _undefined(ref))
        for ref in connection_references(document)
        if ref.name not in ref.view and ref.name != DEFAULT_CONNECTION
    ]


def mixed_form_diagnostics(document: ResolvedDocument, places: AuthoredPlaces) -> list[Diagnostic]:
    """``R207`` (error) per connection a reference uses whose values mix names and GUIDs.

    OneLake rejects such a path, so the load does instead, once per
    declaration, naming the first reference that uses it.

    Args:
        document: The loaded config tree.
        places: Where the tree's configs are written.

    Returns:
        One ``R207`` per such connection, at its declaration.
    """
    found: list[Diagnostic] = []
    seen: set[tuple[str | None, ...]] = set()
    for ref in connection_references(document):
        connection = ref.view.get(ref.name)
        if connection is None:
            continue
        declared = places.declaration(ref.path, ref.name, ref.declaration)
        at = (declared.file, declared.pointer) if declared is not None else (None, None)
        key = (ref.name, connection.workspace, connection.lakehouse, *at)
        if key in seen:
            continue
        seen.add(key)
        try:
            check_same_form(connection.workspace, connection.lakehouse)
        except ConfigLocationError as exc:
            mixed = diagnostic(
                "R207",
                f"connection '{ref.name}' (used at '{ref.pointer}'): {exc}",
                node=ref.node,
                file=at[0] or ref.file or None,
                pointer=at[1],
                resolved_path=ref.pointer,
            )
            found.append(places.place(None if declared is not None else ref.path, mixed))
    return found


def session_dependent_diagnostics(
    document: ResolvedDocument, seed: SessionSeed | None
) -> list[Diagnostic]:
    """``R205`` (info) per reference to a ``default`` this run can't seed.

    A reference to ``default`` with no declaration and no attached lakehouse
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
            if exc.diagnostics[0].code != "R203":
                continue
            found.append(
                diagnostic(
                    "R205",
                    f"'{ref.pointer}' uses connection '{ref.name}', which this run can't "
                    f"seed: {exc}",
                    node=ref.node,
                    file=ref.file or None,
                    resolved_path=ref.pointer,
                )
            )
    return found


_MOUNT = "/lakehouse/"


def fuse_write_diagnostics(document: ResolvedDocument, places: AuthoredPlaces) -> list[Diagnostic]:
    """``R206`` (warning) per target or export ``path`` in ``/lakehouse/<mount>/...`` form.

    Such a path writes to the session's mounted lakehouse, at the OneLake
    location the same path reads from. weevr 1.x failed to write it (OneLake
    rejected the path), so a config may carry one that never ran; the warning
    names where it now lands. ``table:`` alone (the attached lakehouse) or
    ``connection:`` + ``table:`` says the same without a mount path.

    Args:
        document: The loaded config tree.
        places: Where the tree's configs are written.

    Returns:
        One ``R206`` per such path, in tree order, where the path is written.
    """
    found: list[Diagnostic] = []
    for tree_path, node in _thread_nodes(document):
        thread = node.model
        assert isinstance(thread, Thread)
        paths = [(("target", "path"), thread.target.path)]
        paths += [(("exports", i, "path"), e.path) for i, e in enumerate(thread.exports or [])]
        for pointer, path in paths:
            if path is None or not path.startswith(_MOUNT):
                continue
            rest = path[len(_MOUNT) :].split("/", 1)
            suffix = rest[1] if len(rest) > 1 else ""
            warning = diagnostic(
                "R206",
                f"'{json_pointer(pointer)}' is the mount path '{path}': it writes to the "
                f"session's mounted lakehouse at "
                f"abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>/{suffix}, "
                "which weevr 1.x could not write; prefer table: or connection: + table:",
                node=node.name,
                file=node.source_ref or None,
                resolved_path=json_pointer(pointer),
            )
            found.append(places.place(tree_path, warning))
    return found


def _thread_nodes(
    document: ResolvedDocument, path: TreePath = ()
) -> list[tuple[TreePath, ResolvedDocument]]:
    """The tree's thread nodes with their paths, in tree order."""
    if document.kind == "thread":
        return [(path, document)]
    found: list[tuple[TreePath, ResolvedDocument]] = []
    for name, child in document.children.items():
        found.extend(_thread_nodes(child, (*path, name)))
    return found
