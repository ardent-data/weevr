"""The shared config load: parse, resolve, cascade, and hydrate one file.

Every entry point — ``load_config``, ``load_resolved``, and the engine's
``Context`` — runs these functions, so a config loads the same way whichever
one is used. Engine-bound input (the Fabric context) is passed in, never
imported.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, NamedTuple

from pydantic import TypeAdapter, ValidationError

from weevr.config.attribution import (
    AuthoredNode,
    AuthoredPlaces,
    TreePath,
    attribute_errors,
    attribute_to_defaults,
)
from weevr.config.collect import collecting, diagnostics_of, errors_recorded, raise_or_record
from weevr.config.connection_bindings import AuthoredIndex, connection_bindings
from weevr.config.connection_references import (
    fuse_write_diagnostics,
    mixed_form_diagnostics,
    undefined_connection_diagnostics,
)
from weevr.config.document import (
    ConfigKind,
    EntryMeta,
    Provenance,
    ResolvedDocument,
    ScopeRegistries,
)
from weevr.config.document_load import load_document
from weevr.config.hydration import (
    check_column_set_references,
    check_resolve_lookups,
    child_name,
    hydrate_children,
    hydrate_model,
)
from weevr.config.inheritance import (
    POLICIES_BLOCK,
    CascadeTier,
    apply_tiers,
    check_defaults_shape,
    layer_declarations,
)
from weevr.config.interpolation import check_fabric_context
from weevr.config.macros import expand_foreach, reject_foreach_in_with
from weevr.config.param_provenance import ParamProvenance, RegistryDeclaration
from weevr.config.params import ScopePositions
from weevr.config.parser import detect_config_type_from_extension
from weevr.config.resolver import (
    ResolvedChild,
    resolve_references,
)
from weevr.config.root import PROJECT_FILE, find_project_root, read_project
from weevr.config.scoping import WalkState, param_use_diagnostics, resolve_config_variables
from weevr.config.sources import (
    ConfigSource,
    LocalSource,
    make_source,
)
from weevr.config.validation import (
    dimension_override_diagnostics,
    execution_scope_diagnostics,
    in_thread,
    incremental_thread_diagnostics,
    merge_setting_diagnostics,
    own_setting_diagnostics,
    partition_diagnostics,
    rejected_row_diagnostics,
    render_diagnostics,
    storage_diagnostics,
    telemetry_scope_diagnostics,
    trace_composition_diagnostics,
    write_scope_diagnostics,
)
from weevr.config.warp import discover_warp, find_warp, variant_warp_diagnostics
from weevr.diagnostics import Diagnostic, diagnostic
from weevr.diagnostics.positions import fill_lines, json_pointer, parse_pointer, place_all
from weevr.diagnostics.pydantic import from_validation_error
from weevr.errors import ConfigError, ModelValidationError, VariableResolutionError
from weevr.model import Loom, Thread, Weave
from weevr.model.column_set import ColumnSet
from weevr.model.connection import OneLakeConnection
from weevr.model.lookup import Lookup
from weevr.model.project import Project
from weevr.model.telemetry import TelemetryConfig, resolve_effective_telemetry
from weevr.model.warp import WarpBinding

logger = logging.getLogger("weevr.config")

COMPONENT_TYPES = ("thread", "weave", "loom")

_KINDS: dict[type, ConfigKind] = {Thread: "thread", Weave: "weave", Loom: "loom"}


@dataclass
class ResolvedConfig:
    """A config file resolved to a dict, before hydration.

    Attributes:
        location: The file the config came from.
        project_root: The root child references and Source paths resolved against.
        config_type: Config kind (``"thread"``, ``"weave"``, ``"loom"``, ``"params"``).
        config_name: Name of the config (declared, else the filename stem).
        data: The resolved config dict.
        children: The configs it pulls in: a loom's weaves (each with its
            threads) or a weave's threads, cascaded.
        authored: The config dict before variable substitution.
        warnings: Load warnings collected so far.
        project: The project document at ``project_root``; ``None`` when it
            has no ``weevr.yaml``.
        provenance: Where each of the config's own params came from.
        project_scope: The project's lookups and column sets, resolved in
            its own scope; ``None`` when it declares neither.
        project_telemetry: The project's ``telemetry:`` block, resolved in its
            own scope; ``None`` when it declares none.
        project_connections: The project's connections, resolved in its own
            scope, for the lookups and column sets a loom or weave
            materializes; ``None`` when it declares none.
        declarations: Where each registry entry and ``defaults:`` key the
            config sees is declared, the project's included.
        tiers: For a thread, the cascade tiers it was cascaded under,
            outermost first; empty otherwise.
        own_threads: Each thread's resolved dict before the cascade, by its
            path in the document tree.
    """

    location: ConfigSource
    project_root: ConfigSource
    config_type: str
    config_name: str
    data: dict[str, Any]
    children: list[ResolvedChild] = field(default_factory=list)
    authored: dict[str, Any] | None = None
    warnings: list[Diagnostic] = field(default_factory=list)
    project: Project | None = None
    provenance: Mapping[str, ParamProvenance] = field(default_factory=dict)
    project_scope: ScopeRegistries | None = None
    project_connections: dict[str, OneLakeConnection] | None = None
    project_telemetry: TelemetryConfig | None = None
    declarations: Mapping[str, Mapping[str, RegistryDeclaration]] = field(default_factory=dict)
    tiers: tuple[CascadeTier, ...] = ()
    own_threads: Mapping[TreePath, dict[str, Any]] = field(default_factory=dict)


def resolve_project_root(
    location: ConfigSource,
    project_root: ConfigSource | None,
    project: Project | None = None,
) -> tuple[ConfigSource, Project | None]:
    """The root a load of ``location`` resolves against, and its project.

    With no ``project_root``, the nearest folder above the file holding
    ``weevr.yaml`` is the root; with none, the file's folder is, and there
    is no project. A given ``project_root`` is used as it is, with
    ``project`` when the caller already loaded it, else the root's own
    ``weevr.yaml`` when it has one.

    Args:
        location: The config file being loaded.
        project_root: The root the caller chose, if any.
        project: The root's project document, when the caller loaded it.

    Returns:
        ``(root, project)``.

    Raises:
        ConfigError: The ``weevr.yaml`` found fails to load.
    """
    if project_root is not None:
        return project_root, project if project is not None else read_project(project_root)
    found = find_project_root(location.parent)
    if found is None:
        return location.parent, None
    return found, read_project(found)


def resolve_config(
    location: ConfigSource,
    *,
    runtime_params: dict[str, Any] | None = None,
    project_root: ConfigSource | None = None,
    fabric_context: dict[str, Any] | None = None,
    require_typed_extension: bool = False,
    project: Project | None = None,
    strict_params: bool | None = None,
) -> ResolvedConfig:
    """Resolve one config file to a dict ready for hydration.

    Parses and validates the file, resolves params, variables, and child
    references, applies the inheritance cascade, expands ``foreach`` macros,
    checks the name, sets ``qualified_key``, and resolves relative file-Source
    paths. Execution-scope warnings are collected before the cascade.

    Args:
        location: The config file.
        runtime_params: Runtime parameter overrides.
        project_root: Root for child references and Source paths. Defaults to
            the nearest folder above the file holding ``weevr.yaml``, else
            the file's directory.
        fabric_context: The Fabric values for ``${fabric.x}``; ``None`` when
            the load has none (each reference is then left in place, ``P113``).
            See :func:`load_resolved`.
        require_typed_extension: Reject files without a ``.thread``, ``.weave``,
            or ``.loom`` extension instead of reading the kind from the envelope.
        project: The ``project_root``'s project document, when the caller
            already loaded it; else it is read from the root.
        strict_params: Overrides every document's ``strict_params:``; see
            :func:`load_resolved`.

    Returns:
        The resolved config.

    Raises:
        ConfigError: Unsupported extension or a name/filename mismatch.
        VariableResolutionError: A ``fabric_context`` key names no Fabric
            value (``P112``).
        ConfigSchemaError: A declared param has no value (``P101``) or a value
            its type rejects (``P102``, ``P103``).
        VariableResolutionError: A variable has no value and no default, or
            (raised or recorded) a strict scope references an undeclared
            param (``P120``) or the strict root is given an unused runtime
            param (``P121``).
    """
    check_fabric_context(fabric_context)
    root, project = resolve_project_root(location, project_root, project)
    config_type, validated = load_document(
        location, require_typed_extension=require_typed_extension
    )
    config_dict = validated.model_dump(exclude_unset=True)

    errors_before = errors_recorded()
    project_file = None if project is None else root.join(PROJECT_FILE)
    walk = WalkState.start(
        config_dict,
        file=str(location),
        kind=config_type,
        runtime_params=runtime_params,
        fabric_context=fabric_context,
        strict_override=strict_params,
        project=project,
        project_file=None if project_file is None else str(project_file),
    )
    layers = _project_layers(project, project_file, walk, root)
    project_tier, project_scope = layers.tier, layers.registries
    project_connections, project_declarations = layers.connections, layers.declarations
    project_telemetry = layers.telemetry

    inline_scopes: ScopePositions = {}
    try:
        resolved = resolve_config_variables(
            config_dict, config_type, walk, inline_scopes=inline_scopes
        )
    except VariableResolutionError as exc:
        unresolved = [d.code for d in exc.diagnostics] == ["P110"]
        reference = getattr(exc, "config_key", None) or ""
        if config_type == "thread" and unresolved and reference.startswith("param."):
            message = (
                f"{exc}. This thread may be a template designed for "
                f"use with 'as' and 'params' on a ThreadEntry in a weave."
            )
            raise VariableResolutionError(
                message,
                config_key=getattr(exc, "config_key", None),
                diagnostics=[replace(d, message=message) for d in exc.diagnostics],
            ) from exc
        raise

    data = resolved
    # Child files resolve with the root's Fabric context: one load, one session.
    children = resolve_references(
        resolved,
        config_type,
        root,
        walk,
        authored=config_dict,
        inline_scopes=inline_scopes,
    )

    # Execution-scope warnings come from the PRE-cascade dicts: after the
    # cascade an authored execution block is indistinguishable from one
    # injected by defaults.execution.
    warnings = list(walk.warnings)
    if config_type in COMPONENT_TYPES:
        walk_complete = errors_recorded() == errors_before
        warnings.extend(param_use_diagnostics(walk, walk_complete=walk_complete))
        warnings.extend(
            collect_execution_warnings(
                config_type, data, children, location, project_tier=project_tier
            )
        )
    # Dimension override rules apply to what each thread declares itself, so
    # they also run before the cascade adds loom/weave write and keys defaults.
    if config_type in COMPONENT_TYPES:
        check_dimension_overrides(config_type, data, children, location)
    # Recorded from the pre-cascade dicts, in the cascade's tier order, so each
    # name keeps the tier that declared it rather than the thread it lands in.
    declarations = _record_declarations(
        config_type, data, children, str(location), project_declarations
    )
    own_threads = _own_threads(config_type, data, children)
    data, tiers = _apply_cascade(config_type, data, children, project_tier, str(location))
    if config_type in COMPONENT_TYPES:
        check_target_settings(config_type, data, children, tiers, declarations, location)

    if config_type == "thread":
        reject_foreach_in_with(data)
        if isinstance(data.get("steps"), list):
            data["steps"] = expand_foreach(data["steps"])

    if detect_config_type_from_extension(location) is not None:
        declared_name = data.get("name", "")
        if declared_name and declared_name != location.stem:
            message = (
                f"Declared name '{declared_name}' does not match filename stem '{location.stem}'"
            )
            raise ConfigError(
                message,
                file_path=str(location),
                diagnostics=[
                    diagnostic(
                        "C205",
                        message,
                        file=str(location),
                        pointer="/name",
                        expected=[location.stem],
                    )
                ],
            )
        if not declared_name:
            data["name"] = location.stem
        data["qualified_key"] = compute_qualified_key(location, root)
    elif not data.get("name"):
        data["name"] = location.stem

    # Children are joined during hydration (hydrate_children's prepare hook),
    # so only the top-level config is joined here.
    resolve_source_paths(data, root)

    return ResolvedConfig(
        location=location,
        project_root=root,
        config_type=config_type,
        config_name=data["name"],
        data=data,
        children=children,
        authored=config_dict,
        warnings=warnings,
        project=project,
        provenance=walk.provenance,
        project_scope=project_scope,
        project_connections=project_connections,
        project_telemetry=project_telemetry,
        declarations=declarations,
        tiers=tiers,
        own_threads=own_threads,
    )


def _own_threads(
    config_type: str, data: dict[str, Any], children: list[ResolvedChild]
) -> dict[TreePath, dict[str, Any]]:
    """Each thread's dict by its path in the document tree; the cascade leaves these as they are."""
    if config_type == "thread":
        return {(): data}
    if config_type == "weave":
        return {(child_name(thread),): thread.data for thread in children}
    return {
        (name, child_name(thread)): thread.data
        for name, weave in _kept_weaves(children).items()
        for thread in weave.children
    }


def _kept_weaves(children: list[ResolvedChild]) -> dict[str, ResolvedChild]:
    """A loom's weaves by name; of two with one name hydration keeps the first (``C350``)."""
    kept: dict[str, ResolvedChild] = {}
    for weave in children:
        kept.setdefault(child_name(weave), weave)
    return kept


def hydrate_resolved(resolved: ResolvedConfig) -> tuple[ResolvedDocument, list[Diagnostic]]:
    """Hydrate a resolved thread, weave, or loom and the children it pulls in.

    Hydration consumes ``resolved``: child dicts in ``resolved.data`` are
    prepared in place, so hydrate each resolved config once.

    Args:
        resolved: The output of :func:`resolve_config` for a component config.

    Returns:
        ``(document, warnings)``: the resolved config tree, and the load
        warnings in emission order.

    Raises:
        ModelValidationError: If the config or any child fails model validation.
    """
    lookup_warnings: list[Diagnostic] = []
    project_scope = resolved.project_scope or ScopeRegistries()
    if resolved.config_type == "thread":
        # A standalone thread sees its own lookups over the project's at run time
        check_resolve_lookups(
            resolved.data,
            project_scope.lookups,
            resolved.location,
            resolved.config_name,
            lookup_warnings,
            standalone=True,
        )
        check_column_set_references(
            resolved.data,
            project_scope.column_sets,
            resolved.location,
            resolved.config_name,
            lookup_warnings,
            standalone=True,
        )
    try:
        model = hydrate_model(resolved.data, resolved.config_type, resolved.location)
    except ModelValidationError as exc:
        if resolved.tiers:
            exc.diagnostics = attribute_to_defaults(exc.diagnostics, resolved.tiers, resolved.data)
        raise
    root = resolved.project_root
    if isinstance(model, Thread):
        bind_thread_warp(model, resolved.location, root)
    weaves, threads = hydrate_children(
        resolved.config_type,
        resolved.data,
        resolved.children,
        resolved.location,
        resolved.config_name,
        prepare=lambda child_dict: resolve_source_paths(child_dict, root),
        warnings=lookup_warnings,
        bind=lambda thread, source: bind_thread_warp(thread, root.sibling(source), root),
        outer=project_scope,
    )

    warnings = list(resolved.warnings)
    # Span composition needs hydrated models (model_fields_set): a weave's
    # explicit spans: true under a loom whose spans are off is a no-op.
    if isinstance(model, Loom):
        warnings.extend(
            trace_composition_diagnostics(
                resolve_effective_telemetry(resolved.project_telemetry, model.telemetry),
                {name: w.telemetry for name, w in weaves.items()},
            )
        )

    warnings.extend(lookup_warnings)

    document = _assemble_document(resolved, model, weaves, threads)
    document = replace(
        document, connection_bindings=connection_bindings(document, _authored_connections(resolved))
    )
    places = _authored_places(resolved)
    warnings.extend(
        raise_or_record(
            undefined_connection_diagnostics(document, places)
            + mixed_form_diagnostics(document, places),
            file=str(resolved.location),
        )
    )
    warnings.extend(fuse_write_diagnostics(document, places))
    warnings.extend(variant_warp_diagnostics(document))
    check_incremental(resolved, document, warnings)
    return document, warnings


def _authored_places(resolved: ResolvedConfig) -> AuthoredPlaces:
    """Where every config of the tree is written, by its path in the document tree."""
    top = str(resolved.location)
    own = resolved.own_threads
    nodes: dict[TreePath, AuthoredNode] = {
        (): AuthoredNode(top, (), resolved.data, own.get(()), resolved.tiers)
    }

    def add(name: str, child: ResolvedChild, outer: TreePath, enclosing: str) -> None:
        path, file = (*outer, name), child.source_path or enclosing
        nodes[path] = AuthoredNode(file, child.at, child.data, own.get(path), child.tiers)
        # Of two threads with one name, the tree keeps the last.
        for inner in child.children:
            add(child_name(inner), inner, path, file)

    if resolved.config_type == "loom":
        for name, weave in _kept_weaves(resolved.children).items():
            add(name, weave, (), top)
    else:
        for thread in resolved.children:
            add(child_name(thread), thread, (), top)
    return AuthoredPlaces(nodes)


def _authored_connections(resolved: ResolvedConfig) -> AuthoredIndex:
    """Every scope's connection bodies as written, keyed like their declarations."""
    index: dict[tuple[str | None, str], dict[str, Any]] = {}

    def add(file: str, at: tuple[str | int, ...], data: dict[str, Any] | None) -> None:
        connections = (data or {}).get("connections")
        if isinstance(connections, dict):
            for name, body in connections.items():
                if isinstance(body, dict):
                    index[(file, json_pointer((*at, "connections", name)))] = body

    def walk(nodes: list[ResolvedChild], enclosing: str) -> None:
        for node in nodes:
            file = node.source_path or enclosing
            add(file, node.at, node.authored)
            walk(node.children, file)

    if resolved.project is not None:
        project_file = str(resolved.project_root.join(PROJECT_FILE))
        for name, connection in (resolved.project.connections or {}).items():
            key = (project_file, json_pointer(("connections", name)))
            index[key] = connection.model_dump(exclude_unset=True)
    top = str(resolved.location)
    add(top, (), resolved.authored)
    walk(resolved.children, top)
    return index


def check_incremental(
    resolved: ResolvedConfig, document: ResolvedDocument, warnings: list[Diagnostic]
) -> None:
    """Run the incremental-load checks on every thread the config pulls in.

    Each thread is checked as the engine runs it (hydrated, after the
    cascade), except that the ``${param.*}`` rule reads its steps and
    sources as written, before substitution.

    Raises:
        ConfigError: For an incremental setting that can never run, naming
            the thread and the file it is written in.
    """
    for thread, authored in _threads_with_authored(resolved, document):
        model = thread.model
        if not isinstance(model, Thread) or model.load is None or model.load.mode == "full":
            continue
        errors, advisories = partition_diagnostics(incremental_thread_diagnostics(model, authored))
        if errors:
            located = in_thread(errors, thread.name, file=thread.source_ref or None)
            raise ConfigError(
                "; ".join(d.message for d in located),
                file_path=thread.source_ref,
                diagnostics=located,
            )
        warnings.extend(in_thread(advisories, thread.name))


def _threads_with_authored(
    resolved: ResolvedConfig, document: ResolvedDocument
) -> list[tuple[ResolvedDocument, dict[str, Any] | None]]:
    """Each thread node of the tree with its dict as written."""
    if document.kind == "thread":
        return [(document, resolved.authored)]
    if document.kind == "weave":
        weaves = [(document, resolved.children)]
    else:
        weave_nodes = _kept_weaves(resolved.children)
        weaves = [
            (weave, weave_nodes[name].children)
            for name, weave in document.children.items()
            if name in weave_nodes
        ]
    pairs: list[tuple[ResolvedDocument, dict[str, Any] | None]] = []
    for weave, nodes in weaves:
        by_name = {child_name(node): node for node in nodes}
        pairs.extend(
            (thread, by_name[name].authored)
            for name, thread in weave.children.items()
            if name in by_name
        )
    return pairs


def _assemble_document(
    resolved: ResolvedConfig,
    model: Thread | Weave | Loom,
    weaves: dict[str, Weave],
    threads: dict[str, dict[str, Thread]],
) -> ResolvedDocument:
    """Build the document tree from the hydrated models and the resolved children.

    Children are paired with the parent's typed entries by effective name;
    a child a collecting load skipped after it failed gets no node.
    """
    top_file = str(resolved.location)

    def thread_docs(
        weave: Weave, by_name: dict[str, Thread], nodes: list[ResolvedChild], enclosing: str
    ) -> dict[str, ResolvedDocument]:
        node_by_name = {child_name(node): node for node in nodes}
        docs: dict[str, ResolvedDocument] = {}
        for entry in weave.threads:
            name = entry.effective_name
            thread, node = by_name.get(name), node_by_name.get(name)
            if thread is None or node is None:
                continue  # skipped by a collecting load after it failed
            provenance = Provenance.of(node.provenance, node.declarations)
            _bind_setting_sources(thread, provenance)
            docs[name] = ResolvedDocument(
                model=thread,
                kind="thread",
                name=name,
                entry=EntryMeta.from_entry(entry),
                source_ref=node.source_path or enclosing,
                provenance=provenance,
            )
        return docs

    children: dict[str, ResolvedDocument] = {}
    if isinstance(model, Weave):
        children = thread_docs(
            model, threads.get(resolved.config_name, {}), resolved.children, top_file
        )
    elif isinstance(model, Loom):
        weave_nodes = _kept_weaves(resolved.children)
        for entry in model.weaves:
            name = entry.effective_name
            weave, node = weaves.get(name), weave_nodes.get(name)
            if weave is None or node is None:
                continue  # skipped by a collecting load after it failed
            weave_file = node.source_path or top_file
            children[name] = ResolvedDocument(
                model=weave,
                kind="weave",
                name=name,
                entry=EntryMeta.from_entry(entry),
                children=thread_docs(weave, threads.get(name, {}), node.children, weave_file),
                source_ref=weave_file,
                provenance=Provenance.of(node.provenance, node.declarations),
            )

    provenance = Provenance.of(resolved.provenance, resolved.declarations)
    if isinstance(model, Thread):
        _bind_setting_sources(model, provenance)
    return ResolvedDocument(
        model=model,
        kind=_KINDS[type(model)],
        name=resolved.config_name,
        children=children,
        source_ref=top_file,
        project=resolved.project,
        project_root=str(resolved.project_root),
        project_scope=resolved.project_scope,
        project_connections=resolved.project_connections,
        project_telemetry=resolved.project_telemetry,
        provenance=provenance,
    ).with_scopes()


def _bind_setting_sources(thread: Thread, provenance: Provenance) -> None:
    """Tell a thread where its cascading ``target`` settings were declared."""
    thread.bind_setting_sources({name: at.label for name, at in provenance.policies.items()})


def _auto_warp_read_only(thread: Thread, thread_dir: ConfigSource) -> ConfigError:
    """The C493 error for ``warp_mode: auto`` in a project the engine can't write to."""
    message = (
        f"Thread '{thread.name}' sets warp_mode: auto, but its project is a {thread_dir.kind} "
        "source the engine can't write the warp file to"
    )
    return ConfigError(
        message,
        diagnostics=[
            diagnostic(
                "C493",
                message,
                pointer="/target/warp_mode",
                hint="Run the project from a writable local folder, or remove warp_mode: auto "
                "(drift.columns: add works without it).",
                origin=__name__,
            )
        ],
    )


def bind_thread_warp(thread: Thread, thread_file: ConfigSource, root: ConfigSource) -> None:
    """Resolve a thread's warp from its file's directory and the project root.

    An explicit ``target.warp`` is searched by name; with no ``target.warp``
    a warp named after the target is discovered; ``warp: false`` binds none.

    The warp search runs at load so a missing explicit warp fails before any
    data is read, and so the engine never has to guess config locations
    from the target path.

    Args:
        thread: The hydrated thread; receives a :class:`WarpBinding`.
        thread_file: The thread's config file (the enclosing file for inline
            threads).
        root: The project root.

    Raises:
        ConfigError: If an explicit ``target.warp`` cannot be found, or the
            thread asks for an auto-generated warp (``warp_mode: auto``) in a
            project the engine can't write to (C493).
    """
    thread_dir = thread_file.parent
    found = None
    with attribute_errors(thread_file):
        if thread.target.warp_mode == "auto" and not thread_dir.writable:
            raise _auto_warp_read_only(thread, thread_dir)
        if isinstance(thread.target.warp, str):
            found = find_warp(thread.target.warp, thread_dir, root)
        elif thread.target.warp is None:
            found = discover_warp(thread.target, thread_dir, root)
    thread.bind_warp(
        WarpBinding(
            warp=found[0] if found else None,
            warp_file=str(found[1]) if found else None,
            thread_dir=str(thread_dir),
            writable=thread_dir.writable,
        )
    )


def load_resolved_config(
    location: ConfigSource,
    *,
    runtime_params: dict[str, Any] | None = None,
    project_root: ConfigSource | None = None,
    fabric_context: dict[str, Any] | None = None,
    project: Project | None = None,
    strict_params: bool | None = None,
) -> tuple[ResolvedDocument, list[Diagnostic]]:
    """Load a typed thread, weave, or loom file with its resolved children.

    The engine-facing entry point: ``Context`` calls it with its project root
    and Fabric context. Errors name the file they were found in; every
    problem in the project is raised together in one error. Warnings are
    returned, not logged.

    Args:
        location: The config file (``.thread``, ``.weave``, or ``.loom``).
        runtime_params: Runtime parameter overrides.
        project_root: Root for child references and Source paths. Defaults to
            the nearest folder above the file holding ``weevr.yaml``, else
            the file's directory.
        fabric_context: The Fabric values for ``${fabric.x}``; ``None`` when
            the load has none (each reference is then left in place, ``P113``).
            See :func:`load_resolved`.
        project: The ``project_root``'s project document, when the caller
            already loaded it.
        strict_params: Overrides every document's ``strict_params:``; see
            :func:`load_resolved`.

    Returns:
        ``(document, warnings)``: the resolved config tree and the load
        warnings.
    """
    with collecting(), attribute_errors(location):
        return hydrate_resolved(
            resolve_config(
                location,
                runtime_params=runtime_params,
                project_root=project_root,
                fabric_context=fabric_context,
                require_typed_extension=True,
                project=project,
                strict_params=strict_params,
            )
        )


def collect_resolved_config(
    location: ConfigSource,
    *,
    runtime_params: dict[str, Any] | None = None,
    project_root: ConfigSource | None = None,
    fabric_context: dict[str, Any] | None = None,
    project: Project | None = None,
    strict_params: bool | None = None,
) -> tuple[ResolvedDocument | None, list[Diagnostic], list[Diagnostic]]:
    """Load like :func:`load_resolved_config`, returning problems instead of raising.

    For validate mode, which reports every problem. Files that fail are left
    out of the tree; the rest load as usual.

    Args:
        location: The config file (``.thread``, ``.weave``, or ``.loom``).
        runtime_params: Runtime parameter overrides.
        project_root: Root for child references and Source paths. Defaults to
            the nearest folder above the file holding ``weevr.yaml``, else
            the file's directory.
        fabric_context: The Fabric values for ``${fabric.x}``; ``None`` when
            the load has none (each reference is then left in place, ``P113``).
            See :func:`load_resolved`.
        project: The ``project_root``'s project document, when the caller
            already loaded it.
        strict_params: Overrides every document's ``strict_params:``; see
            :func:`load_resolved`.

    Returns:
        ``(document, warnings, errors)``: the tree, ``None`` when the file
        itself failed; the load warnings; and the error diagnostics, ordered
        by file and position.
    """
    errors: list[ConfigError] = []
    loaded: tuple[ResolvedDocument, list[Diagnostic]] | None = None
    with collecting(into=errors), attribute_errors(location):
        loaded = hydrate_resolved(
            resolve_config(
                location,
                runtime_params=runtime_params,
                project_root=project_root,
                fabric_context=fabric_context,
                require_typed_extension=True,
                project=project,
                strict_params=strict_params,
            )
        )
    found = diagnostics_of(errors)
    if loaded is None:
        return None, [], found
    return loaded[0], loaded[1], found


def load_resolved(
    path: str | Path | ConfigSource,
    runtime_params: dict[str, Any] | None = None,
    project_root: Path | ConfigSource | None = None,
    *,
    strict_params: bool | None = None,
    fabric_context: dict[str, Any] | None = None,
) -> Any:  # weevr.result.LoadedConfig; importing it here would close an import cycle
    """Load a thread, weave, or loom with its resolved child threads and weaves.

    Runs the same load as :func:`load_config` and ``Context.load`` — params,
    variables, references, the inheritance cascade, ``foreach`` expansion,
    and model validation of every child — without Spark. Use it to inspect or
    plan a config: the result exposes the hydrated model, each weave's
    threads, the load warnings, and the execution plan.

    Only ``.thread``, ``.weave``, and ``.loom`` files are accepted.

    Args:
        path: The config file. Local paths are wrapped automatically; remote
            URIs must be supplied as a :class:`~weevr.config.remote.RemoteSource`.
        runtime_params: Optional runtime parameter overrides.
        project_root: The project directory. Child references, relative
            file-Source paths, and ``qualified_key`` resolve against it. When
            omitted, the nearest folder above the file holding ``weevr.yaml``
            is the root; with none, the file's directory is, and the result's
            ``project`` is ``None``.
        strict_params: Overrides every document's ``strict_params:`` and the
            project's. ``True`` fails the load on a ``${param.x}`` no
            declaration in its chain covers (``P120``) and on a runtime param
            nothing declares or references (``P121``); ``False`` keeps both
            warnings even where a document sets ``strict_params: true``.
            ``None`` (the default) leaves each document's setting, most
            specific wins; a document that sets none inherits, at the root
            from ``weevr.yaml``'s ``strict_params``, and absent everywhere is
            lenient.
        fabric_context: The Fabric values ``${fabric.x}`` resolves from, keyed
            ``workspace_id``, ``lakehouse_id`` and ``workspace_name`` (a
            ``fabric.`` prefix is accepted). ``None`` (the default) means no
            Fabric context: each ``${fabric.x}`` without a ``:-`` default is
            left in place and warns ``P113``, an error under strict params. A
            mapping, even an empty one, is the context: a key it lacks or
            maps to ``None`` fails ``P110``. ``Context`` always passes the
            values of its Spark session. Runtime params never supply them.

    Returns:
        A :class:`~weevr.result.LoadedConfig` with ``model``, ``document``
        (the resolved config tree), ``project`` and ``project_root``,
        ``warnings``, and ``execution_plan``.
        Warnings are also logged on the ``weevr.config`` logger.

    Raises:
        ConfigError: Unsupported extension or a name/filename mismatch, plus
            every error :func:`load_config` raises.
    """
    # Imported here, not at module level: weevr.result reaches the engine
    # wheel's weevr.engine package, which needs weevr.config fully imported.
    from weevr.result import LoadedConfig, with_derived_load_warnings

    if project_root is None or isinstance(project_root, ConfigSource):
        root = project_root
    else:
        root = LocalSource(Path(project_root))
    document, warnings = load_resolved_config(
        make_source(path),
        runtime_params=runtime_params,
        project_root=root,
        fabric_context=fabric_context,
        strict_params=strict_params,
    )
    warnings = with_derived_load_warnings(document, warnings)
    for warning in render_diagnostics(warnings):
        logger.warning(warning)
    return LoadedConfig.from_document(document, warnings)


_LOOKUPS: TypeAdapter[dict[str, Lookup]] = TypeAdapter(dict[str, Lookup])
_COLUMN_SETS: TypeAdapter[dict[str, ColumnSet]] = TypeAdapter(dict[str, ColumnSet])
_CONNECTIONS: TypeAdapter[dict[str, OneLakeConnection]] = TypeAdapter(dict[str, OneLakeConnection])
_TELEMETRY: TypeAdapter[TelemetryConfig] = TypeAdapter(TelemetryConfig)


class ProjectLayers(NamedTuple):
    """What a project's ``weevr.yaml`` contributes to a load, its blocks resolved in its scope.

    Attributes:
        tier: The cascade tier from its ``defaults``, ``audit_templates`` and
            ``connections``; ``None`` when it declares none of them.
        registries: The registry layer from its ``lookups`` and
            ``column_sets``; ``None`` when it declares neither.
        connections: Its connections, hydrated; ``None`` when it declares none.
        declarations: Where each block entry is declared in ``weevr.yaml``;
            ``None`` with no project.
        telemetry: Its ``telemetry:`` block, hydrated; ``None`` when it
            declares none.
    """

    tier: CascadeTier | None = None
    registries: ScopeRegistries | None = None
    connections: dict[str, OneLakeConnection] | None = None
    declarations: dict[str, dict[str, RegistryDeclaration]] | None = None
    telemetry: TelemetryConfig | None = None


def _project_layers(
    project: Project | None,
    project_file: ConfigSource | None,
    walk: WalkState,
    root: ConfigSource,
) -> ProjectLayers:
    """The project's cascade tier and registry layer, its blocks resolved in its own scope.

    Its ``defaults`` are checked under ``weevr.yaml``, so a malformed block is
    reported there rather than against the config being loaded. Relative
    file paths in its lookups and column sets join ``root``, as a loom's do.

    Returns:
        The project's layers (:class:`ProjectLayers`); every field ``None``
        with no project.
    """
    if project is None or project_file is None:
        return ProjectLayers()
    file = str(project_file)
    with attribute_errors(project_file):
        blocks = walk.project_tier(project, file)
        check_defaults_shape(blocks.get("defaults"), "project")
    resolve_source_paths(blocks, root)
    tier = None
    if blocks.keys() & {"defaults", "audit_templates", "connections"}:
        tier = CascadeTier(
            "project",
            defaults=blocks.get("defaults"),
            audit_templates=blocks.get("audit_templates"),
            connections=blocks.get("connections"),
            file=file,
        )
    lookups = _project_block(blocks, "lookups", _LOOKUPS, file)
    column_sets = _project_block(blocks, "column_sets", _COLUMN_SETS, file)
    registries = None
    if lookups or column_sets:
        registries = ScopeRegistries(lookups=lookups or None, column_sets=column_sets or None)
    connections = _project_block(blocks, "connections", _CONNECTIONS, file)
    declarations = layer_declarations(None, "project", file, blocks)
    telemetry = _project_block(blocks, "telemetry", _TELEMETRY, file)
    return ProjectLayers(tier, registries, connections or None, declarations, telemetry)


def _project_block[V](
    blocks: dict[str, Any], block: str, adapter: TypeAdapter[V], file: str
) -> V | None:
    """Hydrate one resolved project block; ``None`` when the project has none.

    Raises:
        ModelValidationError: A substituted value the block's model rejects,
            reported under ``weevr.yaml``.
    """
    body = blocks.get(block)
    if body is None:
        return None
    try:
        return adapter.validate_python(body)
    except ValidationError as exc:
        raise ModelValidationError(
            f"Project {block} failed validation: {exc}",
            cause=exc,
            file_path=file,
            diagnostics=place_all(
                from_validation_error(exc, body, file=file), file, body, (block,)
            ),
        ) from exc


def _tier(
    level: str, data: dict[str, Any], file: str | None = None, at: tuple[str | int, ...] = ()
) -> CascadeTier:
    """The cascade tier a loom's or weave's resolved dict contributes, written at ``file``."""
    return CascadeTier(
        level,
        defaults=data.get("defaults"),
        audit_templates=data.get("audit_templates"),
        connections=data.get("connections"),
        file=file,
        at=at,
    )


def _record_declarations(
    config_type: str,
    data: dict[str, Any],
    children: list[ResolvedChild],
    file: str,
    project: Mapping[str, Mapping[str, RegistryDeclaration]] | None,
) -> Mapping[str, Mapping[str, RegistryDeclaration]]:
    """Record where each registry entry and ``defaults:`` key every node sees is declared.

    Walks the tiers in the cascade's order (project, loom, weave, thread),
    each layering its own declarations over the enclosing scope's. Sets each
    child's ``declarations``; an inline child points into the file holding it.

    Returns:
        The top-level config's declarations; empty for a config that is not
        a thread, weave or loom.
    """
    if config_type not in ("loom", "weave", "thread"):
        return {}
    top = layer_declarations(project, config_type, file, data)

    def threads(
        nodes: list[ResolvedChild],
        outer: Mapping[str, Mapping[str, RegistryDeclaration]],
        enclosing: str,
    ) -> None:
        # An inline thread's ``at`` is its full position in the enclosing file.
        for thread in nodes:
            thread.declarations = layer_declarations(
                outer, "thread", thread.source_path or enclosing, thread.data, thread.at
            )

    if config_type == "loom":
        for weave in children:
            weave_file = weave.source_path or file
            weave.declarations = layer_declarations(top, "weave", weave_file, weave.data, weave.at)
            threads(weave.children, weave.declarations, weave_file)
    elif config_type == "weave":
        threads(children, top, file)
    return top


def _apply_cascade(
    config_type: str,
    data: dict[str, Any],
    children: list[ResolvedChild],
    project_tier: CascadeTier | None = None,
    file: str | None = None,
) -> tuple[dict[str, Any], tuple[CascadeTier, ...]]:
    """Cascade project, loom and weave defaults and registries into each thread's dict.

    A referenced weave's ``defaults`` are checked under its own file, so a
    malformed block is reported there rather than against the loom. A
    standalone thread is cascaded under the project's tier alone, or under
    none, so its own audit settings apply the same either way. Each thread
    keeps the tiers it was cascaded under (``ResolvedChild.tiers``), so a
    problem with a value a tier supplied can be reported where it was written.

    Args:
        config_type: The loaded config's kind.
        data: The loaded config's resolved dict.
        children: Its resolved children.
        project_tier: The project's tier, if any.
        file: The loaded config's file.

    Returns:
        ``data`` (cascaded itself when it is a thread) and, for a thread, the
        tiers it was cascaded under.
    """
    outer = [] if project_tier is None else [project_tier]
    if config_type == "loom":
        for weave in children:
            if weave.source_path is not None:
                with attribute_errors(weave.source_path):
                    check_defaults_shape(weave.data.get("defaults"), "weave")
            weave_tier = _tier("weave", weave.data, weave.source_path or file, weave.at)
            tiers = (*outer, _tier("loom", data, file), weave_tier)
            for thread in weave.children:
                thread.data = apply_tiers(tiers, thread.data)
                thread.tiers = tiers

    elif config_type == "weave":
        tiers = (*outer, _tier("weave", data, file))
        for thread in children:
            thread.data = apply_tiers(tiers, thread.data)
            thread.tiers = tiers

    elif config_type == "thread":
        return apply_tiers(outer, data), tuple(outer)
    return data, ()


def check_dimension_overrides(
    config_type: str,
    resolved: dict[str, Any],
    children: list[ResolvedChild],
    location: ConfigSource,
) -> None:
    """Reject forbidden write/keys fields on dimension threads, from pre-cascade dicts.

    Raises:
        ConfigError: Naming the field and the thread's own file (the enclosing
            file for an inline thread).
    """
    for thread, thread_file, at in _thread_dicts(config_type, resolved, children, str(location)):
        errors = [d for d in dimension_override_diagnostics(thread) if d.is_error]
        if errors:
            located = fill_lines(
                [
                    replace(
                        d,
                        file=thread_file,
                        node=thread.get("name") or None,
                        pointer=json_pointer(at + parse_pointer(d.resolved_path or "")),
                    )
                    for d in errors
                ],
                thread_file,
            )
            raise ConfigError(
                "; ".join(d.message for d in located),
                file_path=thread_file,
                diagnostics=located,
            )


def check_target_settings(
    config_type: str,
    resolved: dict[str, Any],
    children: list[ResolvedChild],
    tiers: tuple[CascadeTier, ...],
    declarations: Mapping[str, Mapping[str, RegistryDeclaration]],
    location: ConfigSource,
) -> None:
    """Reject ``write`` and ``target`` settings that clash, after the cascade.

    Covers merge-only ``write`` settings on a thread that doesn't merge, rejecting
    rows on a merge that deletes unmatched ones, and ``storage`` settings.

    Args:
        config_type: The loaded config's kind.
        resolved: Its cascaded dict.
        children: Its cascaded children.
        tiers: The tiers a standalone thread was cascaded under.
        declarations: Where a standalone thread's settings were declared.
        location: The loaded config.

    Raises:
        ConfigError: Naming each setting and the file it is written in: the
            thread's, or that of the ``defaults:`` block it was inherited from.
    """
    if config_type == "loom":
        nodes = [thread for weave in children for thread in weave.children]
    else:
        nodes = children if config_type == "weave" else []
    owners = [(child_name(node), node.tiers, node.declarations) for node in nodes]
    if config_type == "thread":
        owners = [(resolved.get("name") or location.stem, tiers, declarations)]
    every_tier = [tier for _, inherited, _ in owners for tier in inherited]
    misplaced = own_setting_diagnostics(every_tier)
    if misplaced:
        file = misplaced[0].file or str(location)
        raise_or_record(fill_lines(misplaced, file), file=file)
    threads = _thread_dicts(config_type, resolved, children, str(location))
    for (thread, thread_file, at), (name, inherited, declared) in zip(threads, owners, strict=True):
        problems = [
            *merge_setting_diagnostics(thread),
            *write_scope_diagnostics(thread),
            *rejected_row_diagnostics(thread),
            *storage_diagnostics(thread, declared.get(POLICIES_BLOCK)),
        ]
        found = in_thread(problems, name, file=thread_file)
        placed = place_all(found, thread_file, thread, at)
        raise_or_record(attribute_to_defaults(placed, inherited, thread), file=thread_file)


def collect_execution_warnings(
    config_type: str,
    resolved: dict[str, Any],
    children: list[ResolvedChild],
    location: ConfigSource,
    *,
    project_tier: CascadeTier | None = None,
) -> list[Diagnostic]:
    """Gather the scope warnings of execution and telemetry settings from pre-cascade dicts.

    Covers the project's ``defaults`` too: ``C490``/``C491`` for execution
    settings at thread scope, and ``C494`` for telemetry settings below the
    scope that applies them.
    """
    defaults_by_scope: list[tuple[str, dict[str, Any] | None]] = []
    if project_tier is not None:
        defaults_by_scope.append(("project", project_tier.defaults))
    if config_type == "loom":
        loom_label = f"loom '{resolved.get('name') or '(unnamed)'}'"
        defaults_by_scope.append((loom_label, resolved.get("defaults")))
        for i, weave in enumerate(children):
            weave_label = f"weave '{weave.data.get('name') or f'#{i}'}'"
            defaults_by_scope.append((weave_label, weave.data.get("defaults")))
    elif config_type == "weave":
        weave_label = f"weave '{resolved.get('name') or '(unnamed)'}'"
        defaults_by_scope.append((weave_label, resolved.get("defaults")))

    top = str(location)
    threads = _thread_dicts(config_type, resolved, children, top)
    weaves = []
    if config_type == "loom":
        weaves = [(weave.data, weave.source_path or top, weave.at) for weave in children]
    nested = threads if config_type != "thread" else []
    return [
        *execution_scope_diagnostics(defaults_by_scope, [data for data, _, _ in threads]),
        *telemetry_scope_diagnostics(weaves, nested),
    ]


def _thread_dicts(
    config_type: str,
    resolved: dict[str, Any],
    children: list[ResolvedChild],
    enclosing: str,
) -> list[tuple[dict[str, Any], str, tuple[str | int, ...]]]:
    """Every thread dict a config pulls in, with its file and where it sits there.

    The file is the thread's own, else the referenced weave file that holds
    it inline, else ``enclosing`` (the top-level config). The position is
    empty for a thread in its own file, else the path to the inline thread
    (through an inline weave, when the weave is inline too).
    """
    if config_type == "loom":
        return [
            (
                thread.data,
                thread.source_path or weave.source_path or enclosing,
                () if thread.source_path else thread.at,
            )
            for weave in children
            for thread in weave.children
        ]
    if config_type == "weave":
        return [
            (thread.data, thread.source_path or enclosing, () if thread.source_path else thread.at)
            for thread in children
        ]
    return [(resolved, enclosing, ())]


def compute_qualified_key(file_path: ConfigSource, project_root: ConfigSource) -> str:
    """Return ``file_path`` expressed relative to ``project_root``.

    Falls back to the absolute string when the file lies outside the
    project root.
    """
    if isinstance(file_path, LocalSource) and isinstance(project_root, LocalSource):
        try:
            rel = file_path.path.resolve().relative_to(project_root.path.resolve())
            return str(rel)
        except (OSError, ValueError):
            return str(file_path)
    if type(file_path) is type(project_root) and not isinstance(file_path, LocalSource):
        file_str = str(file_path)
        root_str = str(project_root).rstrip("/")
        if file_str.startswith(root_str + "/"):
            return file_str[len(root_str) + 1 :]
        return file_str
    return str(file_path)


def _relative_data_path_in_memory(path: str) -> ConfigError:
    """The C314 error for a relative data path in a project loaded from memory."""
    message = (
        f"Relative file path '{path}' can't be resolved: the project was loaded from memory "
        "and has no folder"
    )
    return ConfigError(
        message,
        diagnostics=[
            diagnostic(
                "C314",
                message,
                hint="Give an absolute path or URI, or read the data through an alias or a "
                "connection.",
                origin=__name__,
            )
        ],
    )


def resolve_source_paths(
    config_dict: dict[str, Any],
    project_root: ConfigSource | Path | str,
) -> None:
    """Resolve relative source file paths against the project root.

    Modifies the config dict in place, prepending the project root to
    any relative ``path`` values in file-based sources (csv, json,
    parquet): the entries under ``sources``, the ``source`` of
    each entry under ``lookups``, and the ``source`` of each YAML entry
    under ``column_sets``. Absolute paths and URIs are left as they are.

    Args:
        config_dict: Thread, weave, or loom configuration dict
            (pre-hydration).
        project_root: Resolved project root. Accepts a
            :class:`ConfigSource`, :class:`pathlib.Path`, or string
            for backward compatibility with internal callers.
    """
    # Normalize legacy Path/str inputs into ConfigSource form so the
    # join logic only has one branch. Strings that look like URIs are
    # left as plain strings — only the local Path branch needs the FUSE
    # post-processing below.
    if isinstance(project_root, ConfigSource):
        location: ConfigSource | None = project_root
        legacy_str_root: str | None = None
    elif isinstance(project_root, Path):
        location = LocalSource(project_root)
        legacy_str_root = None
    else:
        # Plain string — preserve the original abfss-style concat path
        # for callers that still hand in a raw URI string.
        location = None
        legacy_str_root = project_root

    source_cfgs: list[Any] = []
    sources = config_dict.get("sources")
    if isinstance(sources, dict):
        source_cfgs.extend(sources.values())
    lookups = config_dict.get("lookups")
    if isinstance(lookups, dict):
        source_cfgs.extend(
            lookup_cfg.get("source")
            for lookup_cfg in lookups.values()
            if isinstance(lookup_cfg, dict)
        )
    # Only a YAML column set has a path; Delta ones name a table and are skipped below.
    column_sets = config_dict.get("column_sets")
    if isinstance(column_sets, dict):
        source_cfgs.extend(
            column_set_cfg.get("source")
            for column_set_cfg in column_sets.values()
            if isinstance(column_set_cfg, dict)
        )

    for source_cfg in source_cfgs:
        if not isinstance(source_cfg, dict):
            continue
        path = source_cfg.get("path")
        # Only string paths are joined; any other type fails model validation.
        if not isinstance(path, str):
            continue
        # Skip already-absolute paths and URIs
        if os.path.isabs(path) or "://" in path:
            continue

        if location is not None:
            if location.kind == "in_memory":
                raise _relative_data_path_in_memory(path)
            # A path under the Fabric mount (/lakehouse/default/...) stays as
            # is: the engine resolves mount paths when it reads, the same way
            # for every source, lookup, column set, target and export.
            source_cfg["path"] = str(location.join(path))
        else:
            assert legacy_str_root is not None
            source_cfg["path"] = f"{legacy_str_root.rstrip('/')}/{path}"
