"""Scoped variable resolution: each config opens its param scope, each entry its child's.

A load walks its config tree carrying a :class:`WalkState`: the param scope
in force, the file being resolved, whether that scope is strict, and the
records the whole walk shares (bindings read, undeclared references, load
warnings), and the registry assets the config sees (:mod:`weevr.config.assets`).
:func:`resolve_config_variables` resolves a config's ``${...}``
references with inline children in scopes of their own. :func:`enter_child`
is the one place a ``ref:`` entry's child scope is opened and its misfiring
pins reported, for both ``ref:`` weaves and ``ref:`` threads.
"""

from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import cached_property
from typing import Any

from weevr.config.assets import (
    AssetKey,
    DeclaredAsset,
    declared_assets,
    upstream_readers,
    visible_assets,
)
from weevr.config.collect import errors_recorded, raise_or_record
from weevr.config.interpolation import (
    check_fabric_context,
    fabric_namespace,
    load_context,
    param_references,
    resolve_variables,
)
from weevr.config.interpolation_errors import ReferenceScope, param_name
from weevr.config.param_provenance import ParamProvenance, ParamTier, PinEntry
from weevr.config.params import (
    BindingReads,
    ParamScope,
    ScopePositions,
    UndeclaredParams,
    pin_warnings,
    unused_runtime_params,
)
from weevr.diagnostics import Diagnostic
from weevr.errors import VariableResolutionError
from weevr.model.connection import OneLakeConnection
from weevr.model.project import Project

# Keys an entry carries about its place in the parent, not about the child's body.
WEAVE_ENTRY_KEYS = frozenset({"name", "params", "condition"})
THREAD_ENTRY_KEYS = frozenset({"name", "as", "params", "dependencies", "condition"})

PROJECT_TIER_BLOCKS = frozenset(
    {"connections", "audit_templates", "defaults", "lookups", "column_sets", "telemetry"}
)
"""The ``weevr.yaml`` blocks that are the outermost tier of the load cascade and registries."""


def has_inline_body(entry: Any, entry_keys: frozenset[str]) -> bool:
    """Whether a child entry carries an inline body: no ``ref`` and a key beyond ``entry_keys``."""
    return isinstance(entry, dict) and "ref" not in entry and bool(set(entry) - entry_keys)


def is_inline_weave(entry: Any) -> bool:
    """Whether a loom weave entry carries an inline weave body."""
    return has_inline_body(entry, WEAVE_ENTRY_KEYS)


def is_inline_thread(entry: Any) -> bool:
    """Whether a weave thread entry carries an inline thread body."""
    return has_inline_body(entry, THREAD_ENTRY_KEYS)


def strictness(document: Mapping[str, Any], inherited: bool, override: bool | None) -> bool:
    """Whether a document's scope is strict about params.

    The load's override wins; else the document's own ``strict_params:``,
    else the enclosing scope's setting. A ``strict_params`` that is not a bool
    is left for the model to reject and does not count.

    Args:
        document: The document (or inline body) opening the scope.
        inherited: The enclosing scope's setting; at the root, the project's
            ``strict_params`` (``False`` when unset or there is no project).
        override: The load's ``strict_params`` argument; ``None`` when not given.

    Returns:
        The scope's setting.
    """
    if override is not None:
        return override
    own = document.get("strict_params")
    return own if isinstance(own, bool) else inherited


_TIERS: dict[str, ParamTier] = {"loom": "loom", "weave": "weave", "thread": "thread"}


def param_tier(kind: str) -> ParamTier | None:
    """The tier declarations in a config of ``kind`` record; ``None`` for other kinds."""
    return _TIERS.get(kind)


Position = tuple[str | None, tuple[str | int, ...]]
"""A config's place in a load: its file and where it sits in that file."""


class ScopeFallbacks:
    """The names each config read through a ``${param.x:-d}`` fallback.

    Kept by the config's position (file and place in it), so every walk state
    of one config adds to the same names, and a scope opened again for the
    same config reads them back. A file pulled in twice (two ``as`` entries)
    shares one record: both read the same references, and each scope keeps
    only the names it leaves unbound (:meth:`ParamScope.provenance`).
    """

    def __init__(self) -> None:
        """Start with no fallback read."""
        self._by_position: dict[Position, set[str]] = {}

    def note(self, position: Position, names: set[str]) -> None:
        """Record that references in the config at ``position`` read ``names`` by fallback."""
        if names:
            self._by_position.setdefault(position, set()).update(names)

    def provenance(self, scope: ParamScope, position: Position) -> Mapping[str, ParamProvenance]:
        """The param provenance of the config at ``position``, in ``scope``.

        Args:
            scope: The config's param scope.
            position: The config's file and where it sits in that file.

        Returns:
            ``scope``'s provenance, its fallback reads included.
        """
        return scope.provenance(sorted(self._by_position.get(position, ())))


@dataclass(frozen=True, eq=False)
class WalkState:
    """What one config's resolution carries down the walk.

    A child gets its own state from :meth:`inline` or :meth:`in_file`; the
    shared records are the same objects in every state of one load. Frozen
    means a state's fields can't be rebound; the records they hold are
    mutable and shared by design, so states compare by identity.

    Attributes:
        scope: The param scope in force.
        file: The file being resolved; ``None`` when unknown.
        strict: Whether the scope is strict (:func:`strictness`): undeclared
            references and unused runtime params are errors rather than
            warnings.
        strict_override: The load's ``strict_params`` argument, which beats
            every document; ``None`` when not given.
        runtime_params: The invoker's runtime params.
        fabric_context: The load's Fabric values for ``${fabric.x}``;
            ``None`` when it has none (:func:`fabric_namespace`). The same for
            every config of the load.
        reads: The bindings the load read, shared by the whole walk.
        undeclared: Undeclared references found, shared by the whole walk.
        warnings: Load warnings found, shared by the whole walk.
        fallbacks: Fallback reads by config position, shared by the whole walk.
        assets: The registry assets this config sees, by kind and name: its
            own declarations over every enclosing config's (a lower
            declaration shadows a higher one of the same kind and name).
        trail: The files from the load's root down to :attr:`file`.
        at: Where this config sits in :attr:`file`; empty for a config in
            its own file.
        defaults: The ``defaults:`` blocks of this config and every enclosing
            one, the nearest's keys winning.
    """

    scope: ParamScope
    file: str | None = None
    strict: bool = False
    strict_override: bool | None = None
    runtime_params: Mapping[str, Any] | None = None
    fabric_context: Mapping[str, Any] | None = None
    reads: BindingReads = field(default_factory=BindingReads)
    undeclared: UndeclaredParams = field(default_factory=UndeclaredParams)
    warnings: list[Diagnostic] = field(default_factory=list)
    fallbacks: ScopeFallbacks = field(default_factory=ScopeFallbacks)
    assets: Mapping[AssetKey, DeclaredAsset] = field(default_factory=dict)
    trail: tuple[str, ...] = ()
    defaults: Mapping[str, Any] = field(default_factory=dict)
    at: tuple[str | int, ...] = ()

    @classmethod
    def start(
        cls,
        document: Mapping[str, Any],
        *,
        file: str | None,
        kind: str,
        runtime_params: Mapping[str, Any] | None = None,
        fabric_context: Mapping[str, Any] | None = None,
        strict_override: bool | None = None,
        project: Project | None = None,
        project_file: str | None = None,
    ) -> "WalkState":
        """The state at the root of a load: the root config's scope opened.

        The project's params are the outermost tier of the root scope's
        specs, and its ``strict_params`` is what the root inherits.

        Args:
            document: The root config; its ``params:`` declare the root scope
                and its ``strict_params`` applies.
            file: The root config's file.
            kind: The root config's kind, recorded on its declarations.
            runtime_params: The invoker's runtime params, bound above the root.
            fabric_context: Fabric environment values.
            strict_override: The load's ``strict_params`` argument.
            project: The project document; ``None`` when the load has none.
            project_file: The project's ``weevr.yaml``.

        Returns:
            The root state, with fresh shared records.

        Raises:
            ConfigSchemaError: See :meth:`ParamScope.child`.
        """
        reads = BindingReads()
        project_specs = None if project is None else project.params
        scope = ParamScope.root(
            runtime_params, project_specs, project_file=project_file
        ).open_child(document.get("params"), file=file, reads=reads, tier=param_tier(kind))
        # A project declaration counts as use of its binding, as a document's does.
        for name in project_specs or {}:
            binding = scope.bindings.get(name)
            if binding is not None:
                reads.note(name, binding)
        project_strict = project is not None and project.strict_params is True
        written = project_blocks(project)
        return cls(
            scope=scope,
            file=file,
            strict=strictness(document, project_strict, strict_override),
            strict_override=strict_override,
            runtime_params=runtime_params,
            fabric_context=fabric_context,
            reads=reads,
            assets=visible_assets(declared_assets(written, project_file), document, file),
            trail=() if file is None else (file,),
            defaults=_layered_defaults(_layered_defaults({}, written), document),
        )

    def project_tier(
        self,
        project: Project | None,
        project_file: str | None,
        blocks: Collection[str] = PROJECT_TIER_BLOCKS,
    ) -> dict[str, Any]:
        """The project's cascading blocks, resolved in the project's own scope.

        A project block is a registry asset declared above the root, so its
        ``${param.x}`` references read the bindings at the project's scope:
        a runtime value over the project's default. A declaration of the same
        name in a document, or a pin on an entry below, never retargets it.
        Only the project params the blocks read are bound here, so a required
        one they don't read never fails the load at this scope.

        Args:
            project: The project document; ``None`` when the load has none.
            project_file: The project's ``weevr.yaml``.
            blocks: Which of the cascading blocks to resolve.

        Returns:
            The project's ``connections``, ``audit_templates``,
            ``defaults``, ``lookups``, ``column_sets`` and ``telemetry``
            that it declares (of ``blocks``), resolved; empty with no
            project.

        Raises:
            ConfigSchemaError: A required project param has no value, or a
                value its project spec's type rejects (:meth:`ParamScope.child`).
            VariableResolutionError: A reference in a block can't resolve.
        """
        written = project_blocks(project, blocks)
        if project is None or not written:
            return written
        read = set(param_references(written))
        specs = {name: spec for name, spec in (project.params or {}).items() if name in read}
        scope = ParamScope.root(self.runtime_params, specs, project_file=project_file)
        project_scope = scope.child(None, file=project_file, tier="project")
        state = replace(
            self,
            scope=project_scope,
            file=project_file,
            strict=strictness(
                {"strict_params": project.strict_params}, False, self.strict_override
            ),
            assets=declared_assets(written, project_file),
            trail=() if project_file is None else (project_file,),
            defaults=_layered_defaults({}, written),
            at=(),
        )
        return substitute(written, state)

    @property
    def provenance(self) -> Mapping[str, ParamProvenance]:
        """Where this config's params came from; complete once its references resolved."""
        return self.fallbacks.provenance(self.scope, (self.file, self.at))

    @cached_property
    def context(self) -> dict[str, Any]:
        """The load-time namespaces a reference in this scope reads."""
        return scope_context(self.scope, fabric_context=self.fabric_context)

    def inline(
        self,
        scope: ParamScope,
        body: Mapping[str, Any],
        *,
        at: tuple[str | int, ...] = (),
        authored: Mapping[str, Any] | None = None,
    ) -> "WalkState":
        """The state of an inline child of this config, in the same file.

        Args:
            scope: The child's param scope.
            body: The child's body, whose ``strict_params`` applies.
            at: Where the child sits in the file.
            authored: The body before variable substitution, when ``body``
                has been substituted; its registry assets are read from it.

        Returns:
            The child's state.
        """
        written = body if authored is None else authored
        return replace(
            self,
            scope=scope,
            strict=strictness(body, self.strict, self.strict_override),
            assets=visible_assets(self.assets, written, self.file, at),
            defaults=_layered_defaults(self.defaults, written),
            at=at,
        )

    def in_file(self, scope: ParamScope, document: Mapping[str, Any], file: str) -> "WalkState":
        """The state of a child config in its own file.

        Args:
            scope: The child's param scope.
            document: The child's document, whose ``strict_params`` applies.
            file: The child's file.

        Returns:
            The child's state.
        """
        return replace(
            self,
            scope=scope,
            file=file,
            strict=strictness(document, self.strict, self.strict_override),
            assets=visible_assets(self.assets, document, file),
            trail=(*self.trail, file),
            defaults=_layered_defaults(self.defaults, document),
            at=(),
        )


def project_blocks(
    project: Project | None, blocks: Collection[str] = PROJECT_TIER_BLOCKS
) -> dict[str, Any]:
    """The cascading ``blocks`` the project declares, as written; empty with no project."""
    if project is None:
        return {}
    return project.model_dump(exclude_unset=True, include=set(blocks))


def _layered_defaults(above: Mapping[str, Any], document: Mapping[str, Any]) -> dict[str, Any]:
    """``above`` with ``document``'s own ``defaults:`` over it; a non-mapping counts as none."""
    own = document.get("defaults")
    return {**above, **(own if isinstance(own, dict) else {})}


def scope_context(
    scope: ParamScope, *, fabric_context: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """The load-time namespaces a reference in ``scope`` reads.

    Runtime params reach it only through the scope's bindings; they never
    supply the ``fabric`` namespace.

    Args:
        scope: The param scope; its bound values are the ``param`` namespace,
            and each value's supplied text is what an embedded reference
            renders (:meth:`ParamScope.texts`).
        fabric_context: The load's Fabric values; ``None`` when it has none
            (:func:`fabric_namespace`).

    Returns:
        The context for :func:`resolve_variables`.
    """
    return load_context(scope.values(), fabric_namespace(fabric_context), texts=scope.texts())


# Per parent kind: the list holding its children, the children's kind, and the entry
# keys that belong to the entry itself rather than to an inline child's body.
CHILD_LISTS: dict[str, tuple[str, str, frozenset[str]]] = {
    "loom": ("weaves", "weave", WEAVE_ENTRY_KEYS),
    "weave": ("threads", "thread", THREAD_ENTRY_KEYS),
}


def substitute(config: Any, walk: WalkState, at: tuple[str | int, ...] = ()) -> Any:
    """Resolve ``config`` in ``walk``'s scope, noting each binding it read.

    A bare reference's rewrite is classified by the scope's declared params
    and the walk's ``defaults:`` in force (:attr:`WalkState.defaults`). An
    unresolved reference's error names what the scope declares and the walk's
    trail of files. A bound reference to a name no declaration in the scope
    chain covers is noted as undeclared. A ``${fabric.x}`` left in place for
    a load with no Fabric context warns ``P113`` among the walk's warnings,
    or, where the scope is strict, is an error raised or recorded
    (:func:`raise_or_record`).
    """
    scope = walk.scope
    read_at: dict[str, str] = {}
    fell_back: set[str] = set()
    deferred: list[Diagnostic] = []
    reference_scope = ReferenceScope(
        declared={name: spec.declaration(name) for name, spec in scope.specs.items()},
        defaults=walk.defaults,
        trail=walk.trail,
        strict=walk.strict,
    )
    resolved = resolve_variables(
        config,
        walk.context,
        at=at,
        scope=reference_scope,
        read_at=read_at,
        fell_back=fell_back,
        deferred=deferred,
    )
    walk.fallbacks.note(
        (walk.file, walk.at), {n for key in fell_back if (n := param_name(key)) is not None}
    )
    walk.warnings.extend(
        raise_or_record(deferred, file=walk.file, error_type=VariableResolutionError)
    )
    for key, pointer in read_at.items():
        name = param_name(key)
        if name is None:
            continue
        binding = scope.bindings.get(name)
        if binding is None:
            continue
        walk.reads.note(name, binding)
        if name not in scope.specs:
            walk.undeclared.note(
                name, binding.value, file=walk.file, pointer=pointer, strict=walk.strict
            )
    return resolved


def resolve_config_variables(
    config: dict[str, Any],
    config_type: str,
    walk: WalkState,
    *,
    at: tuple[str | int, ...] = (),
    inline_scopes: ScopePositions | None = None,
) -> dict[str, Any]:
    """Resolve ``config``'s variable references, each inline child in its own scope.

    ``${param.x}`` resolves from ``walk``'s scope, the config's own. An
    inline child (a loom's inline weave, a weave's inline thread) opens its
    own scope from its parent's, so its declared ``params:`` bind for it the
    way a child file's do. The child's entry keys (``name``, ``condition``,
    and a thread's ``as`` and ``dependencies``) belong to the parent and
    resolve in the parent's scope, as do a ``ref:`` entry's pins. A bare
    ``${x}`` fails with its rewrite, classified by the scope's declarations
    and the ``defaults`` in force (each config's own ``defaults`` layered over
    its enclosing configs').

    Args:
        config: Schema-validated config dict.
        config_type: The config kind (``"thread"``, ``"weave"``, ...).
        walk: The load's walk state at this config (:meth:`WalkState.start`
            for a top-level config).
        at: Where ``config`` sits in its file; empty for a config in its own
            file.
        inline_scopes: Filled with the scope opened for each inline child, so
            :func:`resolve_references` reuses it rather than opening another.

    Returns:
        The config dict with variables resolved.

    Raises:
        VariableResolutionError: A variable has no value and no default, or
            a reference is bare or in an unknown namespace.
        ConfigSchemaError: A required param declared by an inline child has
            no value.
    """
    key, child_type, child_entry_keys = CHILD_LISTS.get(config_type, ("", "", frozenset()))
    entries = config.get(key) if key else None
    if not isinstance(entries, list):
        return substitute(config, walk, at)
    is_inline = is_inline_weave if config_type == "loom" else is_inline_thread
    inline = {i: entry for i, entry in enumerate(entries) if is_inline(entry)}
    if not inline:
        return substitute(config, walk, at)

    # An inline child's own params: are its declarations, so they stay with the body.
    entry_keys = child_entry_keys - {"params"}
    shell = {**config, key: [None if i in inline else e for i, e in enumerate(entries)]}
    resolved = substitute(shell, walk, at)
    for i, entry in inline.items():
        where = (*at, key, i)
        child_scope = walk.scope.open_child(
            entry.get("params"),
            file=walk.file,
            at=where,
            reads=walk.reads,
            tier=param_tier(child_type),
        )
        if inline_scopes is not None:
            inline_scopes[where] = child_scope
        placement = substitute({k: v for k, v in entry.items() if k in entry_keys}, walk, where)
        body = resolve_config_variables(
            {k: v for k, v in entry.items() if k not in entry_keys},
            child_type,
            walk.inline(child_scope, entry, at=where),
            at=where,
            inline_scopes=inline_scopes,
        )
        resolved[key][i] = {k: placement[k] if k in placement else body[k] for k in entry}
    return resolved


def entry_pins(entry: dict[str, Any]) -> dict[str, Any] | None:
    """A ``ref:`` entry's pins, as the variable pass resolved them; ``None`` when it pins none.

    The pins resolve in the parent's scope with the rest of the parent
    (:func:`resolve_config_variables`). Entries reach
    here unvalidated: a ``params:`` that is not a mapping is left for the
    entry model to reject when the parent hydrates.
    """
    pins = entry.get("params")
    if not pins or not isinstance(pins, dict):
        return None
    return pins


class ChildEntry:
    """One ``ref:`` entry being entered: its resolved pins and, once opened, its state.

    Attributes:
        pins: The entry's pin values, resolved in the parent's scope; ``None``
            when it pins none.
    """

    def __init__(
        self,
        pins: dict[str, Any] | None,
        parent: WalkState,
        *,
        alias: str | None = None,
        at: tuple[str | int, ...] = (),
    ) -> None:
        """Hold the entry's ``pins`` for opening a scope beneath ``parent``.

        Args:
            pins: The entry's resolved pins; ``None`` when it pins none.
            parent: The parent's walk state; its file holds the entry.
            alias: The entry's renaming key's value; the child's own name
                stands in without it.
            at: Where the entry sits in the parent's file.
        """
        self.pins = pins
        self._parent = parent
        self._alias = alias
        self._at = at
        self._name: str | None = None
        self._state: WalkState | None = None

    def open(self, child: dict[str, Any], path: str, kind: str) -> WalkState:
        """Open the child's scope: its declared ``params:`` bound with the entry's pins.

        Args:
            child: The child's document, as loaded.
            path: The child's file.
            kind: The child's kind, recorded on its declarations.

        Returns:
            The child's walk state, also kept as :attr:`opened`.
        """
        self._name = child["name"]
        entry = PinEntry(self.entry_name, self._parent.file, self._at)
        scope = self._parent.scope.open_child(
            child.get("params"),
            file=path,
            pins=self.pins,
            reads=self._parent.reads,
            tier=param_tier(kind),
            pinned_by=entry,
        )
        self._state = self._parent.in_file(scope, child, path)
        return self._state

    @staticmethod
    def _never_opened() -> RuntimeError:
        """The error for reading the child before :meth:`open`."""
        return RuntimeError("ChildEntry.open() was never called for this entry")

    @property
    def opened(self) -> WalkState:
        """The child's walk state; raises ``RuntimeError`` before :meth:`open`."""
        if self._state is None:
            raise self._never_opened()
        return self._state

    @property
    def name(self) -> str:
        """The child's own name; raises ``RuntimeError`` before :meth:`open`."""
        if self._name is None:
            raise self._never_opened()
        return self._name

    @property
    def entry_name(self) -> str:
        """The entry's effective name: its alias, else the child's own name.

        Raises ``RuntimeError`` before :meth:`open` when the entry has no alias.
        """
        return self._alias or self.name


@contextmanager
def enter_child(
    entry: dict[str, Any],
    pins: dict[str, Any] | None,
    walk: WalkState,
    at: tuple[str | int, ...],
    *,
    alias_key: str,
) -> Iterator[ChildEntry]:
    """Enter a ``ref:`` entry with its resolved ``pins``, then report the pins that misfire.

    The caller loads the child and calls :meth:`ChildEntry.open` inside the
    block, resolves the child's subtree there, and leaves the block normally.
    Then the pins are checked, unless the subtree recorded an error, which
    hides whether its pins were read. If the block raises, nothing is
    reported. Each pin warns at most once (:func:`pin_warnings`):

    - ``P122`` when a registry asset upstream of the entry reads the pinned
      name, whether or not the subtree reads it too. The asset is declared in
      ``walk``'s config or one enclosing it, so it resolved before the pin
      existed, and the child does not shadow it (the child sees the very
      asset ``walk`` sees).
    - Else ``P123`` when nothing beneath the entry read the pin.

    Args:
        entry: The ``ref:`` entry.
        pins: The entry's pins, resolved in the parent's scope
            (:func:`entry_pins`); ``None`` when it pins none.
        walk: The parent's walk state; the warnings name its file.
        at: Where the entry sits in the parent's file.
        alias_key: The entry key that renames the child (``as`` for a thread,
            ``name`` for a weave); the child's own name stands in without it.

    Yields:
        The entry, to open the child's scope from.

    Raises:
        RuntimeError: The block left normally without opening the child.
    """
    errors_before = errors_recorded()
    child = ChildEntry(pins, walk, alias=entry.get(alias_key), at=at)
    yield child
    opened = child.opened
    if errors_recorded() == errors_before:
        walk.warnings.extend(
            pin_warnings(
                child.pins,
                opened.scope,
                walk.reads,
                entry_name=child.entry_name,
                file=walk.file,
                at=at,
                upstream_readers=upstream_readers(child.pins, walk.assets, opened.assets),
            )
        )


def param_use_diagnostics(walk: WalkState, *, walk_complete: bool) -> list[Diagnostic]:
    """The load's undeclared-reference (``P120``) and unused-param (``P121``) warnings.

    Each is an error when its scope is strict: an undeclared reference by the
    strictness where it sits, an unused runtime param by the root's. Errors
    are raised, or recorded in a collecting load (:func:`raise_or_record`).

    Args:
        walk: The root config's walk state, after the whole tree was walked.
        walk_complete: Whether the walk recorded no error. A skipped subtree
            hides what it would have read, so unused runtime params are only
            reported for a complete walk.

    Returns:
        The warnings.

    Raises:
        VariableResolutionError: Outside a collecting load, for any of them
            that is an error.
    """
    found = walk.undeclared.diagnostics()
    if walk_complete:
        found += unused_runtime_params(
            walk.runtime_params, walk.reads, file=walk.file, strict=walk.strict
        )
    return raise_or_record(found, file=walk.file, error_type=VariableResolutionError)


def resolve_project_connections(
    project: Project,
    project_file: str | None,
    *,
    runtime_params: Mapping[str, Any] | None = None,
    fabric_context: Mapping[str, Any] | None = None,
    strict_params: bool | None = None,
    names: Collection[str] | None = None,
) -> dict[str, OneLakeConnection] | None:
    """The project's ``connections``, resolved in the project's own scope.

    Resolves as a load resolves them (:meth:`WalkState.project_tier`): a
    ``${param.x}`` reads the runtime value over the project's default, and a
    ``${fabric.x}`` the Fabric context. Only the connections are resolved,
    and with ``names`` only those named, with the params they read; the
    project's other blocks are left for a load. Load warnings are not
    reported here.

    Args:
        project: The project document.
        project_file: The project's ``weevr.yaml``, named by errors.
        runtime_params: The invoker's runtime params.
        fabric_context: The Fabric values for ``${fabric.x}``; ``None`` leaves
            each such reference in place.
        strict_params: Overrides the project's ``strict_params``.
        names: The connections to resolve; ``None`` resolves every one.

    Returns:
        The connections by name, or ``None`` when the project declares none
        (of ``names``, when given).

    Raises:
        ConfigError: A reference can't resolve (``P110``), or a project param
            the connections read has no value (``P101``) or a value its type
            rejects.
    """
    check_fabric_context(fabric_context)
    if names is not None:
        wanted = {n: c for n, c in (project.connections or {}).items() if n in names}
        project = project.model_copy(update={"connections": wanted})
    walk = WalkState(
        scope=ParamScope.root(),
        file=project_file,
        strict_override=strict_params,
        runtime_params=runtime_params,
        fabric_context=fabric_context,
    )
    connections = walk.project_tier(project, project_file, {"connections"}).get("connections")
    if not connections:
        return None
    return {name: OneLakeConnection.model_validate(body) for name, body in connections.items()}
