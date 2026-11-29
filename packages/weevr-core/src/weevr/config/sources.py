"""Config sources: where a project's document bytes come from.

Config files in weevr can live on the local filesystem or on a remote
Hadoop-supported URI such as ``abfss://``. The :mod:`pathlib` API only
supports the local case, so this module introduces :class:`ConfigSource`,
a small read abstraction with these implementations:

- :class:`LocalSource` wraps a :class:`pathlib.Path` and delegates to
  the local filesystem.
- :class:`UriSource` holds the addressing every URI source shares; the
  engine package's :class:`~weevr.config.remote.RemoteSource` subclasses
  it and reads through the JVM Hadoop ``FileSystem`` API.

Callers should obtain a :class:`ConfigSource` from :func:`make_source`
and pass it through the config-loading pipeline. Sources serve documents
only, never data.
"""

from __future__ import annotations

import base64
import binascii
import os
from abc import ABC, abstractmethod
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ConfigError, ConfigLocationError


class ConfigSource(ABC):
    """Abstract reference to a config file or directory.

    Implementations encapsulate a single addressing scheme (local filesystem
    or remote Hadoop URI) and expose the minimal surface area the config
    pipeline needs: joining, existence checks, text reads, name and parent
    derivation, and a containment check used for path-traversal protection.
    """

    @abstractmethod
    def join(self, rel: str) -> ConfigSource:
        """Resolve ``rel`` against this location and return a new location.

        ``rel`` must be a relative path. Implementations normalize ``..``
        and ``.`` segments and reject inputs that look absolute.
        """

    @abstractmethod
    def exists(self) -> bool:
        """Return whether the underlying file or directory exists."""

    @abstractmethod
    def read_text(self) -> str:
        """Return the file contents decoded as UTF-8.

        Raises:
            FileNotFoundError: If the file does not exist.
            OSError: For any other I/O failure.
        """

    @abstractmethod
    def list_files(self) -> Iterator[str]:
        """Yield every file under this source, relative to it.

        Paths use ``/`` separators. Files inside a directory whose name starts
        with ``.`` (``.weevr/``, ``.git/``) are skipped; order is unspecified.

        Raises:
            OSError: The listing failed.
        """

    @abstractmethod
    def is_relative_to(self, other: ConfigSource) -> bool:
        """Return whether this location is contained within ``other``."""

    @property
    @abstractmethod
    def name(self) -> str:
        """The final path segment, including any extension."""

    @property
    @abstractmethod
    def stem(self) -> str:
        """The final path segment without its extension."""

    @property
    @abstractmethod
    def suffix(self) -> str:
        """The file extension including the leading dot, or empty string."""

    @property
    @abstractmethod
    def parent(self) -> ConfigSource:
        """The location one level up."""

    @property
    @abstractmethod
    def kind(self) -> str:
        """The source kind: ``"local"``, ``"remote"`` or ``"in_memory"``."""

    @property
    def writable(self) -> bool:
        """Whether the engine may write files here (only local trees are)."""
        return False

    @abstractmethod
    def sibling(self, path_or_uri: str) -> ConfigSource:
        """Return a source of this kind for another path or URI.

        Lets code that only kept a source's string form (for example a child
        config's source path) get a usable source back without a SparkSession
        of its own.

        Args:
            path_or_uri: The path or URI to wrap, in this source's form.
        """

    @abstractmethod
    def __str__(self) -> str:
        """Return the canonical path or URI for diagnostics and logging."""

    def __fspath__(self) -> str:
        """Return the string form for ``os.fspath`` consumers.

        Remote implementations return their URI; using the result with the
        local filesystem will fail loudly, which is the desired behavior.
        """
        return str(self)


# ---------------------------------------------------------------------------
# Local implementation
# ---------------------------------------------------------------------------


class LocalSource(ConfigSource):
    """A :class:`ConfigSource` backed by a local filesystem path."""

    def __init__(self, path: Path) -> None:
        """Wrap an absolute or relative :class:`Path`.

        Args:
            path: The path to wrap. Stored as-is; resolution and existence
                checks are performed lazily by individual methods.
        """
        self._path = path

    @property
    def path(self) -> Path:
        """The underlying :class:`pathlib.Path`."""
        return self._path

    def join(self, rel: str) -> ConfigSource:
        """Join ``rel`` to the underlying path.

        Args:
            rel: Relative path to append.

        Returns:
            A new :class:`LocalSource`.

        Raises:
            ValueError: If ``rel`` is an absolute path.
        """
        if Path(rel).is_absolute():
            raise _absolute_join(rel, "path")
        return LocalSource(self._path / rel)

    def exists(self) -> bool:
        """Return whether the path exists on the local filesystem."""
        return self._path.exists()

    def read_text(self) -> str:
        """Read the file as UTF-8 text."""
        return self._path.read_text(encoding="utf-8")

    def list_files(self) -> Iterator[str]:
        """Walk the directory tree, skipping dot-directories."""
        for dirpath, dirnames, filenames in os.walk(self._path):
            dirnames[:] = [d for d in dirnames if not d.startswith(".")]
            for filename in filenames:
                yield (Path(dirpath) / filename).relative_to(self._path).as_posix()

    def is_relative_to(self, other: ConfigSource) -> bool:
        """Return whether this path is contained within ``other``.

        Both sides are resolved to absolute paths before comparison so
        relative segments such as ``..`` are honored. Comparing across
        location types always returns ``False``.
        """
        if not isinstance(other, LocalSource):
            return False
        try:
            return self._path.resolve().is_relative_to(other._path.resolve())
        except (OSError, ValueError):
            return False

    @property
    def name(self) -> str:
        """The final path segment."""
        return self._path.name

    @property
    def stem(self) -> str:
        """The final path segment without its extension."""
        return self._path.stem

    @property
    def suffix(self) -> str:
        """The file extension including the leading dot."""
        return self._path.suffix

    @property
    def parent(self) -> ConfigSource:
        """The parent directory as a :class:`LocalSource`."""
        return LocalSource(self._path.parent)

    @property
    def kind(self) -> str:
        """Always ``"local"``."""
        return "local"

    @property
    def writable(self) -> bool:
        """Local trees are writable (``warp_mode: auto`` writes beside the thread)."""
        return True

    def sibling(self, path_or_uri: str) -> ConfigSource:
        """Return a :class:`LocalSource` for ``path_or_uri``."""
        return LocalSource(Path(path_or_uri))

    def __str__(self) -> str:
        """Return the underlying path as a string."""
        return str(self._path)

    def __repr__(self) -> str:
        """Developer-friendly representation."""
        return f"LocalSource({self._path!r})"

    def __eq__(self, other: object) -> bool:
        """Two locations are equal when their underlying paths are equal."""
        if not isinstance(other, LocalSource):
            return NotImplemented
        return self._path == other._path

    def __hash__(self) -> int:
        """Hash by underlying path."""
        return hash(("local", self._path))


# ---------------------------------------------------------------------------
# Remote implementation
# ---------------------------------------------------------------------------


def _absolute_join(rel: str, kind: str) -> ConfigLocationError:
    """The error for joining an absolute path or URI where a relative one belongs."""
    return ConfigLocationError.from_diagnostic(
        diagnostic(
            "C311",
            f"Cannot join absolute {kind} '{rel}' to a config location",
            hint="Write the reference relative to the project root.",
        )
    )


def _split_scheme(uri: str) -> tuple[str, str]:
    """Split ``scheme://rest`` into ``("scheme://", "rest")``.

    Args:
        uri: A URI containing ``://``.

    Returns:
        Tuple of the scheme prefix (including ``://``) and the remainder.

    Raises:
        ValueError: If ``uri`` does not contain ``://``.
    """
    idx = uri.find("://")
    if idx == -1:
        raise ValueError(f"Not a URI: {uri!r}")
    return uri[: idx + 3], uri[idx + 3 :]


def _normalize_uri_path(rest: str) -> str:
    """Normalize the path portion of a URI by resolving ``.`` and ``..``.

    The first ``/``-delimited segment of an ABFS URI is the
    ``container@host`` authority and must not be touched. The function
    therefore preserves the first segment verbatim and only normalizes the
    segments that follow.

    Args:
        rest: The portion of a URI after ``scheme://``.

    Returns:
        The normalized remainder.

    Raises:
        ValueError: If ``..`` walks above the authority root.
    """
    if not rest:
        return rest

    # Capture trailing-slash intent so a directory-style URI like
    # "ws@host/lh/Files/" survives normalization. The flag is dropped if
    # normalization collapses everything down to the bare authority — at
    # the authority root the trailing slash is meaningless.
    trailing = rest.endswith("/")
    parts = rest.split("/")

    # First segment is the authority (e.g. container@host); never normalize.
    authority = parts[0]
    segments = parts[1:]

    out: list[str] = []
    for seg in segments:
        if seg == "" or seg == ".":
            continue
        if seg == "..":
            if not out:
                raise ConfigLocationError.from_diagnostic(
                    diagnostic("C303", f"Path traversal escapes URI authority: {rest!r}")
                )
            out.pop()
            continue
        out.append(seg)

    normalized = authority + ("/" + "/".join(out) if out else "")
    if trailing and out:
        normalized += "/"
    return normalized


class UriSource(ConfigSource):
    """A :class:`ConfigSource` addressed by a URI such as ``abfss://…``.

    Holds the URI addressing every URI source shares — joining, ``.`` and
    ``..`` normalization, parent, name and containment — as string logic, so
    Spark-free code can reason about remote projects. Reading is left to
    subclasses: the engine package's
    :class:`~weevr.config.remote.RemoteSource` reads through Hadoop.
    """

    def __init__(self, uri: str) -> None:
        """Wrap a fully qualified URI.

        Args:
            uri: A URI such as
                ``abfss://workspace@onelake.dfs.fabric.microsoft.com/lh/Files/proj``.

        Raises:
            ValueError: If ``uri`` does not contain ``://``.
        """
        if "://" not in uri:
            raise ValueError(f"{type(self).__name__} requires a URI, got: {uri!r}")
        self._uri = uri

    @property
    def uri(self) -> str:
        """The underlying URI string."""
        return self._uri

    @abstractmethod
    def with_path(self, uri: str) -> UriSource:
        """Return a source of this type for another URI.

        Args:
            uri: A fully qualified URI.
        """

    def join(self, rel: str) -> ConfigSource:
        """Join ``rel`` to this URI, normalizing ``.`` and ``..`` segments.

        Args:
            rel: Relative path to append.

        Returns:
            A new source of this type.

        Raises:
            ValueError: If ``rel`` is absolute, contains its own scheme, or
                walks above the URI authority via ``..``.
        """
        if "://" in rel:
            raise _absolute_join(rel, "URI")
        if rel.startswith("/"):
            raise _absolute_join(rel, "path")

        scheme, rest = _split_scheme(self._uri)
        joined = rest.rstrip("/") + "/" + rel.lstrip("/")
        normalized = _normalize_uri_path(joined)
        return self.with_path(scheme + normalized)

    def is_relative_to(self, other: ConfigSource) -> bool:
        """Return whether this URI lies within ``other``.

        Comparison is a normalized prefix match on the URI string. Comparing
        with a non-URI source always returns ``False``.
        """
        if not isinstance(other, UriSource):
            return False
        self_scheme, self_rest = _split_scheme(self._uri)
        other_scheme, other_rest = _split_scheme(other._uri)
        if self_scheme != other_scheme:
            return False
        try:
            self_norm = _normalize_uri_path(self_rest)
            other_norm = _normalize_uri_path(other_rest)
        except ValueError:
            return False
        if self_norm == other_norm:
            return True
        return self_norm.startswith(other_norm.rstrip("/") + "/")

    @property
    def name(self) -> str:
        """The final ``/``-delimited segment of the URI."""
        _, rest = _split_scheme(self._uri)
        return rest.rstrip("/").rsplit("/", 1)[-1]

    @property
    def stem(self) -> str:
        """The final segment with its extension stripped."""
        n = self.name
        dot = n.rfind(".")
        return n if dot <= 0 else n[:dot]

    @property
    def suffix(self) -> str:
        """The file extension including the leading dot."""
        n = self.name
        dot = n.rfind(".")
        return "" if dot <= 0 else n[dot:]

    @property
    def parent(self) -> ConfigSource:
        """The URI one level up.

        Returns the same location when already at the authority root.
        """
        scheme, rest = _split_scheme(self._uri)
        rest = rest.rstrip("/")
        if "/" not in rest:
            return self.with_path(self._uri)
        parent_rest = rest.rsplit("/", 1)[0]
        return self.with_path(scheme + parent_rest)

    @property
    def kind(self) -> str:
        """Always ``"remote"``."""
        return "remote"

    def sibling(self, path_or_uri: str) -> ConfigSource:
        """Return a source of this type for ``path_or_uri``."""
        return self.with_path(path_or_uri)

    def __str__(self) -> str:
        """Return the underlying URI."""
        return self._uri

    def __repr__(self) -> str:
        """Developer-friendly representation."""
        return f"{type(self).__name__}({self._uri!r})"

    def __eq__(self, other: object) -> bool:
        """Two URI sources are equal when their types and URIs match."""
        if not isinstance(other, UriSource):
            return NotImplemented
        return type(self) is type(other) and self._uri == other._uri

    def __hash__(self) -> int:
        """Hash by URI."""
        return hash(("remote", self._uri))


# ---------------------------------------------------------------------------
# In-memory implementation
# ---------------------------------------------------------------------------

_MEMORY_PREFIX = "memory:/"
_INLINE_BASE64 = "InlineBase64"


def _normalize_part_path(rel: str, base: str = "") -> str:
    """Join ``rel`` to the part directory ``base`` and resolve ``.`` and ``..``.

    Raises:
        ConfigLocationError: ``rel`` is absolute or a URI (C311), or walks
            above the project root (C303).
    """
    if "://" in rel:
        raise _absolute_join(rel, "URI")
    if rel.startswith("/") or "\\" in rel or (len(rel) > 1 and rel[1] == ":"):
        raise _absolute_join(rel, "path")
    out: list[str] = [seg for seg in base.split("/") if seg]
    for seg in rel.split("/"):
        if seg in ("", "."):
            continue
        if seg == "..":
            if not out:
                raise ConfigLocationError.from_diagnostic(
                    diagnostic("C303", f"Path traversal escapes the project root: {rel!r}")
                )
            out.pop()
            continue
        out.append(seg)
    return "/".join(out)


def _definition_error(message: str, part_path: str | None) -> ConfigError:
    """The C008 error for one malformed item-definition part."""
    return ConfigError(
        message,
        diagnostics=[
            diagnostic(
                "C008",
                message,
                file=part_path,
                hint="Pass the parts of a getItemDefinition response: path, base64 payload, "
                "payloadType InlineBase64.",
            )
        ],
    )


class InMemorySource(ConfigSource):
    """A :class:`ConfigSource` over an in-memory part map.

    Holds a project as ``{relative_path: bytes}`` — the decoded parts of a
    Fabric item definition, or a fixture built in a test. Reads are dict
    lookups; nothing is written to disk, and the source is read-only.
    Its string form is ``memory:/<relative path>``.
    """

    def __init__(self, parts: Mapping[str, bytes], *, _path: str = "") -> None:
        """Wrap a part map, rooted at the project.

        Args:
            parts: File contents keyed by ``/``-separated path relative to the
                project root. The map is copied.
        """
        if isinstance(parts, _SharedParts):
            self._parts = parts
        else:
            self._parts = _SharedParts(
                {_normalize_part_path(key): bytes(value) for key, value in parts.items()}
            )
        self._path = _path

    @classmethod
    def from_item_definition(cls, parts: Sequence[Mapping[str, Any]]) -> InMemorySource:
        """Build a source from the ``definition.parts`` of a Fabric item.

        Decodes Fabric's documented part shape — ``path``, a base64
        ``payload``, ``payloadType: InlineBase64``. The caller fetched the
        definition; this makes no network calls.

        Args:
            parts: The ``definition.parts`` list.

        Returns:
            A source rooted at the item definition.

        Raises:
            ConfigError: A part is malformed (C008): not a mapping, missing
                ``path``, ``payload`` or ``payloadType``, another ``payloadType``, a payload that
                is not base64, an absolute or escaping path, or a duplicate path.
        """
        decoded: dict[str, bytes] = {}
        for part in parts:
            if not isinstance(part, Mapping):
                raise _definition_error("Item definition part is not a mapping", None)
            path = part.get("path")
            if not isinstance(path, str) or not path:
                raise _definition_error("Item definition part has no 'path'", None)
            payload = part.get("payload")
            if not isinstance(payload, str):
                raise _definition_error(f"Item definition part '{path}' has no 'payload'", path)
            payload_type = part.get("payloadType")
            if payload_type is None:
                raise _definition_error(f"Item definition part '{path}' has no 'payloadType'", path)
            if payload_type != _INLINE_BASE64:
                raise _definition_error(
                    f"Item definition part '{path}' has payloadType '{payload_type}'; "
                    f"only '{_INLINE_BASE64}' is supported",
                    path,
                )
            try:
                key = _normalize_part_path(path)
            except ConfigLocationError as exc:
                raise _definition_error(
                    f"Item definition part path '{path}' is not relative to the item", path
                ) from exc
            if key in decoded:
                raise _definition_error(f"Item definition has two parts at '{path}'", path)
            try:
                decoded[key] = base64.b64decode(payload, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise _definition_error(
                    f"Item definition part '{path}' payload is not base64", path
                ) from exc
        return cls(decoded)

    @property
    def relative_path(self) -> str:
        """The path relative to the project root (``""`` at the root)."""
        return self._path

    def _at(self, path: str) -> InMemorySource:
        return InMemorySource(self._parts, _path=path)

    def join(self, rel: str) -> ConfigSource:
        """Join ``rel``, resolving ``.`` and ``..``.

        Raises:
            ConfigLocationError: ``rel`` is absolute (C311) or escapes the
                project root (C303).
        """
        return self._at(_normalize_part_path(rel, self._path))

    def exists(self) -> bool:
        """Whether a part or a folder of parts is at this path."""
        if self._path in self._parts:
            return True
        prefix = f"{self._path}/" if self._path else ""
        return any(key.startswith(prefix) for key in self._parts)

    def read_text(self) -> str:
        """Decode the part as UTF-8.

        Raises:
            FileNotFoundError: No part at this path.
        """
        data = self._parts.get(self._path)
        if data is None:
            raise FileNotFoundError(str(self))
        return data.decode("utf-8")

    def list_files(self) -> Iterator[str]:
        """Yield the parts under this path, skipping dot-directories."""
        prefix = f"{self._path}/" if self._path else ""
        for key in sorted(self._parts):
            if not key.startswith(prefix):
                continue
            rel = key[len(prefix) :]
            if any(seg.startswith(".") for seg in rel.split("/")[:-1]):
                continue
            yield rel

    def is_relative_to(self, other: ConfigSource) -> bool:
        """Whether this path is inside ``other`` in the same part map."""
        if not isinstance(other, InMemorySource) or other._parts is not self._parts:
            return False
        return (
            not other._path or self._path == other._path or self._path.startswith(other._path + "/")
        )

    @property
    def name(self) -> str:
        """The final path segment."""
        return self._path.rsplit("/", 1)[-1]

    @property
    def stem(self) -> str:
        """The final segment without its extension."""
        n = self.name
        dot = n.rfind(".")
        return n if dot <= 0 else n[:dot]

    @property
    def suffix(self) -> str:
        """The extension including the leading dot, or empty string."""
        n = self.name
        dot = n.rfind(".")
        return "" if dot <= 0 else n[dot:]

    @property
    def parent(self) -> ConfigSource:
        """The folder one level up; the root is its own parent."""
        return self._at(self._path.rsplit("/", 1)[0] if "/" in self._path else "")

    @property
    def kind(self) -> str:
        """Always ``"in_memory"``."""
        return "in_memory"

    def sibling(self, path_or_uri: str) -> ConfigSource:
        """Return the source at another ``memory:/`` path in the same part map.

        Raises:
            ValueError: ``path_or_uri`` is not a ``memory:/`` path.
        """
        if not path_or_uri.startswith(_MEMORY_PREFIX):
            raise ValueError(f"Not an in-memory path: {path_or_uri!r}")
        return self._at(_normalize_part_path(path_or_uri[len(_MEMORY_PREFIX) :]))

    def __str__(self) -> str:
        """Return ``memory:/<relative path>``."""
        return _MEMORY_PREFIX + self._path

    def __repr__(self) -> str:
        """Developer-friendly representation."""
        return f"InMemorySource({str(self)!r}, parts={len(self._parts)})"

    def __eq__(self, other: object) -> bool:
        """Equal when both share a part map and a path."""
        if not isinstance(other, InMemorySource):
            return NotImplemented
        return self._parts is other._parts and self._path == other._path

    def __hash__(self) -> int:
        """Hash by part map identity and path."""
        return hash(("in_memory", id(self._parts), self._path))


class _SharedParts(dict[str, bytes]):
    """The part map one in-memory project's sources share (identity marks the project)."""


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def make_source(path_or_uri: str | Path | ConfigSource) -> ConfigSource:
    """Construct a local :class:`ConfigSource` from a path, or pass a source through.

    The core package reads local trees only: a URI raises ``C316``. Build a
    remote source with the engine package's
    :func:`weevr.config.remote.make_source` (which takes a SparkSession), or
    pass a :class:`ConfigSource` you built.

    Args:
        path_or_uri: A local path, or an existing :class:`ConfigSource`.

    Returns:
        A :class:`ConfigSource` instance.

    Raises:
        ConfigLocationError: ``path_or_uri`` is a URI string (C316).
    """
    if isinstance(path_or_uri, ConfigSource):
        return path_or_uri

    s = str(path_or_uri)
    if "://" in s:
        raise ConfigLocationError.from_diagnostic(
            diagnostic(
                "C316",
                f"Remote config location '{s}' needs the engine package to be read",
                hint=(
                    "Build it with weevr.config.remote.make_source(uri, spark=...) "
                    "and pass the source instead of the string."
                ),
            )
        )
    return LocalSource(Path(s))
