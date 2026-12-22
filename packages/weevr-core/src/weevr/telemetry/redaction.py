"""Secret redaction for everything weevr's telemetry writes.

Redaction is on by default, at every level including ``debug``. Two rules
mask a value with :data:`REDACTED`:

1. **By name.** A mapping value whose key looks like a credential is masked
   whole (:func:`is_sensitive_name`). A key is split into words — at dots,
   underscores, dashes, spaces and camelCase humps — and is sensitive when a
   word is one of :data:`SENSITIVE_WORDS` or its plural, or is a credential
   compound. A long sensitive word also matches as a word's ending
   (``clientsecret``, ``dbpassword``); the short ones, ``key`` and ``sas``,
   match only whole or in the compounds listed in :data:`SENSITIVE_COMPOUNDS`
   (``apikey``, ``accesskey``, ``sastoken``), so ``monkey`` and ``kansas``
   are not flagged. weevr's own structural names that hold a
   sensitive word but never a secret (``business_key``, ``match_keys``,
   ``key_columns`` …) are listed in :data:`STRUCTURAL_NAMES` and are never
   masked by name. The published attribute names are exempt too; that check
   lives with the attribute list (:mod:`weevr.telemetry.attributes`).
2. **By value.** Every value registered in a :class:`SecretRegistry` is
   masked wherever it occurs in a string — whole, or inside a longer one such
   as a step expression or an error message. Sources that know a value is
   secret register it; :data:`KNOWN_SECRETS` is the process-wide registry.
   Then credentials written inside a string are masked by their shape
   (:func:`mask_embedded_secrets`): a ``password=`` pair, a URL's password,
   a connection string's key. A :class:`Redactor` applies both to every
   string it touches, so every record, ``telemetry.json`` and the run
   summary get them.

Turning redaction off takes an explicit switch
(:func:`redaction_for_run` with ``redact=False``), which raises the E123
warning once per run. Raising verbosity never turns it off.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Iterable, Mapping
from functools import lru_cache
from typing import Any

from weevr.diagnostics.record import Diagnostic
from weevr.diagnostics.registry import diagnostic

REDACTED = "[REDACTED]"
"""What a redacted value is replaced with."""

SENSITIVE_WORDS: tuple[str, ...] = ("secret", "key", "password", "token", "sas", "credential")
"""Words that mark a key name as holding a credential (case-insensitive)."""

_SHORT_WORDS = frozenset({"key", "sas"})
"""Sensitive words too short to match as a word's ending (``monkey``, ``kansas``)."""

SENSITIVE_COMPOUNDS: frozenset[str] = frozenset(
    {
        "apikey",
        "apikeys",
        "accesskey",
        "accountkey",
        "clientkey",
        "privatekey",
        "secretkey",
        "sharedkey",
        "signingkey",
        "storagekey",
        "masterkey",
        "subscriptionkey",
        "sastoken",
        "sasurl",
    }
)
"""Single-word credential names built on a short sensitive word (``key``, ``sas``)."""

STRUCTURAL_NAMES: frozenset[str] = frozenset(
    {
        # Config model fields and aliases (weevr.model).
        "key",
        "keys",
        "additional_keys",
        "business_key",
        "foreign_keys",
        "match_keys",
        "qualified_key",
        "surrogate_key",
        "unique_key",
        # Telemetry and audit-template fields.
        "key_columns",
        "key_strategies",
        "unique_key_checked",
        "unique_key_passed",
    }
)
"""weevr's own names that contain a sensitive word but never hold a secret.

Compared lowercased. A test keeps this list in step with the config,
telemetry and diagnostic models: every model field whose name the word rule
flags must be listed here.
"""

_WORD_SPLIT = re.compile(r"[^0-9a-zA-Z]+|(?<=[a-z0-9])(?=[A-Z])")


def _words(name: str) -> list[str]:
    """Split a key name into lowercase words at separators and camelCase humps."""
    return [word.lower() for word in _WORD_SPLIT.split(name) if word]


def _is_sensitive_word(word: str) -> bool:
    """Whether one word is a sensitive word, its plural, or a credential compound.

    A long sensitive word also matches as a word's ending (``clientsecret``);
    a short one only whole or in :data:`SENSITIVE_COMPOUNDS`.
    """
    if word in SENSITIVE_COMPOUNDS:
        return True
    for sensitive in SENSITIVE_WORDS:
        if word in (sensitive, sensitive + "s"):
            return True
        if sensitive not in _SHORT_WORDS and word.endswith(sensitive):
            return True
    return False


@lru_cache(maxsize=4096)
def is_sensitive_name(name: str) -> bool:
    """Whether a key name marks its value as a secret.

    Cached by name: the same keys recur in every record and document.

    Args:
        name: A mapping key: a param, setting or Spark conf name.

    Returns:
        ``True`` when a word of the name is sensitive and the name is not
        one of weevr's :data:`STRUCTURAL_NAMES`.
    """
    if name.lower() in STRUCTURAL_NAMES:
        return False
    return any(_is_sensitive_word(word) for word in _words(name))


_QUOTED = r"""'(?:[^']|'')*'|"(?:[^"]|"")*"|["'][^;&]*"""
"""A single- or double-quoted value, delimiters inside it included.

A doubled quote inside the value is an escaped quote, as in SQL
(``'it''s'``), and does not end it.

A quote that never closes runs to the next ``;`` or ``&``, or to the end of
the text, so a value whose closing quote is missing is still masked whole.
"""

_OPTION = re.compile(
    r"(?P<lead>(?:-D|--conf[ =])(?P<name>[^\s=]{1,256})=)(?P<value>" + _QUOTED + r"|\S*)"
)
"""A ``-D<name>=<value>`` or ``--conf <name>=<value>`` token; the value may be quoted."""

_USERINFO = re.compile(
    r"(?P<lead>\b[a-zA-Z][a-zA-Z0-9+.-]{0,31}://[^\s/:@]{0,256}:)(?P<value>[^\s/@]{1,1024})(?=@)"
)
"""The password of ``scheme://user:password@host``."""

_KEY_SEGMENT = re.compile(
    r"(?i)(?P<lead>(?:^|(?<=[;\s]))(?:SharedAccessKey|SharedAccessSignature|AccountKey)\s*=\s*)"
    r"(?P<value>" + _QUOTED + r"|[^;\s]*)"
)
"""A key or signature segment of a ``;``-separated connection string."""

CREDENTIAL_WORDS: tuple[str, ...] = (
    "password",
    "pwd",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
)
"""Words that, written as ``<word>=<value>`` in free text, mark the value as a credential."""

_CREDENTIAL_PAIR = re.compile(
    r"(?i)(?P<lead>(?:^|(?<=[;?&\s\"'(,_.]))(?:"
    + "|".join(CREDENTIAL_WORDS)
    + r")\s*=\s*)(?P<value>"
    + _QUOTED
    + r"|[^;&\s]*)"
)
"""A ``<credential word>=<value>`` pair: a connection-string segment, a query
parameter, an argument, a word, or a comparison inside an expression. The word
may end a dotted or underscored name (``client_secret=``, ``spark.ssl.password=``);
a longer word (``tokens=``, ``token_count=``) is not a match."""

_SAS_SIGNATURE = re.compile(r"(?i)(?P<lead>[?&]sig=)(?P<value>[^&;\s]*)")
"""The ``sig`` query parameter of a shared access signature."""


def _masked(match: re.Match[str]) -> str:
    """The match with its non-empty ``value`` group replaced by :data:`REDACTED`."""
    return match["lead"] + (REDACTED if match["value"] else "")


def _masked_option(match: re.Match[str]) -> str:
    """An option token with its value masked when its name is sensitive.

    The value of an option whose name is not sensitive is scanned again, so
    a quoted value cannot hide a sensitive option written inside it. Nesting
    is bounded: a quoted value holds no quote of its own kind.
    """
    if is_sensitive_name(match["name"]):
        return _masked(match)
    return match["lead"] + _OPTION.sub(_masked_option, match["value"])


def mask_embedded_secrets(text: str) -> str:
    """Mask credentials written inside a value, whatever the key holding it is named.

    These shapes are masked, case-insensitively:

    - the value of a ``-D<name>=<value>`` or ``--conf <name>=<value>``
      token whose name is sensitive (:func:`is_sensitive_name`), as in a
      JVM options setting;
    - the password of ``scheme://user:password@host``;
    - the ``SharedAccessKey``, ``SharedAccessSignature`` and ``AccountKey``
      segments of a ``;``-separated connection string;
    - a ``<word>=<value>`` pair whose word is one of
      :data:`CREDENTIAL_WORDS` (``password``, ``pwd``, ``passwd``,
      ``secret``, ``token``, ``api_key``, ``apikey``), at the start or
      after a ``;``, ``?``, ``&``, whitespace, a quote, ``(`` or ``,``:
      a connection-string segment, a query parameter
      (``jdbc:…?user=u&password=…``), a function argument, a
      ``key=value`` word or a comparison in an expression
      (``password = 'x'``). The word must stand whole: ``tokens=3`` and
      ``mypassword=x`` are left alone;
    - the ``sig`` query parameter of a shared access signature.

    An option's or segment's value may be single- or double-quoted, with
    spaces and ``;`` inside, and a doubled quote inside it is an escaped
    quote; the quotes are masked with it. A quote that never closes masks
    up to the next ``;`` or ``&``, or to the end.

    Masking is idempotent: a masked text masks to itself.

    Every pattern's repetition is bounded or stops at a delimiter, so
    masking stays linear in the length of ``text``.

    Args:
        text: Any string.

    Returns:
        ``text`` with each secret part replaced by :data:`REDACTED`; the
        rest unchanged.
    """
    if "=" not in text and "@" not in text:
        return text  # every shape needs one of them
    text = _OPTION.sub(_masked_option, text)
    text = _USERINFO.sub(_masked, text)
    text = _KEY_SEGMENT.sub(_masked, text)
    text = _CREDENTIAL_PAIR.sub(_masked, text)
    return _SAS_SIGNATURE.sub(_masked, text)


MIN_SECRET_LENGTH = 8
"""Shortest value a :class:`SecretRegistry` accepts.

Masking a shorter value would rewrite ordinary text all through the output,
so it could not be masked without destroying the telemetry it sits in.
"""


class SecretRegistry:
    """Values known to be secret, masked wherever they occur in a string.

    Thread-safe. Sources that resolve a secret value register it here, so
    every serializer output masks it without knowing where it came from.
    """

    def __init__(self, values: Iterable[str] = ()) -> None:
        """Create a registry holding ``values``.

        Args:
            values: Secret values to register at once.
        """
        self._lock = threading.Lock()
        self._values: set[str] = set()
        self._pattern: re.Pattern[str] | None = None
        for value in values:
            self.register(value)

    def register(self, value: str) -> None:
        """Mark ``value`` as secret.

        Args:
            value: The secret value, at least :data:`MIN_SECRET_LENGTH`
                characters.

        Raises:
            ValueError: If ``value`` is shorter than :data:`MIN_SECRET_LENGTH`.
        """
        if len(value) < MIN_SECRET_LENGTH:
            raise ValueError(f"a known secret must be at least {MIN_SECRET_LENGTH} characters long")
        with self._lock:
            self._values.add(value)
            self._pattern = None

    def discard(self, value: str) -> None:
        """Forget ``value``; a value never registered is ignored.

        Args:
            value: The value to forget.
        """
        with self._lock:
            self._values.discard(value)
            self._pattern = None

    def __contains__(self, value: object) -> bool:
        """Whether ``value`` is registered."""
        return value in self._values

    def __len__(self) -> int:
        """How many values are registered."""
        return len(self._values)

    def _compiled(self) -> re.Pattern[str] | None:
        """The alternation of every value, longest first; ``None`` when empty."""
        with self._lock:
            if self._pattern is None and self._values:
                ordered = sorted(self._values, key=len, reverse=True)
                self._pattern = re.compile("|".join(re.escape(v) for v in ordered))
            return self._pattern

    def mask(self, text: str) -> str:
        """Return ``text`` with every registered value replaced by :data:`REDACTED`.

        Args:
            text: Any string.

        Returns:
            The masked string; ``text`` itself when nothing matched.
        """
        pattern = self._compiled()
        if pattern is None:
            return text
        return pattern.sub(REDACTED, text)


KNOWN_SECRETS = SecretRegistry()
"""The process-wide registry every default :class:`Redactor` reads.

It lives for the whole process: an entry stays until it is discarded, so a
caller that registers a value discards it when the value is no longer in use.
"""


class Redactor:
    """Applies both redaction rules to JSON-like values.

    A disabled redactor returns every value unchanged.
    """

    def __init__(self, *, enabled: bool = True, secrets: SecretRegistry | None = None) -> None:
        """Create a redactor.

        Args:
            enabled: Whether to redact; on by default.
            secrets: The known-secret registry; :data:`KNOWN_SECRETS` when
                omitted.
        """
        self._enabled = enabled
        self._secrets = KNOWN_SECRETS if secrets is None else secrets

    @property
    def enabled(self) -> bool:
        """Whether this redactor masks anything."""
        return self._enabled

    @property
    def secrets(self) -> SecretRegistry:
        """The known-secret registry this redactor reads."""
        return self._secrets

    def mask(self, text: str) -> str:
        """Mask the known secrets, then the credentials written inside one string.

        Known secrets go first (:meth:`SecretRegistry.mask`), then the value
        pass (:func:`mask_embedded_secrets`): every string a redactor
        touches gets both.

        Args:
            text: Any string.

        Returns:
            The masked string, or ``text`` when redaction is off.
        """
        if not self._enabled:
            return text
        return mask_embedded_secrets(self._secrets.mask(text))

    def redact(self, value: Any) -> Any:
        """Redact a JSON-like value: strings, numbers, mappings and sequences.

        Mapping values under a sensitive key are replaced whole (``None``
        stays ``None``); keys and every other string are masked
        (:meth:`mask`). Tuples come back as lists.

        Args:
            value: The value.

        Returns:
            The redacted copy, or ``value`` itself when redaction is off or
            nothing in it is a string or a container.
        """
        if not self._enabled:
            return value
        if isinstance(value, str):
            return self.mask(value)
        if isinstance(value, Mapping):
            return {
                self.mask(str(key)): self.redact_named(str(key), item)
                for key, item in value.items()
            }
        if isinstance(value, list | tuple):
            return [self.redact(item) for item in value]
        return value

    def redact_named(self, name: str, value: Any) -> Any:
        """Redact a value held under ``name``: whole when the name is sensitive.

        Args:
            name: The key the value is held under.
            value: The value.

        Returns:
            :data:`REDACTED` for a non-null value under a sensitive name,
            else :meth:`redact` of the value.
        """
        if self._enabled and value is not None and is_sensitive_name(name):
            return REDACTED
        return self.redact(value)


def redaction_for_run(
    *, redact: bool = True, secrets: SecretRegistry | None = None
) -> tuple[Redactor, list[Diagnostic]]:
    """The redactor of one run, and the warning that turning it off raises.

    Call once per run: turning redaction off yields exactly one E123
    (``redaction-disabled``) warning for the run to report.

    Args:
        redact: ``False`` only by an explicit setting; never implied by the
            log level.
        secrets: The known-secret registry; :data:`KNOWN_SECRETS` when omitted.

    Returns:
        The redactor, and ``[E123]`` when redaction is off, else ``[]``.
    """
    redactor = Redactor(enabled=redact, secrets=secrets)
    if redact:
        return redactor, []
    warning = diagnostic(
        "E123",
        "Telemetry redaction is off: secret values may appear in telemetry output",
        hint="Remove 'redact: false' from the telemetry settings to mask secrets again.",
    )
    return redactor, [warning]
