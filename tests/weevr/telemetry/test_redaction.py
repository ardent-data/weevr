"""Tests for secret redaction: the key-name rule, the known-secret registry and the off switch."""

from __future__ import annotations

import importlib
import pkgutil
import time
from typing import Any

import pytest
from pydantic import BaseModel

import weevr.model
import weevr.telemetry
from weevr.diagnostics.record import Severity
from weevr.telemetry.redaction import (
    KNOWN_SECRETS,
    MIN_SECRET_LENGTH,
    REDACTED,
    STRUCTURAL_NAMES,
    Redactor,
    SecretRegistry,
    _is_sensitive_word,
    _words,
    is_sensitive_name,
    mask_embedded_secrets,
    redaction_for_run,
)

SECRET = "s3cr3t-Value-91f2"


_SERVICE_BUS = (
    "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=root;SharedAccessKey=abc"
)
_SERVICE_BUS_MASKED = _SERVICE_BUS.replace("SharedAccessKey=abc", f"SharedAccessKey={REDACTED}")
_STORAGE = "DefaultEndpointsProtocol=https;AccountName=a;accountkey=k==;EndpointSuffix=net"
_STORAGE_MASKED = _STORAGE.replace("accountkey=k==", f"accountkey={REDACTED}")


class TestSensitiveName:
    @pytest.mark.parametrize(
        "name",
        [
            "password",
            "db_password",
            "Password",
            "secret",
            "client_secret",
            "clientSecret",
            "api_key",
            "apiKey",
            "apikey",
            "X-Api-Key",
            "token",
            "access_tokens",
            "sas",
            "sas_token",
            "SASToken",
            "credential",
            "credentials",
            "storage_account_key",
            "spark.hadoop.fs.azure.account.key.acct.dfs.core.windows.net",
            "fs.azure.sas.token.provider.type",
            "accesskey",
            "AccountKey",
            "storagekey",
            "sastoken",
            "dbpassword",
            "clientsecret",
        ],
    )
    def test_credential_names_are_sensitive(self, name: str) -> None:
        assert is_sensitive_name(name)

    @pytest.mark.parametrize(
        "name",
        [
            "key",
            "keys",
            "Keys",
            "business_key",
            "surrogate_key",
            "match_keys",
            "foreign_keys",
            "additional_keys",
            "unique_key",
            "qualified_key",
            "key_columns",
            "key_strategies",
            "unique_key_checked",
            "name",
            "path",
            "expr",
            "description",
            "keyword",
            "tokenizer",
            "sassy",
            "canvas",
            "kansas",
            "monkey",
            "turnkey",
            "hotkeys",
        ],
    )
    def test_structural_and_ordinary_names_are_not(self, name: str) -> None:
        assert not is_sensitive_name(name)

    @pytest.mark.parametrize("name", ["db_password", "business_key", "monkey", "apiKey"])
    def test_repeated_calls_agree_and_are_cached(self, name: str) -> None:
        first = is_sensitive_name(name)
        hits = is_sensitive_name.cache_info().hits
        assert all(is_sensitive_name(name) is first for _ in range(3))
        assert is_sensitive_name.cache_info().hits >= hits + 3


def _model_classes(package: Any) -> set[type[BaseModel]]:
    """Every pydantic model class defined in ``package``'s modules."""
    found: set[type[BaseModel]] = set()
    for info in pkgutil.walk_packages(package.__path__, package.__name__ + "."):
        module = importlib.import_module(info.name)
        for value in vars(module).values():
            if (
                isinstance(value, type)
                and issubclass(value, BaseModel)
                and value.__module__ == module.__name__
            ):
                found.add(value)
    return found


def _word_rule_flags(name: str) -> bool:
    """Whether the word rule alone (ignoring the structural list) flags ``name``."""
    return any(_is_sensitive_word(w) for w in _words(name))


def test_structural_names_cover_every_flagged_model_field() -> None:
    """A config or telemetry model field the word rule flags must be a structural name.

    Adding such a field fails here until it is listed in STRUCTURAL_NAMES —
    or, if it really holds a secret, until the rule is changed on purpose.
    """
    names: set[str] = set()
    for model in _model_classes(weevr.model) | _model_classes(weevr.telemetry):
        for field_name, field in model.model_fields.items():
            names.add(field_name)
            if field.alias:
                names.add(field.alias)
    flagged = {name for name in names if _word_rule_flags(name)}
    assert flagged
    assert flagged - STRUCTURAL_NAMES == set()


class TestSecretRegistry:
    def test_masks_a_registered_value_inside_a_longer_string(self) -> None:
        registry = SecretRegistry([SECRET])
        masked = registry.mask(f"ssn = '{SECRET}' and id > 0")
        assert SECRET not in masked
        assert REDACTED in masked

    def test_longest_value_wins_when_values_overlap(self) -> None:
        registry = SecretRegistry(["abcdefgh", "abcdefghij"])
        assert registry.mask("xabcdefghijx") == f"x{REDACTED}x"

    def test_value_with_regex_characters_is_literal(self) -> None:
        registry = SecretRegistry(["a.b*c+d?e"])
        assert registry.mask("a.b*c+d?e axbcxdxe") == f"{REDACTED} axbcxdxe"

    @pytest.mark.parametrize("value", ["", "a", "ab", "1234567"])
    def test_a_value_shorter_than_the_minimum_is_refused(self, value: str) -> None:
        registry = SecretRegistry()
        with pytest.raises(ValueError, match="at least"):
            registry.register(value)
        assert len(registry) == 0
        assert registry.mask("anything") == "anything"

    def test_a_value_at_the_minimum_is_accepted(self) -> None:
        value = "x" * MIN_SECRET_LENGTH
        registry = SecretRegistry([value])
        assert value in registry
        assert MIN_SECRET_LENGTH == 8

    def test_discard_forgets_a_value(self) -> None:
        registry = SecretRegistry([SECRET])
        registry.discard(SECRET)
        assert SECRET not in registry
        assert registry.mask(SECRET) == SECRET

    def test_default_redactor_reads_the_process_registry(self) -> None:
        KNOWN_SECRETS.register(SECRET)
        try:
            assert Redactor().redact(f"x{SECRET}x") == f"x{REDACTED}x"
        finally:
            KNOWN_SECRETS.discard(SECRET)


class TestRedactor:
    def test_masks_nested_values_and_keys(self) -> None:
        redactor = Redactor(secrets=SecretRegistry([SECRET]))
        value = {"filter": {"expr": f"code = '{SECRET}'"}, SECRET: 1, "items": [SECRET, 2]}
        out = redactor.redact(value)
        assert SECRET not in repr(out)
        assert out["items"] == [REDACTED, 2]

    def test_value_under_a_sensitive_key_is_replaced_whole(self) -> None:
        out = Redactor(secrets=SecretRegistry()).redact(
            {"db_password": "hunter2", "options": {"apiKey": {"nested": 1}}, "token": None}
        )
        assert out == {
            "db_password": REDACTED,
            "options": {"apiKey": REDACTED},
            "token": None,
        }

    def test_structural_key_names_keep_their_values(self) -> None:
        value = {
            "business_key": ["id"],
            "match_keys": ["a", "b"],
            "key_columns": "id",
            "key_strategies": {"order_sk": "sha256"},
        }
        assert Redactor(secrets=SecretRegistry()).redact(value) == value

    def test_disabled_redactor_changes_nothing(self) -> None:
        redactor = Redactor(enabled=False, secrets=SecretRegistry([SECRET]))
        value = {"password": SECRET}
        assert redactor.redact(value) is value
        assert redactor.mask(SECRET) == SECRET
        assert not redactor.enabled

    def test_non_string_scalars_pass_through(self) -> None:
        redactor = Redactor(secrets=SecretRegistry([SECRET]))
        assert redactor.redact(3) == 3
        assert redactor.redact(None) is None
        assert redactor.redact(True) is True

    def test_credentials_written_inside_a_string_are_masked(self) -> None:
        redactor = Redactor(secrets=SecretRegistry())
        out = redactor.redact(
            {"url": "jdbc:mysql://h/db?user=u&password=pw1", "n": ["https://u:pw2@h"]}
        )
        assert out == {
            "url": f"jdbc:mysql://h/db?user=u&password={REDACTED}",
            "n": [f"https://u:{REDACTED}@h"],
        }
        assert redactor.mask("Server=s;Pwd=pw3") == f"Server=s;Pwd={REDACTED}"

    def test_a_known_secret_is_masked_before_the_value_pass(self) -> None:
        redactor = Redactor(secrets=SecretRegistry([SECRET]))
        assert redactor.mask(f"Password={SECRET};x=1") == f"Password={REDACTED};x=1"

    def test_disabled_redactor_keeps_written_credentials(self) -> None:
        redactor = Redactor(enabled=False, secrets=SecretRegistry())
        assert redactor.mask("Password=pw") == "Password=pw"

    @pytest.mark.parametrize(
        "text",
        [
            "Server=s;Password='a b';Db=d -Dpassword=x https://u:p@h?sig=abc&Pwd=\"q",
            'Password="unterminated a;b',
            f"code = '{SECRET}'",
            "password='it''s' x",
            "filter: \"token = 'a''b' and apikey=k\"",
        ],
    )
    def test_masking_twice_changes_nothing_more(self, text: str) -> None:
        redactor = Redactor(secrets=SecretRegistry([SECRET]))
        once = redactor.mask(text)
        assert redactor.mask(once) == once


class TestRedactionForRun:
    def test_on_by_default_with_no_diagnostic(self) -> None:
        redactor, diagnostics = redaction_for_run()
        assert redactor.enabled
        assert diagnostics == []

    def test_off_raises_e123_once(self) -> None:
        redactor, diagnostics = redaction_for_run(redact=False)
        assert not redactor.enabled
        assert [d.code for d in diagnostics] == ["E123"]
        assert diagnostics[0].name == "redaction-disabled"
        assert diagnostics[0].severity is Severity.WARNING

    def test_uses_the_given_registry(self) -> None:
        registry = SecretRegistry([SECRET])
        redactor, _ = redaction_for_run(secrets=registry)
        assert redactor.secrets is registry


# ---------------------------------------------------------------------------
# Secrets embedded in a value
# ---------------------------------------------------------------------------


class TestMaskEmbeddedSecrets:
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("-Dpassword=hunter2", f"-Dpassword={REDACTED}"),
            (
                "-Xmx4g -Dapp.clientSecret=s3 -Duser.timezone=UTC",
                f"-Xmx4g -Dapp.clientSecret={REDACTED} -Duser.timezone=UTC",
            ),
            (
                "--conf spark.api.token=abc --conf a.b=c",
                f"--conf spark.api.token={REDACTED} --conf a.b=c",
            ),
            ("https://u:pw@host/path", f"https://u:{REDACTED}@host/path"),
            (_SERVICE_BUS, _SERVICE_BUS_MASKED),
            (
                "BlobEndpoint=https://a.blob;SharedAccessSignature=sv=1&sig=xyz;x=1",
                f"BlobEndpoint=https://a.blob;SharedAccessSignature={REDACTED};x=1",
            ),
            (_STORAGE, _STORAGE_MASKED),
            ("Server=s;User Id=u;Password=p;", f"Server=s;User Id=u;Password={REDACTED};"),
            ("Server=s;PWD=p", f"Server=s;PWD={REDACTED}"),
            (
                "https://a.blob/c?sv=2020&sig=abc%3D&se=1",
                f"https://a.blob/c?sv=2020&sig={REDACTED}&se=1",
            ),
            (
                "jdbc:mysql://h/db?user=u&password=pw&ssl=1",
                f"jdbc:mysql://h/db?user=u&password={REDACTED}&ssl=1",
            ),
            ("?password=pw", f"?password={REDACTED}"),
            ("a=1 password=plain", f"a=1 password={REDACTED}"),
            ("-Dpassword='hun ter2' -Dx=1", f"-Dpassword={REDACTED} -Dx=1"),
            ('-Dpassword="hun;ter2" -Dx=1', f"-Dpassword={REDACTED} -Dx=1"),
            ("Server=s;Password = 'x;y';Db=d", f"Server=s;Password = {REDACTED};Db=d"),
            ('Server=s;Pwd="a b;c";Db=d', f"Server=s;Pwd={REDACTED};Db=d"),
            ('Password="unterminated a;b', f"Password={REDACTED};b"),
            ("Password='unterminated a b", f"Password={REDACTED}"),
            ("x?Password='open a&b=1", f"x?Password={REDACTED}&b=1"),
            ('-Dpassword="open a b', f"-Dpassword={REDACTED}"),
            ("-Dpassword='open a;b", f"-Dpassword={REDACTED};b"),
            ('AccountKey="open k;EndpointSuffix=net', f"AccountKey={REDACTED};EndpointSuffix=net"),
            ("SharedAccessKey='open k k", f"SharedAccessKey={REDACTED}"),
            ('-Dx="open -Dpassword=pw', f'-Dx="open -Dpassword={REDACTED}'),
            ("password='it''s' x", f"password={REDACTED} x"),
            ('Pwd="say ""hi""";Db=d', f"Pwd={REDACTED};Db=d"),
            ("password = 'x'", f"password = {REDACTED}"),
            ("a = 1 AND password = 'x'", f"a = 1 AND password = {REDACTED}"),
            ("filter: \"password = 'x'\"", f'filter: "password = {REDACTED}"'),
            ("connect(user='u',password='x')", f"connect(user='u',password={REDACTED})"),
            ("connect(password='x')", f"connect(password={REDACTED})"),
            ("'password=x'", f"'password={REDACTED}"),
            ("a=1 passwd=x", f"a=1 passwd={REDACTED}"),
            ("a=1 secret=x;b=2", f"a=1 secret={REDACTED};b=2"),
            ("https://h/p?token=abc&x=1", f"https://h/p?token={REDACTED}&x=1"),
            ("a=1 api_key='k k'", f"a=1 api_key={REDACTED}"),
            ("a=1 ApiKey = k", f"a=1 ApiKey = {REDACTED}"),
            ("a=1 client_secret=x;b=2", f"a=1 client_secret={REDACTED};b=2"),
            ("a=1 my_token=x", f"a=1 my_token={REDACTED}"),
            ("spark.ssl.password=pw", f"spark.ssl.password={REDACTED}"),
        ],
    )
    def test_masks_the_secret_part(self, text: str, expected: str) -> None:
        assert mask_embedded_secrets(text) == expected

    @pytest.mark.parametrize(
        "text",
        [
            "200",
            "true",
            "-Xmx4g -Duser.timezone=UTC -Dlog4j.configuration=file:log4j.properties",
            "--conf spark.sql.shuffle.partitions=8",
            "https://host.example/path?x=1",
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables",
            "AccountName=a;EndpointSuffix=core.windows.net",
            "design=signature",
            "Passwords=1",
            "a=1;Password_policy=on",
            "tokens=3",
            "secretary=x",
            "token_count=2",
            "a=1 mypassword=x",
            "max_tokens = 5, secrets_scope=s",
            "Keyword=1",
            "Endpoint=sb://ns/;SharedAccessKeyName=root",
        ],
    )
    def test_ordinary_values_are_untouched(self, text: str) -> None:
        assert mask_embedded_secrets(text) == text

    @pytest.mark.parametrize(
        "text",
        [
            " " * 140_000,
            "-D" * 70_000,
            "a." * 70_000 + "://",
            "Password=" * 15_000,
            "-Dpassword='" * 10_000,
            ";" * 140_000,
            "https://" + "u" * 140_000 + ":",
            'Password="' * 15_000,
            "Pwd='" + "a " * 70_000,
            'AccountKey="' + "k" * 140_000,
            '-Dx="' * 30_000,
            "-Dx='" + " -Dy=" * 25_000,
            "Password='" + "''" * 70_000,
            "Password='a'' " * 10_000,
            '(token="' + '""' * 70_000,
            "(" * 70_000 + "secret=",
        ],
        ids=[
            "spaces",
            "options",
            "schemes",
            "segments",
            "quotes",
            "semicolons",
            "userinfo",
            "unterminated-segments",
            "unterminated-password",
            "unterminated-key",
            "unterminated-options",
            "unterminated-option-rescan",
            "doubled-quotes",
            "doubled-quote-segments",
            "doubled-double-quotes",
            "parentheses",
        ],
    )
    def test_long_adversarial_input_is_quick(self, text: str) -> None:
        started = time.perf_counter()
        mask_embedded_secrets(text)
        # A generous bound: it catches super-linear (backtracking) regex
        # behaviour, which takes minutes on this input, not ordinary slowness.
        assert time.perf_counter() - started < 5.0
