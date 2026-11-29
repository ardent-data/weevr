# Config API

The `weevr.config` module handles YAML parsing, schema validation, configuration
inheritance, and parameter resolution across the loom/weave/thread hierarchy.
`load_resolved()` and `Context.load()` return the result as a tree of
`ResolvedDocument` nodes (`LoadedConfig.document`); see
[The document tree](../../guides/config-resolution.md#the-document-tree).

## Config sources

A `ConfigSource` is where a project's documents come from. Sources read
documents only, never data, and the engine never writes through them except
for one case: `warp_mode: auto` on a local project (see
[Warps](../../guides/warps.md#auto-generation)).

| Source | Package | `kind` | Writable | Use for |
|---|---|---|---|---|
| `LocalSource(path)` | weevr-core | `local` | Yes | A project folder on the local filesystem or the default lakehouse mount |
| `UriSource` | weevr-core | `remote` | No | Base class for URI sources; holds the addressing they share |
| `RemoteSource(uri, spark)` | weevr (`weevr.config.remote`) | `remote` | No | An `abfss://` project folder, read through Spark's Hadoop file system |
| `InMemorySource(parts)` | weevr-core | `in_memory` | No | A project held as `{relative_path: bytes}`: a Fabric item definition, or a test fixture |

`make_source(path)` in weevr-core builds a `LocalSource` and passes a source
through unchanged; given a URI string it raises `C316`, because reading a
remote folder needs Spark. The engine package's
`weevr.config.remote.make_source(path_or_uri, spark=spark)` handles both.

Every loader entry point (`load_config()`, `load_resolved()`,
`param_manifest()`, `discover_documents()`, and `Context`) accepts a source,
and the same documents resolve to the same models whichever source holds
them.

### Loading a Fabric item definition

`InMemorySource.from_item_definition(parts)` decodes the `definition.parts`
list that the Fabric REST API's Get Item Definition returns (`path`, base64
`payload`, `payloadType: InlineBase64`). The caller fetches the definition
under its own identity; weevr makes no network calls and never writes the
parts to disk. A malformed part (no `path`, `payload`, or `payloadType`,
another `payloadType`, a payload that isn't base64, a path that is absolute or leaves
the item, or two parts at one path) fails with `C008`.

```python
from weevr.config import InMemorySource, load_resolved

source = InMemorySource.from_item_definition(definition["parts"])
loaded = load_resolved(source.join("nightly.loom"), project_root=source)
```

An in-memory project has no folder, so a relative file `path` in a source,
lookup source, or column set fails the load with `C314`; use an absolute
path or URI, a table alias, or a connection instead. Diagnostics from an
in-memory project name their file as `memory:/<part path>`.

::: weevr.config
    options:
      members: true
      show_root_heading: true
      show_source: false
