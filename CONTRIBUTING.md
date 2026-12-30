# Contributing to weevr

Thanks for contributing to **weevr**. This repository is intentionally scaffold-first and design-driven.

## Workspace layout

weevr ships as two PyPI distributions sharing the `weevr` namespace
package. Source lives under `packages/`, declared as a uv workspace
(`[tool.uv.workspace]` in the root `pyproject.toml`).

| Wheel | Source path | Concern |
|---|---|---|
| `weevr-core` | `packages/weevr-core/src/weevr/` | Pure-Python validation, planner, and telemetry contracts. Installable without PySpark. |
| `weevr` | `packages/weevr/src/weevr/` | Spark engine, runtime helpers, OneLake/Fabric integration. Depends on `weevr-core` at the same version. |

**Where does a new module belong?** A module belongs in `weevr-core`
*only if its concern could sensibly exist outside an engine run* —
schemas, config resolvers, the planner graph, the telemetry contract
types. Anything that orchestrates execution, touches Spark, talks to
the Fabric runtime, or coordinates state lives in the engine wheel.
The principle is stricter than "is it pure Python?" and looser than
"does a named consumer import it today?": ask whether a well-reasoned
future non-engine consumer (CLI, docs generator, run-summary renderer)
would have a reason to care.

Two sub-packages are *federated* across both wheels — submodule files
co-locate at install time but ship from different wheels:

* `weevr.engine` — engine ships `__init__.py` plus the Spark-bound
  modules (executor, runner, cache, display, hooks, lookups, conditions,
  column sets, resources, result, variables); core contributes
  `planner.py` and `formatting.py`.
* `weevr.telemetry` — engine ships `__init__.py` plus the runtime
  helpers (`collector.py`, `dispatch.py`, `run_lifecycle.py`); core
  contributes the contract types (`record.py`, `results.py`, `span.py`,
  `tree.py`, ...) and the built-in sinks (`sinks/`).

`weevr.config` is also federated, but the other way around: weevr-core
ships `__init__.py` and every pure helper, while engine contributes the
two Spark-bound submodules `fabric.py` and `paths.py`. **Each
`__init__.py` is shipped by exactly one wheel** to avoid install-time
file conflicts.

In editable workspace installs each wheel's `src/` is a separate
`sys.path` entry, so federated `__init__.py` files extend `__path__`
to merge the other wheel's contributions back into the namespace.
`tests/weevr/test_lazy_init_consistency.py` keeps the PEP 562 lazy
modules' `_LAZY_ATTRS` map in sync with their `__all__`, and
`tests/integration/test_dual_install_modes.py` (gated by the
`install_smoke` marker) is the lock that exercises both
`pip install weevr` and `pip install weevr-core` in isolated venvs.

## Development prerequisites

* **Python**: 3.13.x (aligned with Microsoft Fabric Runtime 2.0)
* **uv**: used for Python version pinning, dependency management, and execution
* **Git**: configured with your preferred name and email

This repository pins Python via `.python-version`. If you use uv to manage Python versions:

```bash
uv python install 3.13
uv python pin 3.13
```

## Initial setup

Create or sync the local virtual environment and install development dependencies:

```bash
uv sync --dev
```

This will create a local `.venv` directory (ignored by git) and install all required tooling.

## Running checks locally

Before opening a pull request, ensure the following checks pass locally.

### Linting

```bash
uv run ruff check .
```

### Formatting

```bash
uv run ruff format --check .
```

Drop `--check` to apply the formatting.

### Type checking

```bash
uv run pyright .
```

### Tests

```bash
uv run pytest
```

### Spark tests

The environment matches Fabric Runtime 2.0 (Python 3.13, PySpark 4.1.1, Delta 4.2.0). Spark tests
are excluded from the default run:

```bash
uv run pytest -m spark -n 2
```

CI runs them twice, with ANSI mode off and on, because weevr's own operations must give the same
results in both. Set `WEEVR_TEST_ANSI=true` to run them with it on.

Runtime 1.3 is tested on the `1.x` branch.

CI doesn't test the same inputs twice. The Spark Tests workflow keys the suite on every file a test
can read (`scripts/input_fingerprint.py`) and the locked Python, PySpark, Delta and Java versions,
and when an earlier run with the same key passed in the last 14 days, it reuses that run: the
`spark-tests` check is green and its summary links the run it reused. A merge of an up-to-date pull
request, and the release commit after it, usually reuse the pull request's run. A run is reused only
when its evidence record (`evidence-<key>`, written by `scripts/evidence.py`) names the same key and
the head commit of the run that wrote it; a record that doesn't match is skipped, and its reason is
in the summary. To force a full run, start Spark Tests by hand with `fresh` set, from the Actions
tab or with:

```bash
gh workflow run spark-tests.yaml -f fresh=true --ref <branch>
```

A new push to a pull request cancels that pull request's runs still in progress. Pushes to `main`
and `1.x` are never cancelled.

Assurance families (`tests/assurance/scopes.yaml`) declare the code they cover, a risk class and,
once they have one, a mechanism. A family with a mechanism runs in the `targeted` job of Spark Tests
when its own evidence misses (its files, its mechanism or the environment changed) and is reused
otherwise. `uv run python scripts/assurance/classify.py --diff origin/main` shows the families and
the risk class a change touches.

The slower runs are started by hand in the Assurance workflow:

```bash
# Every family, reusing milestone evidence from the last 90 days
gh workflow run assurance.yaml -f profile=milestone
# Before a release: run every family regardless of evidence
gh workflow run assurance.yaml -f profile=milestone -f fresh=true
# Randomized property tests under a recorded seed; never reused
gh workflow run assurance.yaml -f profile=campaign
```

Each run publishes a report with every family's result and the guarantee gaps against
`tests/assurance/gap-baseline.json`; a count above its baseline fails the run. Lower the baseline
when a count drops; raising it weakens the tests and needs a maintainer's approval.

The write-path checks (`tests/assurance/write_path/`, marker `differential`, left out of the default
run and `-m spark`) compare each write with a model of the documented rules. Run them with
`uv run python scripts/evidence.py run write-path`; a failure prints a command that replays the
failing key alone. How to read a failure, add a case, and when a known divergence may be listed:
[Contributing guide § The write-path checks](docs/contributing.md#the-write-path-checks).

The core property tests (`tests/assurance/core/`) check planning, inheritance, conditions and a few
helpers against reference models of the docs, with generated inputs. They run in the default suite;
`HYPOTHESIS_PROFILE=milestone uv run python scripts/evidence.py run core-properties` runs them with
more examples. How to replay a failure and add a property:
[Contributing guide § The core property tests](docs/contributing.md#the-core-property-tests).

The protocol model (`tests/assurance/protocol/`) checks the incremental watermark protocol with a
TLA+ model and replays its counterexamples against the engine. The model tests (`-m tla`) need Java
17; `uv run python scripts/evidence.py run protocol` runs everything. How to read a trace and change
the protocol: [Contributing guide § The protocol model](docs/contributing.md#the-protocol-model).

Mutation assurance scores the tests against deliberate bugs. Milestone runs score each curated
mutant in `tests/assurance/mutants/library.yaml` in its own job and fail if any survives, and hold
mutmut's score on the Spark-free core to the floors in `mutmut-floor.json`; the `mutation` family
never runs on pull requests. A curated mutant enters only once a test kills it. How to score one
locally, add, rebase or retire a mutant, and run held-out mutants:
[Contributing guide § Mutation assurance](docs/contributing.md#mutation-assurance).

### JSON schema check

If your changes touch any model files under
`packages/weevr-core/src/weevr/model/`, you must regenerate the JSON
schema files before committing:

```bash
uv run python scripts/generate_schema.py
```

This updates the schema files in `docs/schema/` to match the
current Pydantic models. To verify schemas are up-to-date
without writing files:

```bash
uv run python scripts/generate_schema.py --check
```

CI runs the `--check` variant and will fail if committed
schemas do not match the models. If you see a "Schema check"
failure in CI, run the generate command above and commit the
updated schema files.

### Documentation build

```bash
uv run mkdocs build --strict
```

### Docstring coverage

```bash
uv run interrogate packages/weevr-core/src/weevr/ packages/weevr/src/weevr/ --fail-under 90
```

All checks run in CI use the same commands and are pinned to the same Python version.

## Documentation

Documentation source files live in `docs/` and are built with [MkDocs](https://www.mkdocs.org/). Site configuration is defined in `mkdocs.yml`.

### Preview locally

Start a local dev server that watches for changes:

```bash
uv run mkdocs serve
```

This opens a preview at [http://127.0.0.1:8000](http://127.0.0.1:8000).

### Build and validate

Run a strict build to catch warnings and broken links:

```bash
uv run mkdocs build --strict
```

### Adding a new page

1. Create a new `.md` file under `docs/` (or a subdirectory)
2. Add the file path to the `nav:` section in `mkdocs.yml`
3. Verify the page renders correctly with `uv run mkdocs serve`

### Markdown linting

```bash
npx markdownlint-cli2 "docs/**/*.md"
```

### Spellcheck

```bash
npx cspell "docs/**/*.md"
```

If a term is flagged incorrectly, add it to `.cspell.json`.

### D2 diagrams

Documentation pages use [D2](https://d2lang.com/) for inline diagrams. The
`mkdocs-d2-plugin` renders D2 fenced code blocks into SVG at build time using
the ELK layout engine.

#### Install D2 locally

D2 is a standalone binary. Install it with the official script:

```bash
curl -fsSL https://d2lang.com/install.sh | sh -s --
```

Or download a release from <https://github.com/terrastruct/d2/releases> and
place the `d2` binary on your `PATH`.

CI builds the docs with the D2 version pinned in
`.github/actions/install-d2/action.yml`. To match it locally, pass that
version to the script, for example `sh -s -- --version v0.9.0`.

Verify:

```bash
d2 --version
```

#### Author a diagram

Add a fenced code block with the `d2` language tag directly in a markdown page:

````markdown
```d2
direction: right
Source -> Transform -> Target
```
````

D2 blocks are rendered inline as SVG during `mkdocs build`. No separate image
files are committed.

#### Preview diagrams

```bash
uv run mkdocs serve
```

The local dev server renders D2 blocks live, so you can iterate on diagram
source and see results immediately.

#### Conventions

* Use `direction: right` for pipeline flows, `direction: down` for hierarchies.
* Keep diagrams focused — one concept per diagram.
* Use descriptive node labels, not abbreviations.
* Diagrams use the ELK layout engine by default (configured in `mkdocs.yml`).

## Docstring standards

All public modules, classes, functions, and methods require docstrings following [Google style](https://google.github.io/styleguide/pyguide.html#38-comments-and-docstrings).

### Required structure

* **One-line summary**: imperative mood, ending with a period.
* **Args**: document each parameter with name, type, and description.
* **Returns**: describe the return value and type.
* **Raises**: list exceptions the function may raise.
* **Example**: optional usage snippet for non-trivial APIs.

### Example

```python
def resolve_thread(name: str, config: dict[str, Any]) -> Thread:
    """Resolve a thread definition from raw config.

    Args:
        name: Unique thread identifier within the weave.
        config: Raw YAML-parsed dictionary for this thread.

    Returns:
        A fully resolved Thread with validated source, transforms, and target.

    Raises:
        ConfigError: If required keys are missing or values are invalid.

    Example:
        >>> thread = resolve_thread("orders", raw_config["threads"]["orders"])
        >>> thread.target.mode
        'overwrite'
    """
```

### Enforcement

* **Ruff D-series rules** check docstring format and content at lint time.
* **interrogate** measures docstring coverage across the package. The CI threshold is 90%.

## Logging and log levels

weevr is a library and configures no logging. The `weevr` logger gets a
`NullHandler` at import and nothing else: never add a handler, call
`setLevel`, or touch the root logger. Users see a run's output through
its telemetry sinks, so anything a user should see is a telemetry record
(a lifecycle event or a coded diagnostic), not a log call.

Each module logs through `logging.getLogger(__name__)`, so every logger
sits under `weevr` and an application can filter weevr's output by
logger name.

What belongs at each level:

* **INFO** — nothing new. Run, node and action progress already reaches
  users as lifecycle records, mirrored to the `weevr.telemetry.records`
  logger. Do not add INFO log calls that repeat them.
* **WARNING and ERROR** — a problem the run survives but that no
  diagnostic reports, such as a telemetry failure that must never fail
  the run. A problem a user should act on is a diagnostic instead.
* **DEBUG** — internal detail for whoever is debugging weevr itself:
  cache decisions, plan choices, repeated failures already logged once.

## Adding examples

Example YAML configurations live in `examples/`. Each example must be a complete,
valid weevr config that loads on its own. A thread, for example, needs at minimum:

```yaml
# examples/my_example.thread
kind: thread
config_version: "2.0"
name: my_example   # must match the filename stem, or omit it
sources:
  source_table:
    type: delta
    alias: raw.source_table
target:
  alias: curated.my_example
```

### Guidelines

* Keep examples focused on a single concept or use case
* Include inline comments explaining non-obvious settings
* Name the file after the config's `name` (the loader rejects a mismatch)
* Keep weave and loom examples self-contained: define their threads (and the loom's
  weaves) inline rather than referring to files that don't exist in `examples/`
* `tests/weevr/test_examples.py` loads every example through the real config loader
  in CI; if an example needs a required param, add it to `REQUIRED_PARAMS` in that test
* When adding a new example, update `examples/README.md` with a short description

## A note on documentation contributions

Documentation updates are welcome but not required from external contributors. Maintainers handle doc maintenance for code changes, so feel free to focus on code and tests.

## Branching model

* `main`: development of weevr 2.0
* `1.x`: maintenance of weevr 1.x. The published documentation is built from this branch.
* Create feature branches from the branch your change is for, and open the pull request
  against it. A fix for released 1.x behavior goes to `1.x`; maintainers forward-port it
  to `main` when the affected code still exists there.
* Keep branches short-lived and focused

Recommended branch name patterns:

* `feat/<topic>`
* `fix/<topic>`
* `chore/<topic>`
* `docs/<topic>`
* `ci/<topic>`

## Pull request guidelines

### Scope and size

* One logical change per pull request
* Avoid mixing unrelated concerns (for example, tooling + design + behavior changes)
* If a change affects CI, release configuration, or repository scaffolding, keep the PR strictly scoped to that concern

### Pull request titles (Release Please)

This repository uses **Release Please** for versioning and changelog generation. Release notes are primarily derived from **pull request titles**.

Pull request titles **must** follow Conventional Commit style:

* `feat(<scope>): <summary>` – new feature
* `fix(<scope>): <summary>` – bug fix
* `chore(<scope>): <summary>` – maintenance or tooling
* `refactor(<scope>): <summary>` – refactoring without behavior change
* `test(<scope>): <summary>` – tests only
* `ci(<scope>): <summary>` – CI or GitHub workflow changes

Documentation-only changes use `chore(docs): <summary>`, not `docs:`, because
Release Please cuts a patch release for `docs:` titles.

Scopes: `config`, `engine`, `model`, `operations`, `state`, `telemetry`, `errors`,
`ci`, `deps`, `build`, `meta`, `docs`, `examples`, `devcontainer`.

Examples:

* `feat(engine): add parallel thread execution`
* `fix(config): resolve variables in nested maps`
* `chore(docs): add observability guide`

### Breaking changes

If a change introduces a breaking change, indicate it explicitly using one of the following:

* Add `!` after the scope: `feat(<scope>)!: <summary>` or `fix(<scope>)!: <summary>`
* Include a `BREAKING CHANGE:` section in the pull request description

### Merge strategy

Preferred merge strategy is **Squash and merge** so the pull request title becomes the authoritative release note entry.

## Contributor License Agreement (CLA)

All contributors must sign the weevr Contributor License
Agreement before their first pull request can be merged. The
CLA establishes a clear chain of intellectual property rights
for the Project while providing contributors with strong
assurances that weevr's core will remain open source under a
permissive license.

### Why a CLA?

The CLA assigns copyright to the Project Maintainer so that
the Project has a single, clean IP owner who can enforce the
license and defend contributors' work. In exchange, the CLA
contractually guarantees:

* **License-back**: You receive a perpetual, irrevocable
  license to your own contributions and any derivatives.
* **Permissive open-source commitment**: The core engine
  and framework will always be distributed under a
  permissive OSI-approved license (currently Apache 2.0).
  Relicensing to a proprietary, source-available, or
  copyleft license requires written consent from affected
  contributors.
* **Successor binding**: These commitments transfer to any
  future maintainer or entity — they cannot be dropped
  during an ownership change.

### Which CLA applies to you?

* **Individual contributors**: Sign the
  [Individual CLA](CLA-I.md). The CLA Assistant
  bot will prompt you automatically on your first pull
  request.
* **Contributing on behalf of your employer**: Your
  organization must sign the
  [Entity CLA](CLA-E.md). Contact the maintainers
  to arrange signing.

### Signing process

The CLA Assistant bot is configured as a required status
check. On your first pull request, the bot will comment with
a link to review and accept the CLA. Once signed, the check
turns green and no further action is needed for future
contributions.

### Our commitment to contributors

weevr uses a CLA with copyright assignment so that the
project has a single, clear IP owner who can enforce the
license and defend the community's work without needing to
coordinate with every individual contributor. We recognize
that copyright assignment is a significant ask. In return,
the CLA provides enforceable guarantees — not aspirational
promises — that protect your contributions:

* The core engine will always be distributed under a
  permissive open-source license from an explicit
  allowlist (currently Apache 2.0).
* You receive an irrevocable license back to your own
  work, including the right to create derivatives.
* These commitments bind any future successor entity.
  They cannot be dropped during an ownership change,
  acquisition, or transfer.
* If governance of the project changes, we will
  communicate those changes transparently and in
  advance.

Our intent is to build an open ecosystem around weevr.
Adjacent services and tooling may be offered under
separate terms, but the core remains open. The CLA
ensures that this is a contractual obligation, not just
a statement of intent.

## Commit sign-off (DCO)

This repository **enforces the Developer Certificate of Origin (DCO)**. All commits included in a pull request **must** contain a `Signed-off-by:` line.

The DCO check is enforced via a GitHub App and is a required status check for merging into `main`.

### How to sign off commits

To sign off a commit manually:

```bash
git commit -s -m "chore: update CI"
```

To automatically sign off all future commits:

```bash
git config --global format.signoff true
```

### Fixing a missing sign-off

If a commit was created without a sign-off, you can amend it:

```bash
git commit --amend --signoff
git push --force-with-lease
```

For multiple commits, use an interactive rebase and amend each commit before force-pushing.

Commits created via the GitHub web UI or certain merge strategies may not include a sign-off. Contributors are encouraged to use local commits and the Squash and merge strategy to avoid DCO issues.

## Code of Conduct

By participating in this project, you agree to follow the repository Code of Conduct. See `CODE_OF_CONDUCT.md` for details.
