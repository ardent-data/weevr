# Contributing

This page covers everything you need to contribute to weevr -- from
environment setup to submitting a pull request. It extends the root
`CONTRIBUTING.md` with documentation-specific workflows.

## Prerequisites

- **Python 3.13** -- the development environment matches Fabric Runtime
  2.0, which ships Python 3.13. The version is pinned via `.python-version`.
- **uv** -- Used for dependency management, virtual environment creation,
  and running all project commands.
- **Git** -- Configured with your name and email for commit sign-off.

## Initial setup

Clone the repository and install all development dependencies:

```bash
git clone https://github.com/ardent-data/weevr.git
cd weevr
uv python install 3.13
uv sync --dev
```

This creates a `.venv` directory (ignored by git) with all runtime and
dev dependencies including Ruff, Pyright, pytest, MkDocs Material, and
mkdocstrings.

## Devcontainer

The repository's devcontainer provides the toolchain, plus the Fabric tools
`fab`, `az` and `azcopy`. Its shell runs in UTC.

`fab auth login` needs a real terminal, so run it from an interactive shell
rather than a one-shot command. The token cache stays inside the container, so
repeat the login after a rebuild.

The devcontainer sets `PYSPARK_PYTHON` to its Python 3.13 virtual environment.
The test suite replaces it with the interpreter running pytest. A script that
starts Spark from another environment must set it to that environment's
Python, or Spark workers start on the wrong interpreter.

## Running checks locally

Before opening a pull request, run all four checks and confirm they pass.

### Linting

```bash
uv run ruff check .
```

Ruff enforces rules from the E, F, I, UP, B, SIM, and D (Google-style
docstrings) rule sets. Line length is 100 characters.

### Formatting

```bash
uv run ruff format --check .
```

Ruff formats with double quotes, 4-space indentation, and a 100-character
line limit. Run `uv run ruff format .` before committing to apply it.

### Type checking

```bash
uv run pyright .
```

Pyright runs in standard mode. It checks `weevr-core` against Python 3.12,
its lowest supported version, and the engine and tests against 3.13. All
public functions must have type annotations.

### Tests

```bash
uv run pytest
```

Tests live in `tests/weevr/` and mirror the source layout under
`packages/weevr/src/weevr/` and `packages/weevr-core/src/weevr/` (both
wheels share the `weevr` namespace package; tests stay flat under
`tests/weevr/`). Two marked groups are excluded by default. Tests
marked with `@pytest.mark.spark` require PySpark and Delta Lake. Run
them explicitly with:

```bash
uv run pytest -m spark
```

Mark only the tests that start a Spark session: the default suite runs
without a JVM, so a file-level `pytestmark = pytest.mark.spark` keeps
Spark-free tests out of it. For a Delta table that tests only read, use
the module-scoped `module_delta_path` fixture so it is written once per
module; keep targets and any table a test writes on `tmp_delta_path`.

Tests marked with `@pytest.mark.install_smoke` build both wheels and
install them into isolated virtual environments. The release workflow
runs them before publishing; run them locally with:

```bash
uv run pytest -m install_smoke
```

The default suite runs faster across all CPU cores with `-n auto`.
Keep the Spark tests at one or two workers
(`-m spark -n 2`): each worker starts its own Spark session and JVM.

```bash
uv run pytest -n auto
```

For verbose output and coverage:

```bash
uv run pytest -v --cov
```

### Spark stack

The development environment matches Fabric Runtime 2.0: Python 3.13, PySpark
4.1.1 and Delta 4.2.0. CI runs the default suite and the Spark suite on that
stack, and installs the `weevr-core` wheel alone on Python 3.12 to validate the
examples. Runtime 1.3 is tested on the `1.x` branch.

CI doesn't test the same inputs twice. The Spark Tests workflow keys the suite
on every file a test can read (`scripts/input_fingerprint.py`) and the locked
Python, PySpark, Delta and Java versions, and when an earlier run with the same
key passed in the last 14 days, it reuses that run: the `spark-tests` check is
green and its summary links the run it reused. A merge of an up-to-date pull
request, and the release commit after it, usually reuse the pull request's run.
A run is reused only when its evidence record (`evidence-<key>`, written by
`scripts/evidence.py`) names the same key and the head commit of the run that
wrote it; a record that doesn't match is skipped, and its reason is in the
summary. To force a full run, start Spark Tests by hand with `fresh` set, from
the Actions tab or with:

```bash
gh workflow run spark-tests.yaml -f fresh=true --ref <branch>
```

A new push to a pull request cancels that pull request's runs still in
progress. Pushes to `main` and `1.x` are never cancelled.

Spark tests are excluded from the default run:

```bash
uv run pytest -m spark -n 2
```

CI runs them twice, with ANSI mode off and on: weevr's own operations must give
the same results in both. To run them with it on:

```bash
WEEVR_TEST_ANSI=true uv run pytest -m spark -n 2
```

The first Spark run downloads the Delta 4.2 JARs; run it with `-n 1` once so
parallel workers don't race the download.

### Guarantees and the tests that guard them

[Guarantees](reference/guarantees.md) lists what weevr promises about data.
Each guarantee has a name, registered in `tests/assurance/guarantees.yaml`, and
the tests that check it cite that name with a marker:

```python
@pytest.mark.guarantee("scd2.one-current-row-per-key")
def test_changed_row_versioned(spark, tmp_delta_path): ...
```

A marker with an unregistered name stops the test run at collection. To add a
guarantee, add its wording under an anchored heading on the guarantees page,
its registry entry and its markers in the same pull request.

A test counts as proof only once it has been seen failing. Break the behavior
the guarantee describes (the smallest change that breaks it, not a crash), run
the test and watch it fail, revert the break, then record what you broke:

```python
@pytest.mark.guarantee(
    "scd2.one-current-row-per-key", control="leave the closed row flagged current"
)
```

To see every guarantee, the tests that cite it, and which of them have a
recorded control:

```bash
uv run python scripts/assurance/guarantee_index.py
```

Oracles that compare DataFrames name how strictly they compare with
`assert_frames_equal(actual, expected, mode=...)` from `tests/assurance/frames.py`:
`exact`, `multiset`, `multiset-values` or `set`. Property tests run under the
derandomized `ci` Hypothesis profile unless `HYPOTHESIS_PROFILE` names another
(`milestone`, `campaign`, `dev`). Decorate a property with
`@requires_cases(...)` from `tests/assurance/vacuity.py` so it fails when it
never reaches the inputs it exists for.

Changes to these files and markers can weaken the tests without failing any of
them, so each pull request's Code Quality summary lists them for review
(`scripts/assurance/asset_diff.py`).

### Assurance families and runs

`tests/assurance/scopes.yaml` groups the checks into families. Each family
declares the code it covers (globs), a risk class (`data-integrity`, `semantic`
or `other`) and, once it has one, a mechanism: the command that runs its
checks, the files that define them and a time budget. A family without a
mechanism only classifies code. Every glob must match at least one tracked
file, so a typo can't quietly narrow a scope.

On a pull request, each family with a mechanism runs in the `targeted` job of
Spark Tests when its own evidence misses (its files, its mechanism or the
environment changed since a passing run) and is reused otherwise. A family
whose checks already run in another job of every pull request names that job
in `runs_in` and is left out of the `targeted` job: the suite runs in Spark
Tests' own jobs, and the core properties in the default suite (Code Quality).
The `mutation` family declares `runs_in: assurance`: it never runs on a pull
request, only in milestone runs (see [Mutation assurance](#mutation-assurance)).
To see which families and which risk class a change touches:

```bash
uv run python scripts/assurance/classify.py --diff origin/main
```

The slower runs are started by hand in the Assurance workflow:

```bash
# Every family, reusing milestone evidence from the last 90 days
gh workflow run assurance.yaml -f profile=milestone
# Before a release: run every family regardless of evidence
gh workflow run assurance.yaml -f profile=milestone -f fresh=true
# Randomized property tests under a recorded seed; never reused
gh workflow run assurance.yaml -f profile=campaign
# Score only the held-out mutants committed to a branch (see below)
gh workflow run assurance.yaml --ref <branch> -f profile=milestone -f mutants=fresh
```

`fresh` and `mutants` are different inputs: `fresh=true` ignores evidence,
`mutants=fresh` chooses which mutants are scored.

Each run publishes a report: every family's result and wall time, and the
guarantee gaps (guarantees no test cites, citing tests with no recorded
control, unverified assumptions) against `tests/assurance/gap-baseline.json`.
A count above its baseline fails the run. Lower the baseline when a count
drops; raising it weakens the tests and needs a maintainer's approval. The
Code Quality summary lists changes to the scope declarations and the baseline
with the other assurance assets.

### The write-path checks

`tests/assurance/write_path/` checks what each write leaves in the target:
merge, standard and history-tracking dimensions, CDC, a `delta_cdf` change
feed, schema drift, a rewound source, and batches the docs say must fail.
Each check writes a small project, runs it through the public `Context` API
and compares the target with a model of the documented rules
(`model.py`, each rule citing the docs section it comes from). A change feed is
also compared with the upstream table it follows.

The checks carry the `differential` marker, which the default run and
`-m spark` leave out. They are the `write-path` assurance family:

```bash
# The pull-request run (the ci profile)
uv run python scripts/evidence.py run write-path
# Five value fills per configuration, as a milestone run uses
HYPOTHESIS_PROFILE=milestone uv run python scripts/evidence.py run write-path
```

The run ends with a summary per family (sequences, lanes, runs and the lane
results a known divergence decided). Its hooks live in the directory's own
`conftest.py`, so a run that doesn't name `tests/assurance/write_path` may not
print it; the checks themselves run either way.

On the CI runner the `ci` profile takes about 7 minutes on four workers, and
its budget is 8, so the job ends before the suite job beside it. A change that
adds runs should stay within that; measure with `--durations=0`.

**Reading a failure.** One test runs one configuration over a few runs, with
many independent keys ("lanes") packed into each batch. A failure names the
configuration, the run, and each differing lane with its key, its history
(the step taken each run, such as `new > changed > to_null`), the expected,
actual and documented rows, and the batches. Each differing lane ends with a
replay command:

```bash
WRITE_PATH_LANE=9 HYPOTHESIS_PROFILE=ci uv run pytest -o addopts= -m differential \
  'tests/assurance/write_path/test_scd2.py::test_scd2_follows_the_documented_rules[c1-f3]'
```

It reruns that lane alone (several lanes: `WRITE_PATH_LANE=3,9`); a campaign
run's command also carries its `--hypothesis-seed`. A lane that
fails alone is the smallest case to debug; one that passes alone but fails
packed means lanes interact, which is a harness bug.

**Engine or model?** Read the rule the model applies and the docs section it
cites. If the engine does what the docs say, the model is wrong: fix it and add
a worked example to `test_model.py`. If the engine differs from the docs, it's
a defect: report it, and never change the model to agree with the engine.

**Adding a case.** `specs.py` declares each family's factors (table-level
options, fixed for a configuration) and steps (what happens to one lane's key
from one run to the next). A covering array picks the configurations and
histories so every pair of factor values and every allowed step transition
appears; `test_lanes.py` fails when the array stops reaching one. To add a
factor value or a step, add it to the spec, teach the model the documented
rule (with a worked example in `test_model.py`), and teach the lane generator
in `lanes.py` the values for a new step.

**Known divergences.** `divergences.py` lists documented behavior the engine
doesn't follow yet, each with the fix it needs. For its families, the model
expects the engine's behavior, and a failure still shows the documented rows.
An entry that no case needs fails `test_divergences.py`, and once the engine
follows the docs the checks fail with a request to remove the entry: the pull
request that fixes the engine removes it. Adding or widening an entry stops the
checks from reporting a defect, so it needs a maintainer's approval and an
issue for the fix. The Code Quality summary lists changes to the model, the
mirror, the divergences and the specs as `reference-model`.

### The core property tests

`tests/assurance/core/` checks the engine's logic that needs no Spark session
with generated inputs:
weave planning (dependency order, cycles, several writers of one target),
inheritance across project, loom, weave and thread, conditions (the grammar,
and `${param.x}` references as values), and the duration, pointer and
table-name helpers. Each area has a reference model written from the docs, a
`*_model.py` file whose rules quote the section they come from, and the
properties compare the engine with it.

The properties are plain tests, so the default run includes them under the
derandomized `ci` profile (50 examples each). Milestone and campaign runs use
them as the `core-properties` family with more examples, or random seeds:

```bash
uv run pytest tests/assurance/core
HYPOTHESIS_PROFILE=milestone uv run python scripts/evidence.py run core-properties
```

**Reading a failure.** Hypothesis prints the smallest input it found
("Falsifying example") and the assertion that broke. Under `ci` the run is
derandomized, so rerunning the same test reproduces it. A campaign failure
prints its seed; pass it back with `--hypothesis-seed=<seed>` and
`HYPOTHESIS_PROFILE=campaign`.

**Engine or model?** As with the write-path checks, read the rule in the model
and the docs section it quotes. Where the docs don't decide a case, the
generator leaves it out, or the property accepts every reading the docs allow
(each model's docstring lists these cases). It never copies the engine's choice.

**Adding a property.** Write the documented rule into the model with a worked
example, then the property. Name the cases the property must reach with
`@requires_cases` and count them with `hit()`, so it can't pass by never
generating them. Then break the engine on purpose, the smallest change that
breaks the rule, and watch the property fail. If it doesn't, the generator
misses the case: add it, required. Revert the break and record it as
`control=` on the guarantee the property cites.

### The protocol model

`tests/assurance/protocol/` checks the incremental watermark protocol: how a
run captures, writes, saves its watermark and exports, and how the next run
recovers when one of those steps fails. Two parts check it:

- `IncrementalProtocol.tla` is a TLA+ model of one thread. The TLC model checker
  explores every interleaving of runs, source commits, other writers and
  failures within small bounds. `scenarios.yaml` lists one scenario per
  assumption or documented trade-off, such as overlapping runs, clock skew or
  watermark ties, with the outcome TLC must find: clean, or the invariant it
  breaks.
- The tests beside it drive the real executor. `test_crash_points.py` stops a
  run at each step and checks the next runs recover. `test_interleavings.py`
  replays every scenario TLC finds a violation in, and asserts the engine
  behaves the same way.

The model tests carry the `tla` marker and need Java 17, the same Java the
Spark tests use. They download the pinned TLC release once and check its
checksum (`tlc.py`); `WEEVR_TLC_CACHE` chooses where it's kept. The engine
tests are Spark tests. Run both as the `protocol` family:

```bash
uv run pytest -o addopts= -m tla tests/assurance/protocol
uv run python scripts/evidence.py run protocol
```

**Reading a failure.** A scenario that ends differently from what it declares
prints TLC's trace: the states from the start to the one that breaks the
invariant, each labeled with the step that led to it. A failing engine test
prints the target's rows and the exports.

**Changing the protocol.** Change the model first and run the scenarios. If an
outcome changes, decide whether the change is intended, update `scenarios.yaml`,
and then the engine and its replays. A new scenario that TLC finds a violation
in needs a replay test (`replay:` in `scenarios.yaml`). If it relaxes a
registered trusted assumption, it names that assumption (`assumption:`).

### Mutation assurance

Mutation assurance measures whether the tests would notice a bug. A mutant is
a patch that puts a plausible bug into the engine. The tests **kill** it when
a test that passes on clean code fails with the patch applied, and passes
again when the patch is removed. A mutant no test kills **survives**.
Detection is always measured this way, never inferred from which code a test
reaches.

**The curated library.** `tests/assurance/mutants/library.yaml` lists the
curated mutants: each one's patch (in `patches/`), the registered guarantee
it breaks, its risk class (`data-integrity`) and where it came from
(`re-injected-regression`, `concern-directed`, or `held-out-survivor`). The
default suite checks the manifest: every guarantee is registered and every
patch stays inside the `mutation` family's scope. A milestone run of the
Assurance workflow scores each curated mutant in its own job. Each job runs
the suite plus every family whose scope covers the patched files. The report
lists the kill matrix (mutant, guarantee, verdict, killing tests, time), and
any curated mutant that survives, no longer applies, or errors fails the
run. A test that also fails on clean code is listed as flaky and never counts
as a kill.

**Scoring locally.** `scripts/assurance/mutation.py` applies a patch, runs
the commands you give it, reverts, and re-runs the failing tests on clean
code. It edits tracked files, so run it in a checkout nothing else is using,
such as a dedicated worktree:

```bash
uv run python scripts/assurance/mutation.py check-apply
uv run python scripts/assurance/mutation.py plan   # each mutant's commands
uv run python scripts/assurance/mutation.py score <id> --out result.json \
  --commands '[["uv", "run", "pytest", "-o", "addopts=", "-m", "spark", "tests/weevr/operations"]]'
```

**Adding a mutant.** A curated mutant enters only once a test kills it.
Write the patch with `git diff -- packages/ > patches/<id>.patch` (name it by
what it breaks), add its entry, and show it killed with `score`. A
data-integrity defect fix is the usual source: the fix's regression test
kills the re-injected bug.

**Rebasing and retiring.** When code moves and a patch no longer applies,
the milestone run fails until the patch is rewritten to the same bug on the
new code. Retire a mutant when it is equivalent (no input can tell it from
clean code) or subsumed (another mutant on the same guarantee is killed by
every test that kills it). Retiring a mutant that still breaks its guarantee
weakens the tests and needs a maintainer's approval. The Code Quality summary
lists library and patch changes with the other assurance assets.

**mutmut on the core.** A milestone run also runs mutmut on the Spark-free
core modules listed in `tests/assurance/mutants/mutmut-floor.json`. mutmut
can't handle the two packages' separate source roots, so it runs on a merged
copy, never the checkout. Each module's score (killed over killed plus
survived) is held to its floor in that file. A score below the floor fails
the run. A score above it is reported so the floor can be raised; lowering a
floor or dropping a module weakens the tests. Run it locally with:

```bash
uv run python scripts/assurance/mutation.py mutmut --out mutmut.json
```

**Held-out mutants.** A held-out mutant is written fresh for one run, by
someone who hasn't seen the tests, to estimate what the tests miss. A batch
is committed to a short-lived branch under `tests/assurance/mutants/fresh/`
(never to `main`) and scored with `mutants=fresh`. The report gives the
held-out kill rate per guarantee and lists the survivors. Survivors don't fail
the run, but each one is followed up: a new test (and, for a data-integrity
bug, a curated entry), or a reason why it doesn't matter.

## Branching model

Create feature branches from `main`. Never commit directly to `main`.

| Pattern        | Purpose |
|----------------|---------|
| `feat/<topic>` | New feature |
| `fix/<topic>`  | Bug fix |
| `chore/<topic>`| Maintenance or tooling |
| `docs/<topic>` | Documentation only |
| `ci/<topic>`   | CI/CD changes |

Keep branches short-lived and focused on a single logical change.

## Commit sign-off (DCO)

Every commit must include a `Signed-off-by` line. This is enforced by a
GitHub App and is a required status check.

```bash
git commit -s -m "feat(config): add variable interpolation"
```

To automatically sign off all commits:

```bash
git config --global format.signoff true
```

If you forget the sign-off, amend the commit:

```bash
git commit --amend --signoff
git push --force-with-lease
```

## Pull request guidelines

### Scope

- One logical change per PR
- Do not mix unrelated concerns (e.g., a new feature with a CI change)

### PR title format

PR titles must follow **Conventional Commits** syntax. This project uses
Release Please for versioning, and PR titles become changelog entries.

```text
feat(engine): add parallel thread execution
fix(config): resolve variable substitution in nested maps
chore(ci): pin ruff version in workflow
chore(docs): add observability guide
```

Always include the component scope in parentheses. Documentation-only
changes use `chore(docs)`, not `docs`, because Release Please cuts a patch
release for `docs` titles.

### Breaking changes

Indicate breaking changes with `!` after the type:

```text
feat(model)!: rename thread execution fields
```

Or include a `BREAKING CHANGE:` section in the PR description.

### Merge strategy

Use **Squash and merge** so the PR title becomes the single commit
message on `main`.

### PR template

The repository includes a pull request template at
`.github/pull_request_template.md`. Fill in all sections: Summary, Why,
What changed, How to test, Release/Versioning, and Notes.

## Code style

| Setting          | Value |
|------------------|-------|
| Line length      | 100 characters |
| Quotes           | Double |
| Indentation      | 4 spaces |
| Import order     | isort via Ruff (`weevr` as first-party) |
| Docstrings       | Google style, required for public APIs |
| Line endings     | LF (Unix) |
| Trailing space   | Remove |
| Final newline    | Required |

## Documentation workflow

The documentation site is built with [MkDocs Material](https://squidfunk.github.io/mkdocs-material/)
and API references are generated by
[mkdocstrings](https://mkdocstrings.github.io/).

### Serving docs locally

Start a local development server with hot reload:

```bash
uv run mkdocs serve
```

This serves the site at `http://127.0.0.1:8000` and automatically rebuilds
when you save changes to any Markdown file or `mkdocs.yml`.

### Building docs

Run a strict build to catch warnings and broken links:

```bash
uv run mkdocs build --strict
```

The `--strict` flag treats warnings as errors. CI runs this same command,
so fix any warnings locally before pushing.

### Adding a new documentation page

1. Create a new `.md` file in the appropriate `docs/` subdirectory.
2. Add the page to the `nav` section in `mkdocs.yml`.
3. Verify it renders correctly with `uv run mkdocs serve`.

The nav structure in `mkdocs.yml` controls the sidebar and top-level tabs.
Pages not listed in `nav` are still accessible by URL but will not appear
in navigation.

### Documentation structure

```text
docs/
  index.md                          -- Home page
  tutorials/                        -- Step-by-step learning guides
  how-to/                           -- Task-oriented recipes
  reference/                        -- YAML schema, API docs, config keys
    yaml-schema/
    api/
  concepts/                         -- Architecture and design explanations
  guides/                           -- Operational guides (Fabric, observability)
  faq.md                            -- Frequently asked questions
  contributing.md                   -- This page
  release-notes/                    -- Per-version release notes
```

This follows the [Diataxis](https://diataxis.fr/) documentation framework:
tutorials, how-to guides, reference, and explanation.

### Writing conventions

- **Headings** -- Use `#` for the page title (one per page), `##` for
  sections, `###` for subsections.
- **Admonitions** -- Use MkDocs Material admonitions for callouts:

    ```markdown
    !!! note "Title"

        Admonition body text.

    !!! tip

        Tip without a custom title.

    !!! warning

        Warning about a common pitfall.
    ```

- **Code blocks** -- Always specify the language for syntax highlighting
  (`python`, `yaml`, `bash`, `json`, etc.).
- **Line length** -- Keep lines under 100 characters where practical. Long
  URLs and code blocks are exceptions.
- **Links** -- Use relative paths for internal links
  (`../concepts/thread-weave-loom.md`). Use absolute URLs only for
  external sites.

### Versioned documentation

The project uses [mike](https://github.com/jimporter/mike) for doc
versioning. Version management is handled by the release workflow -- you
do not need to interact with mike during normal development. Just write
docs against the current version.

### API documentation

API reference pages in `docs/reference/api/` use mkdocstrings to render
docstrings from source code:

```markdown
::: weevr.context.Context
```

When you add or modify a public class or function, ensure it has a
Google-style docstring. mkdocstrings will automatically pick up the
changes.

## CI checks

All pull requests run the following checks in GitHub Actions:

| Check               | Command |
|---------------------|---------|
| Lint                | `uv run ruff check .` |
| Format              | `uv run ruff format --check .` |
| Type check          | `uv run pyright .` |
| Tests               | `uv run pytest` |
| Docstring coverage  | `uv run interrogate packages/weevr-core/src/weevr/ packages/weevr/src/weevr/ --fail-under 90` |
| DCO sign-off        | GitHub App check |

All checks must pass before a PR can be merged.

## Project structure

weevr ships as two PyPI distributions sharing the `weevr` namespace
package, declared as a uv workspace at the repository root.

```text
packages/
  weevr-core/             -- Pure-Python validation, planner, telemetry contracts
    src/weevr/            -- Namespace contributions (no shared __init__.py)
    pyproject.toml        -- name = "weevr-core"
  weevr/                  -- Spark engine and runtime helpers
    src/weevr/            -- Namespace contributions, owns weevr/__init__.py
    pyproject.toml        -- name = "weevr"; depends on weevr-core
tests/weevr/              -- Tests (flat; mirrors both packages' src layouts)
docs/                     -- Documentation source (MkDocs)
.github/                  -- Workflows, templates, CODEOWNERS
mkdocs.yml                -- MkDocs configuration
pyproject.toml            -- Workspace declaration + per-tool config
```

The decision rule for new modules: a module belongs in `weevr-core`
*only if its concern could sensibly exist outside an engine run*
(schemas, config resolvers, the planner graph, telemetry contract
types). Anything that orchestrates execution, touches Spark, talks to
the Fabric runtime, or coordinates state lives in the engine wheel.

Test files mirror the source layout. If you add
`packages/weevr-core/src/weevr/config/macros.py`, the corresponding
test file goes in `tests/weevr/config/test_macros.py`. See the
[workspace layout section in `CONTRIBUTING.md`](https://github.com/ardent-data/weevr/blob/main/CONTRIBUTING.md#workspace-layout)
for the full federated-namespace rules and the
`install_smoke`-marked dual-install lock test.

## Getting help

- Open an [issue](https://github.com/ardent-data/weevr/issues) for bug
  reports or feature requests.
- Check the [FAQ](faq.md) for common questions.
- Review existing PRs for examples of the expected contribution style.
