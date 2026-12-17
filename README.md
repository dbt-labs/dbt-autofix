# dbt-autofix

dbt-autofix automatically scans your dbt project for deprecated configurations and updates them to align with the latest best practices. This makes it easier to resolve deprecation warnings introduced in dbt v1.10 as well as prepare for migration to the dbt v2 engine.

***NEW in version 0.17.0***: dbt-autofix can now check package dependencies for compatibility with dbt v2 and automatically upgrade packages to newer compatible versions. See `packages` in the `Usage` section below for more detail.

There will also be cases that dbt-autofix cannot resolve and require manual intervention. For those scenarios, using AI Agents can be helpful see the below section on [Using `AGENTS.md`](#using-agentsmd). Even if you don't intend to use LLMs, the [`AGENTS.md`](./AGENTS.md) can be a very helpful guidance for work that may need to be done after autofix has done it's part.


## Deprecation Coverage - Project Files

The following deprecations are covered by `dbt-autofix deprecations`:

| Deprecation Code in dbt Core      | Files             | Handling                                                                                         | Support | Behavior Change |
| --------------------------------- | ----------------- | ------------------------------------------------------------------------------------------------ | ------- | --------------- |
| `PropertyMovedToConfigDeprecation`    | YAML files        | Move all deprecated property-level configs under `config:` in YAML files across all resource types (models, exposures, owners, etc)      |   Full  | No |
| `CustomKeyInObjectDeprecation`    | YAML files        | Move all models extra config (not valid or custom) under `meta:` and `meta` under `config:`      |   Full  | No |
| `CustomKeyInConfigDeprecation`    | YAML, SQL, Python | Move custom configs in `config:` blocks to `meta` and update Python `config.get()` calls to access from `meta` |   Full  | No |
| `DuplicateYAMLKeysDeprecation`    | YAML files        | Remove duplicate keys in YAML files, keeping the second one to keep the same behaviour           |   Full  | No |
| `CustomTopLevelKeyDeprecation` | YAML files | Delete custom top-level key-value pairs in YAML files | Full | No |
| `UnexpectedJinjaBlockDeprecation` | SQL files         | Remove extra `{% endmacro %}` and `{% endif %}` that don't have corresponding opening statements |   Full  | No |
| `MissingPlusPrefixDeprecation` | `dbt_project.yml` | Prefix all built-in configs for models/tests etc... with a `+`                                     | Partial (Does not yet prefix custom configs) | No |
| `ConfigDataPathDeprecation`       | `dbt_project.yml` | Remove deprecated config for data path (now seed)                                                |   Full  | No |
| `ConfigLogPathDeprecation`        | `dbt_project.yml` | Remove deprecated config for log path                                                            |   Full  | No |
| `ConfigSourcePathDeprecation`     | `dbt_project.yml` | Remove deprecated config for source path                                                         |   Full  | No |
| `ConfigTargetPathDeprecation`     | `dbt_project.yml` | Remove deprecated config for target path                                                         |   Full  | No |
| `ExposureNameDeprecation` | YAML files | Replaces spaces with underscores and removes non-alphanumeric characters in exposure names | Full | Yes |
| `ResourceNamesWithSpacesDeprecation` | SQL files, Python files, YAML files | Replaces spaces with underscores in resource names, updating .sql filenames as necessary | Full | Yes |  
| `SourceFreshnessProjectHooksNotRun` | `dbt_project.yml` | Set `source_freshness_run_project_hooks` in `dbt_project.yml` "flags" to true | Full | Yes |
| `MissingArgumentsPropertyInGenericTestDeprecation` | YAML files | Move any keyword arguments defined as top-level property on generic test to `arguments` property | Full | No |
| `StaticAnalysisDeprecation` | `dbt_project.yml`, YAML files, SQL files | Convert boolean `static_analysis` values to the dbt v2 enum (`True`→`baseline`, `False`→`off`) | Full | No |

## Deprecation Coverage - CLI Commands

The following deprecations are covered by `dbt-autofix jobs`:

| Deprecation Code in dbt                        | Handling                              | Support | Behavior Change |
| ---------------------------------------------- | ------------------------------------- | ------- | --------------- |
| `ModelParamUsageDeprecation`                   | Replace -m/--model with -s/--select   |   Full  |       No        |
| `CustomOutputPathInSourceFreshnessDeprecation` | Remove -o/--output usage in `dbt source freshness` commands              |   Full  | Yes |


## Installation

### In dbt Studio

If you are using dbt Studio, no installation is needed. You can run `dbt-autofix` in the Studio command line just like you run other commands like `dbt build`.

### From PyPi

#### With uv (recommended)

We recommend using `uv`/`uvx` to run the package.
If you don't have `uv` installed, you can install `uv` and `uvx`, [following the instructions on the offical website](https://docs.astral.sh/uv/getting-started/installation/).

- to run the latest version of the tool: `uvx dbt-autofix`
- to run a specific version of the tool: `uvx dbt-autofix@0.1.2`
- to install the tool as a dedicated CLI: `uv tool install dbt-autofix`
- to upgrade the tool installed as a dedicated CLI: `uv tool upgrade dbt-autofix`

#### With pip

You can also use `pip` if you prefer, but we then recommend installing the tool in its own Python virtual environment. Once in a venv, install the tool with `pip install dbt-autofix` and then run `dbt-autofix ...` 

### From the source repo

To run it from the git repo directly, install `uv` [following those instructions](https://docs.astral.sh/uv/getting-started/installation/) and then:

run the tool directly
```sh
uvx --from git+https://github.com/dbt-labs/dbt-autofix.git dbt-autofix --help
```

or install it so that it can be run with `dbt-autofix` in the future
```sh
uv tool install --from git+https://github.com/dbt-labs/dbt-autofix.git dbt-autofix
```

## Usage

### `deprecations` - the main one

- `dbt-autofix deprecations`: refactor YAML and SQL files to fix some deprecations
  - add `--path <mypath>` to configure the path of the dbt project (defaults to `.`)
  - add `--dry-run` for running in dry run mode
  - add `--json` to get resulting data in a JSONL format
  - add `--json-schema-version v2.0.0-preview.220` to get the JSON schema from a specific dbt v2 release (by default we pick the latest)
  - add `--select <path>` to only select files in a given path (by default the tool will look at all files of the dbt project)
  - add `--include-packages` to also autofix the packages installed. Just note that those fixes will be reverted at the next `dbt deps` and the long term fix will be to update the packages to versions compatible with dbt v2.
  - add `--include-private-packages` to autofix just the _private_ packages (those not on [hub.getdbt.com](https://hub.getdbt.com/)) installed. Just note that those fixes will be reverted at the next `dbt deps` and the long term fix will be to update the packages to versions compatible with dbt v2.
  - add `--behavior-change` to run the _subset_ of fixes that would resolve deprecations that require a behavior change. Refer to the coverage tables above to determine which deprecations require behavior changes.
  - add `--all` to run all of the fixes possible - both fixes that potentially require behavior changes as well as not. Additionally, `--all` will apply fixes to as many files as possible, even if some files are unfixable (e.g. due to invalid yaml syntax).

Each JSON object will have the following keys:

- "mode": "applied" or "dry_run" 
- "file_path": the full path of the file modified. Each file will appear only once
- "refactors": the list of refactoring rules applied

Calling `deprecations` without `--dry-run` should be safe if your dbt code is part of a git repo. 

Please review the suggested changes to your dbt project before merging to `main` and make those changes go through your typical CI/CD process.


### `packages` - the new one

- `dbt-autofix packages`: scan package dependencies for compatibility with dbt v2 and modify packages.yml or dependencies.yml to upgrade any incompatible packages to a newer compatible version
  - add `--force-upgrade` to override the version range currently defined in your project's packages.yml/dependencies.yml
  - add `--path <mypath>` to configure the path of the dbt project (defaults to `.`)
  - add `--dry-run` for running in dry run mode
  - add `--json` to get resulting data in a JSONL format

If any packages are upgraded, you must run `dbt deps` in your project to install the new versions and update your lock file.

Each JSON object will have the following keys:

- "mode": "applied" or "dry_run" 
- "file_path": the full path of the file modified
- "upgrades": the list of packages upgraded to newer versions
- "unchanged": the list of packages not upgraded and the reason for not upgrading, including:
  - Package is already compatible with dbt v2 and no update is required
  - Package is not compatible with dbt v2 and Package Hub does not have a newer version with dbt v2 compatibility
  - Package has not defined dbt v2 compatibility using `require-dbt-version`

Calling `packages` without `--dry-run` should be safe if your dbt code is part of a git repo. 

Please review the suggested changes to your dbt project before merging to `main` and make those changes go through your typical CI/CD process.

### `jobs`

`dbt-autofix jobs`: update dbt platform jobs steps to use `-s`/`--select` selectors instead of `-m`/`--models`/`--model` which are deprecated in the dbt v2 engine

Run `dbt-autofix jobs --help` to see the required parameters and supported arguments.

This tool requires connecting to the dbt Admin API to retrieve and update jobs which means that the user token or service token used need to have Read and Write access to jobs

Running with `--dry-run`/`d` will output what changes would have been triggered without triggering them

Running with `--behavior-changes` will run the _subset_ of fixes that would resolve deprecations that require a behavior change. Refer to the coverage tables above to determine which deprecations require behavior changes.

### `migrate` - hands-off migration to dbt v2 with your coding agent

`dbt-autofix migrate` takes a dbt v1 project to dbt v2 and needs no one after a few kickoff questions. It is a plain
script that owns the loop, git, dbt and verification, and calls whichever coding-agent CLI you have for the steps
that need judgment: Claude Code (`claude`), Codex (`codex`), OpenCode (`opencode`), Antigravity (`agy`), or any
other through `--agent-cmd`.

```mermaid
flowchart LR
    A[autofix<br/>deterministic] --> B[v2 compiles<br/>static analysis off]
    B --> C[verify<br/>vs original on v1]
    C --> D[static analysis<br/>strict]
    D --> E[final verify]
```

Each phase repeats the same loop for every group of problems (same error code in the same file):

1. an agent implements a fix (agents only edit files; they never run git or dbt),
2. two separate agent calls review the diff, told to assume it is wrong,
3. a fixer applies their feedback,
4. the script checks: the problems are gone, nothing new broke in the edited files, and dbt v1 still compiles,
5. only then it commits just those files. Otherwise it rolls back, retries, and after `--max-attempts` sets the
   group aside for a person and moves on.

No agent pays to work out the same answer twice. When an agent says a problem needs a person, or a v1/v2 difference
is expected, and that the answer holds for a whole kind of problem (an error code, a text such as a function name,
or both), the reviewers check that scope too. Every later problem it covers then gets the same answer without an
agent call, and the report lists each such answer with everything it covered. Later prompts also carry the answers
so far.

Verify compares the migrated project on v2 with the **original** project on v1 (compiled once before any change), so
a fix that changes what a model computes is caught. The agent must then fix it or explain why it is expected, and
the reviewers must agree.

```bash
dbt-autofix migrate --path .                    # asks a few questions, shows an estimate, then runs
dbt-autofix migrate --branch try-v2 --yes       # every commit on one local branch, no questions
dbt-autofix migrate --mode staged               # pause after the v1-compatible fixes so they can merge first
dbt-autofix migrate                             # rerun to resume a stopped or paused run
```

- It only commits to local branches (one stacked branch per phase, or one with `--branch`). It never pushes or
  opens pull requests unless you pass `--open-pr`.
- Kickoff asks: staged or straight to v2, the dev target, the prod target, how production runs today, and the static
  analysis goal (strict by default). Pass them as flags to skip the questions.
- A dbt v2 static-analysis bug is not worked around: that node gets static analysis off with the issue linked, and
  the report lists the issues to upvote.
- Progress: `.dbt-autofix/migrate/progress.log`. State: `state.json` next to it. Every agent prompt and reply is kept
  under `agents/`. The final report is `MIGRATION_REPORT.md`. The folder is excluded from git locally.
- It can be expensive on a large project: the estimate before starting counts problem groups, and the log tracks
  calls, time and, when the agent reports it, cost.

### `verify` - check that v2 compiles the same SQL as v1

`dbt-autofix verify run` compiles the project on dbt v1 and on dbt v2, then classifies every node:

| Verdict | Meaning | What to do |
|---|---|---|
| `identical` | Same SQL after masking run-specific values (timestamps, UUIDs), or only whitespace/comments differ | Nothing |
| `semantically_same` | Text differs, but the normalized syntax trees match (quoting, identifier case, keyword case, simplification, and float spelling like `5.8e-05` vs `0.000058` where both have the same type) | Flag: may be worth a look |
| `different` | Not shown to be equivalent, a build setting changed (materialization, relation, hooks, grants...), the node is missing or disabled in v2, or the output columns differ | Escalate to a person |
| `unverifiable` | Could not be compared, for example SQL that does not parse in the adapter's dialect | Escalate to a person |

A parse failure never makes a node look the same. Gaps in dialect support make the tool cautious, not wrong.

Checks, cheapest first:

1. **Compile** both engines against the same target into separate folders, timing each (wall time, peak memory).
2. **Manifest**: relation name, database/schema/alias, materialization, incremental settings, hooks, grants,
   contracts, snapshot settings, warehouse layout settings, dependencies, and nodes missing or disabled in v2.
3. **SQL**: mask, compare bytes, compare token streams, then compare canonical [sqlglot](https://github.com/tobymao/sqlglot)
   syntax trees in the adapter's dialect.
4. **Output schema (optional, `--probe`)**: ask the warehouse which columns and types each changed query returns,
   through your own dbt v2 and profile. It runs the query dbt uses to enforce model contracts
   (`select * from (...) where false limit 0`), so it works on every adapter and reads no rows, but it does connect,
   and some warehouses wake compute for it. Upstream tables must exist in the target.

When many nodes share one change, the report names it once as a **systematic difference** before listing nodes:
for example every schema gaining a suffix from an environment variable only one engine sets, or v2 reading upstream
tables from another schema with otherwise identical SQL (usually deferral or dbt State; compile with
`--v2-arg=--no-manage-state` to compare like for like). Escalated nodes whose SQL differs only in table locations
are labelled `only_table_locations_differ`.

It also flags nodes whose SQL depends on the target or environment (`target.name`, `env_var(...)`, including through
the project's own macros). A dev-vs-dev compile cannot check their prod-only branches.

```bash
# Same dev target on both engines (the default check)
dbt-autofix verify run \
  --v1-cmd "uvx --from 'dbt-core~=1.10.0' --with 'dbt-duckdb~=1.10.0' --with 'duckdb<2' dbt" \
  --v2-cmd dbt \
  --project-dir . --target dev

# Prod on v1 against dev on v2: compile v1 with the prod target and rewrite prod names to dev names first
dbt-autofix verify run --v1-cmd ".venv/bin/dbt" --v1-target prod --target dev --replace analytics_prod=analytics_dev

# Compare target folders you already have
dbt-autofix verify compare path/to/v1/target path/to/v2/target --probe -p . --target dev
```

Output goes to `<project>/target/dbt_autofix_verify/<timestamp>/` unless `--out` is given:

- `progress.log`: timestamped progress with done/total, so a long run can be checked from outside
- `report.json`: every node's verdict and reasons, for agents
- `report.md`: a summary for a pull request description
- `v1/`, `v2/`: each engine's compile output, log and timing

Exit codes: `0` nothing needs review, `3` some nodes need review, `2` a compile failed.

### `dbt-migrate-1x` - deterministic dbt 1.x migrations

`dbt-migrate-1x` applies a set of **deterministic** fixes for changes introduced _between dbt 1.x minor versions_, spanning 1.3 up to the latest dbt 1.x (currently 1.12). Unlike `deprecations`, this is **not** related to Fusion or the v1.10 deprecations — it runs **only** the 1.x rules below and never fetches the Fusion JSON schema, so it needs no network access. Use it when you are still on dbt 1.x and moving across minor versions.

It ships as its own package, [`packages/dbt_migrate_1x`](./packages/dbt_migrate_1x), in this repo's uv workspace, rather than as a `dbt-autofix` subcommand — so it can be run directly, e.g. `uv run dbt-migrate-1x --path <mypath>`.

- add `--path <mypath>` to configure the path of the dbt project (defaults to `.`)
- add `--dry-run` to preview changes without applying them
- add `--json` to get resulting data in a JSONL format (same shape as `deprecations`)
- add `--select <path>` to only select files in a given path
- add `--from <version>` / `--to <version>` (e.g. `--from 1.5 --to 1.12`) to only run the rules for the minor versions you are migrating across. Defaults are `--from 1.3 --to 1.12` (i.e. the full 1.x range). A rule runs when `from < introduced <= to`.

The following deterministic changes are covered today. Rule coverage runs through 1.8, and that is deliberate rather than a gap: dbt 1.9–1.12 did not introduce further breaking changes that need a deterministic pre-upgrade rewrite. The changes those versions did make surface as **deprecation warnings on 1.10+**, which is what `dbt-autofix deprecations` fix. The `--from`/`--to` range still spans the full 1.x lifecycle, so if a 1.9–1.12 rule is ever identified it is added to the table below with no flag change needed.

| dbt version | Files | Handling |
| ----------- | ----- | -------- |
| 1.4 | SQL | Replace `dbt_utils.current_timestamp()` with `dbt.current_timestamp()` (macro moved from dbt-utils to dbt-core) |
| 1.4 | SQL `config()`, schema YAML `config:`, `dbt_project.yml` | Rename the incremental `predicates` config to `incremental_predicates` |
| 1.7 | `dbt_project.yml` | Remove `clean-targets` entries that point at a configured source path or outside the project (which now cause `dbt clean` to error) |
| 1.8 | schema YAML, `dbt_project.yml` | Rename `tests:` to `data_tests:` (skipping any node that already has `data_tests`) |

As with the other commands, calling `dbt-migrate-1x` without `--dry-run` should be safe if your dbt code is part of a git repo. Please review the suggested changes before merging.

### Using `AGENTS.md`

[`AGENTS.md`](./AGENTS.md) is provided as a reference and starting place for those interested in using AI agents in Cursor, Copilot Chat, and Claude Code to try resolving remaining errors after running dbt-autofix. 

**To use AGENTS.md:**
1. Download AGENTS.md and the /manual_fixes/ directory (you can remove these files after using the agentic autofix workflow)
2. Add AGENTS.md as context to the chat or Claude Code
3. Be very specific in your prompt to provide the proper guardrails and avoid AI hallucinations

**Sample prompt:**

Please make my dbt project compatible with dbt v2 by strictly following the instructions in AGENTS.md. Please read AGENTS.md and dependent resources in full before you start, and take time planning and thinking through steps.

**Share your manual fixes!**

Have you had to make manual adjustments to get your dbt project working with dbt v2? We’d love for you to contribute them back to the community through this agentic workflow!

The `/manual_fixes/` folder is a collection of real examples where users have solved compatibility issues manually, and we would love your contribution to it. Your contribution helps improve autofix for everyone and can prevent others from hitting the same issue. 

### Pre-commit Hooks

You can use `dbt-autofix` as a pre-commit hook to automatically catch and fix deprecations before committing code. 

Add the following to your `.pre-commit-config.yaml`:

```yaml
repos:
  - repo: https://github.com/dbt-labs/dbt-autofix
    rev: v0.13.x # or 'main' or 'HEAD'
    hooks:
      - id: dbt-autofix-check # Check for deprecations without making changes
      # OR
      - id: dbt-autofix-fix # Automatically fix deprecations
      # OR
      - id: dbt-autofix-fix # Pass in multiple args
        args: [--semantic-layer, --include-packages, --behavior-change]
      # OR
      - id: dbt-autofix-fix # Specify dbt project path
        args: [--path=jaffle-shop]
```
