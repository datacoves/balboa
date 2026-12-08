# Stage 10: Feature checks

> Part of the [CI/CD pipelines](../ci_cd_pipelines.md) documentation.

Stage 10 runs when a developer opens or updates a PR from a feature branch into a release branch. It builds the change in an isolated database, enforces governance rules and validates Airflow DAGs, so reviewers only look at code that already works.

![Stage 10: after branch validation, the dbt job creates the PR database, gets the production manifest, clones incremental models, runs a governance build with empty models, generates docs, runs the governance checks, runs dbt build, checks orphaned schemas and grants reviewers access. The Airflow job tests DAG load time and variable usage, runs the custom DAG tests and comments the results. Both jobs report to a status comment on the PR.](../diagrams/cicd-feature-checks.png)

<!-- Source: ../diagrams/cicd-feature-checks.excalidraw. Edit it in Excalidraw, then re-render the PNG (.claude/skills/excalidraw-diagram/scripts/render_png.py). -->

There are two workflows with the same number, one per area of the repository:

| Workflow | Runs when the PR changes | What it checks |
|---|---|---|
| `10_feature_dbt_checks.yml` | `transform/**` | dbt build, tests and governance |
| `10_feature_airflow_checks.yml` | `orchestrate/**` | Airflow DAG load time, variable usage and custom DAG tests |

Both workflows:

- Trigger on `pull_request` into `release/**/*`. They can also be run manually (`workflow_dispatch`), but a manual run has no PR, so the branch validation fails and the dbt and Airflow jobs are skipped. Push a commit to the PR instead.
- Use a `concurrency` group per PR with `cancel-in-progress: true`, so a new push cancels the run that is still in progress for the same PR.
- Start with the [branch validation](01-branching-and-validation.md#branch-validation) job. If it fails, the dbt or Airflow job is skipped.
- End with a status job that posts (and updates) a comment on the PR summarizing each job's result.

PRs from a feature branch into another feature branch are allowed by the [branch validation](01-branching-and-validation.md#branch-validation), but they don't trigger stage 10, because both workflows only run for PRs into release branches. Their changes are first checked when the parent feature branch opens its PR into a release branch.

## dbt checks

The `dbt` job runs in the `datacoves/ci-basic-dbt-snowflake` image, with `transform/` as the working directory and `automate/dbt` as `DBT_PROFILES_DIR`.

The key setting is the database name: the job sets `DATACOVES__MAIN__DATABASE` to `<DATABASE>_PR_<pr number>`, so every model in the PR is built in a database that belongs to that PR only.

Steps run in order and the job stops at the first failure. "Always" in the last column means the step has no extra condition.

| # | Step | What it does | Runs when |
|---|---|---|---|
| 1 | Checkout branch | Checks out the PR head commit with full history (`fetch-depth: 0`) | Always |
| 2 | Set secure directory | Marks the workspace as a safe git directory inside the container | Always |
| 3 | List of files changed | Prints `git diff --name-status` against the target branch, for the log | Always |
| 4 | Install dbt packages | `dbt deps` | Always |
| 5 | Create PR database | `dbt run-operation create_database` creates `<DATABASE>_PR_<n>` if it does not exist yet. Later pushes to the same PR reuse it, unless a pushed commit message contains `[fresh-db]`: then the step drops the database first, so it is created again from scratch (see [Start over with a fresh PR database](#start-over-with-a-fresh-pr-database)). The macro creates the database with the `transformer_dbt` role, hardcoded in `transform/macros/tooling/create_database.sql`, and then transfers ownership to the CI role (see [Configuration](03-configuration.md#required-configuration)) | Always |
| 6 | Get prod manifest | `automate/dbt/get_artifacts.sh` runs the `get_last_artifacts` macro to download the production `manifest.json` and `catalog.json` from a Snowflake stage into `logs/`. Sets the outputs `manifest_found` and `catalog_found` | Always |
| 7 | Clone incremental models | `dbt clone` of incremental models and snapshots that are downstream of the change and already exist in production (`state:modified+,config.materialized:incremental,state:old`), so they keep their history instead of being rebuilt from scratch | Manifest found |
| 8 | Governance build with empty models | `dbt build --empty` creates every affected model with no rows. This is enough to compile the SQL and run hooks, and it fails fast before spending warehouse time. Uses `--defer --state logs --select state:modified+` when the manifest exists, or the whole project when it does not | Always |
| 9 | Generate docs | `dbt-coves generate docs --merge-deferred --state logs` merges the production catalog with the PR catalog, or `dbt docs generate` when no production catalog exists. The catalog is needed by the governance checks | Always |
| 10 | Run governance checks | `pre-commit run --from-ref origin/<target> --to-ref HEAD` runs the hooks in `.pre-commit-config.yaml` only on the files changed in the PR: [dbt-checkpoint](https://github.com/dbt-checkpoint/dbt-checkpoint) (descriptions, property files, columns), [SQLFluff](https://docs.sqlfluff.com/) and yamllint | Always |
| 11 | dbt build | The real `dbt build --fail-fast`: Slim CI (`--defer --state logs --select state:modified+`) when the manifest exists, or a full build when it does not | Always |
| 12 | Check orphaned schemas | `automate/dbt/orphaned_schemas.py` compares the production manifest with the PR manifest and finds schemas that dbt will stop managing once the PR is deployed. When it finds any, the separate `orphaned-schemas-comment` job posts them as a PR comment | Manifest found, even if a previous step failed |
| 13 | Grant access to PR database | `grant_access_to_pr_database` grants usage on the database and its schemas, and select on its tables, dynamic tables and views, so reviewers can query the PR database. The roles come from the `pr_db_usage_role` (database usage) and `schema_usage_role_prefix` (schema usage, followed by the schema name) variables in `transform/dbt_project.yml`. Select is granted to the `z_tables_views__select` role, hardcoded in the macro | Always |
| 14 | Drop PR database on failure | Drops the PR database if the grants failed. A failure here usually means models were built into the wrong schema | `DATACOVES__DROP_DB_ON_FAIL` is `true` and step 13 failed |

The workflow also contains steps that are specific to this demo project, such as building an observability model first and building dynamic tables separately (`--empty` does not support them). For the same reasons, step 8 excludes dynamic tables and models tagged `requires_fixture_data`.

### Slim CI and the production manifest

Steps 7, 8, 11 and 12 rely on the production `manifest.json` that [stage 30](30-deploy-to-production.md) uploads after every deployment, and step 9 uses the production `catalog.json`. With it, dbt builds only what changed and its downstream models, and **defers** every unchanged upstream reference to the production database. Without it (for example, on the very first run), the job falls back to building the whole project.

### Start over with a fresh PR database

The PR database persists across pushes, so it can collect leftovers: tables of models you renamed or deleted, schemas from an earlier version of the change, or incremental models built from a different starting point. To rebuild it from scratch, push a commit whose message contains `[fresh-db]`. If you have nothing else to change, push an empty commit from the terminal of your Datacoves environment:

```bash
git commit --allow-empty -m "Rebuild the PR database [fresh-db]"
git push
```

Step 5 then drops `<DATABASE>_PR_<n>` before creating it again, step 7 clones the incremental models from production again, and the rest of the run builds into the empty database. The marker is case-insensitive.

The step only reads the commits of the push that started the run (from `github.event.before` to the PR head), so the marker fires once: later pushes reuse the new database even though the commit is still in the PR. It follows only the branch's own line of commits (`git log --first-parent`), so a `[fresh-db]` commit brought in by merging `main` or another branch is ignored. Some details:

- **Force-push:** the previous head is usually no longer in the clone, and then only the new head commit is checked. Put the marker in the last commit.
- **Cancelled run:** a new push cancels the run in progress (see the `concurrency` group above). If that happens before step 5 of the `[fresh-db]` run, the marker is not seen by the next run. Push another `[fresh-db]` commit.
- **Re-run from the Actions tab:** a re-run repeats the same push, so it drops the database again.
- **Opened or reopened PR:** the marker is ignored, because the database is new anyway (stage 15 drops it when the PR is closed without merging).

You can also start over by closing and reopening the PR, which takes longer.

## Airflow checks

The `airflow` job runs in the `datacoves/ci-airflow-v3-dbt-snowflake` image, with `AIRFLOW__CORE__DAGS_FOLDER` pointing at `orchestrate/dags`. The container runs as root (`options: --user root`): the image's default user, `airflow`, cannot write to the runner's work directory, so `actions/checkout` fails without it.

| # | Step | What it does |
|---|---|---|
| 1 | Checkout branch | Checks out the PR head commit |
| 2 | Test DAG load time and variable usage | Runs `/usr/app/test_dags.py`, included in the image, with `--dag-loadtime-threshold 1` (a threshold of one second to parse a DAG) and `--check-variable-usage` (checks for `Variable.get()` calls at the top level of a DAG file, outside `@task` functions). `--write-output` writes the results to a Markdown file. This step reports load times and variable usage; DAG import errors are logged here and made to fail by step 4 |
| 3 | Comment results | Posts the load-time results as a PR comment when step 2 succeeds |
| 4 | Custom Airflow validation tests | Runs `pytest` on `orchestrate/test_dags/validate_dags.py`, your own DAG tests. They check for import errors, approved tags (`APPROVED_TAGS`), `catchup=False`, allowed operators (`ALLOWED_OPERATORS`) and task retries (a DAG without retries fails, and fewer than 3 retries gives a warning) |
| 5 | Comment results | Posts the custom test results as a PR comment, even when the tests fail |

The workflow also installs Astronomer Cosmos before these steps, because this demo has a DAG that uses it and the CI image does not include it. Remove that step if your DAGs do not need it.

See [Test Airflow DAGs in your CI/CD pipeline](https://docs.datacoves.com/docs/how-tos/airflow/dags/test-dags) for how to write the custom tests.

To rebuild incremental models from scratch in a PR, see [Full refresh](40-full-refresh.md).
