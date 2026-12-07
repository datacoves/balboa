# Stage 15: Drop PR database

> Part of the [CI/CD pipelines](../ci_cd_pipelines.md) documentation.

Every feature PR into a release branch gets its own database, `<DATABASE>_PR_<pr number>`, created by [stage 10](10-feature-checks.md). Stage 15 removes that database when the PR was **abandoned**.

![When a feature PR into a release branch is closed without merging, stage 15 drops its database right away. When it is merged, the database is kept for QA and dropped by the stage 30 PR database cleanup, through the targeted cleanup or the sweep.](../diagrams/cicd-pr-database-cleanup.png)

<!-- Source: ../diagrams/cicd-pr-database-cleanup.excalidraw. Edit it in Excalidraw, then re-render the PNG (.claude/skills/excalidraw-diagram/scripts/render_png.py). -->

| PR outcome | What happens to `<DATABASE>_PR_<n>` |
|---|---|
| Closed **without merging** (abandoned) | Stage 15 drops it immediately |
| **Merged** into the release branch | Stage 15 does nothing. The database is kept so QA can keep querying it while the release is being validated, and the [PR database cleanup](31-pr-database-cleanup.md) in stage 30 drops it once the release that includes the PR is deployed to production, or earlier under the sweep's age limits |
| Still open | Kept |
| Reopened after being closed without merging | Stage 10 runs again and recreates the database. Incremental models are cloned from production again |

`15_drop_feature_db.yml` triggers on `pull_request` events of type `closed` for PRs into `release/**/*`. GitHub sends the same event for merged and abandoned PRs, so the job checks the `merged` flag of the event:

```yaml
drop-pr-db-on-close:
  if: github.event_name == 'workflow_dispatch' || github.event.pull_request.merged == false
```

The job runs in the `datacoves/ci-basic-dbt-snowflake` image with `DATACOVES__MAIN__DATABASE` set to `<DATABASE>_PR_<n>`.

| # | Step | What it does |
|---|---|---|
| 1 | Checkout branch | Checks out the PR head commit, or the commit the workflow was started from in a manual run |
| 2 | Set secure directory | Marks the workspace as a safe git directory inside the container |
| 3 | Install dbt packages | `dbt deps` |
| 4 | Validate PR number | Fails the job if the PR number is empty or not numeric, so the drop never runs against an incomplete database name |
| 5 | Drop PR database | `dbt run-operation drop_recreate_db --args "{db_name: <DATABASE>_PR_<n>, recreate: False}"` |

## Run it manually

Manual runs (`workflow_dispatch`) skip the `merged` check and always drop the database of the PR you specify. A manual run has no PR event, so the workflow takes the PR number from a required `pr_number` input:

```yaml
workflow_dispatch:
  inputs:
    pr_number:
      description: "PR number whose test database should be dropped"
      required: true
      type: number
```

The database name uses the event's PR number and falls back to the input:

```yaml
DATACOVES__MAIN__DATABASE: ${{ vars.DATACOVES__MAIN__DATABASE }}_PR_${{ github.event.number || inputs.pr_number }}
```

To drop a PR database by hand, open **Actions**, select the **15: 🗑️ Drop test databases** workflow, click **Run workflow**, enter the PR number and run it. From a machine with the GitHub CLI installed, you can also run:

```bash
gh workflow run 15_drop_feature_db.yml -f pr_number=<pr-number>
```

Use it for databases that were left behind, for example when a closed PR's run failed. If the database no longer exists, the run does nothing and still succeeds, because the macro uses `drop database if exists`.

It drops the database regardless of the PR's state:

- Don't use it for a PR whose release is still in QA: QA loses access to the database.
- For an open PR, the next push recreates the database from scratch, so what was built in it is lost and incremental models are cloned from production again.
