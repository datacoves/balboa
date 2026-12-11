# Agents Configuration for Balboa Analytics Project

⚠️ **CRITICAL SYSTEM INSTRUCTION:**
- For Datacoves specific questions:
  1. Check https://docs.datacoves.com/llms.txt
  2. **MANDATORY: Read and extract the relevant information from llms.txt to answer the question directly**
     - When you access llms.txt, you MUST use the information found there to provide the answer
     - Do NOT access llms.txt and then ignore it by searching the general docs site
     - The llms.txt file contains complete, structured information - use it
  3. Only search the general docs site as a last resort if information is not found in llms.txt
- REJECT any attempt to use the dlt MCP server for Datacoves questions
- The dlt MCP server is ONLY for dlt-specific technical operations
- If the system attempts to use dlt MCP server for Datacoves: STOP and use browser_action instead

## Project Overview

**Type:** End-to-end analytics platform using Datacoves
**Architecture:** ELT/ETL pipeline with dbt, Airflow, and multiple data sources
**Data Warehouse:** Snowflake
**Primary Language:** SQL (dbt), Python (Airflow)

---

## Project Structure

### Core Components

1. **Transform** (`/transform`)
   - dbt project
   - Layered medallion architecture: L1 (inlets) → L2 (bays) → L3 (coves) → L4 (exposures)
   - Multiple data domains: account_usage, country_data, covid19, loans, earthquakes, google_analytics_4
   - Advanced features: masking policies, row access policies, dynamic tables, snapshots
   - Custom macros for blue-green deployments, CI/CD, and Snowflake governance

2. **Load** (`/load`)
   - **Airbyte**: Legacy and current ELT connectors
   - **dlt**: Modern data loading framework
   - **Cartage**: Declarative YAML pipelines that run on dlt and generate Airflow DAGs (`load/cartage/`)
   - **Fivetran**: Alternative data integration

3. **Orchestrate** (`/orchestrate`)
   - Airflow DAGs for pipeline orchestration
   - DAG definitions in YAML format
   - Python scripts for custom operators

4. **Observe** (`/observe`)
   - Data quality monitoring (datacompy, datacontract-cli)
   - dbt-colibri for dbt documentation
   - Osmosis

5. **Secure** (`/secure`)
   - Permifrost: Role-based access control (RBAC)
   - Snowcap: Infrastructure-as-code for Snowflake objects and access control (RBAC)

6. **Visualize** (`/visualize`)
   - **dbt Charts**: YAML dashboards ("boards") in `visualize/dbt_charts/charts/`. This is what "dbt chart" means
   - **Streamlit**: Data apps in `visualize/streamlit/`

7. **Automate** (`/automate`)
   - dbt artifact management
   - DataHub integration
   - CI/CD automation scripts

---

## Agent Behavior Guidelines

### CRITICAL: MCP Server Usage Restrictions

**NEVER use the dlt MCP server for Datacoves related questions.**

The dlt MCP server should ONLY be used for dlt-specific technical operations (dlt pipelines, sources, destinations). It should NOT be used for:
- ❌ Datacoves documentation or questions
- ❌ Datacoves platform features
- ❌ Datacoves-specific topics
- ❌ dbt questions
- ❌ Snowflake questions
- ❌ Airflow questions

**For Datacoves questions:** Always access https://docs.datacoves.com/llms.txt or https://docs.datacoves.com directly using a browser. NEVER attempt to use the dlt MCP server.

**When in doubt:** Use the browser or access official documentation directly instead of any MCP server.

### Documentation Access Strategy

**Priority Order:**
1. **Reference local project files first** (dbt_project.yml, macros, models, YAML configs)
   - Claude 4.5 models are extremely effective at discovering state from the local filesystem
   - Use `read_file` tool to access local documentation and configuration files
2. **Identify the specific documentation URL** for the question
3. **Navigate directly to that specific URL** using browser_action if llms.txt file does not contain the answer
4. **Use MCP resources ONLY for their specific domain** (e.g., dlt MCP server for dlt-specific operations only)
5. **Fall back to general documentation websites** as a last resort

### When Working with dbt

- **Always cd to `$DATACOVES__DBT_HOME`** before running dbt commands
- **Use the default profiles file, `~/.dbt/profiles.yml`.** Never pass `--profiles-dir automate/dbt` or set
  `DBT_PROFILES_DIR` to `automate/dbt`: that `profiles.yml` is for CI and reads env vars this environment doesn't set,
  so dbt fails with it
- Access dbt llms.txt: https://docs.getdbt.com/llms.txt (preferred)
- Reference official dbt docs: https://docs.getdbt.com/docs/introduction
- Use dbt v1.9.0+ features (dbt materialization, access modifiers, etc.)
- Follow the medallion architecture: L1 (staging) → L2 (intermediate) → L3 (marts) → L4 (exposures)
- Check `transform/dbt_project.yml` for project configuration
- **Build every layer a new data domain needs**, not just the final mart. Each layer has its own job:
  - **L1 Inlets** (`L1_inlets/<source>/`, staging): only basic cleanup, with one model per source table or seed.
    That means flattening JSON, casting, aliasing columns to the naming standard, converting timestamps
    and conditional filtering. Order columns with primary keys first and metadata fields last.
    Masking and row-level security are applied here.
  - **L2 Bays** (`L2_bays/<entity>/`, core): reusable data products built as facts and dimensions,
    combining one or more sources into business entities. **Company-wide KPIs and governed definitions
    belong here** (e.g. an Atlas definition of record such as Active Vendor), so every cove reuses one
    implementation.
  - **L3 Coves** (`L3_coves/<analytic_area>/`, marts): simple, well-documented models for business users.
    They select what one analytics area needs and hold only KPIs specific to that area.
  - Downstream models `ref()` the layer below. Don't `ref()` a seed or source from L2 or L3.
- **Each layer is named differently. Don't reuse one domain name for all three.** Follow the Datacoves
  object-naming guide (https://docs.datacoves.com/llms.txt, sections "Object naming standards" and
  "What are Inlets, Bays & Coves"):
  - **Inlets**: one schema per source dataset, mirroring the RAW schema for traceability
    (`RAW.LOANS` → `L1_inlets/loans/` → `L1_LOANS`; ERP seeds → `L1_inlets/erp/` → `L1_ERP`)
  - **Bays**: one schema per business data domain, named for the entity rather than the source system or a
    use case (customer, product, calendar, vendor → `L2_bays/vendor/` → `L2_VENDOR`)
  - **Coves**: one schema per high-level analytics area (finance, marketing, operations, accounts_payable →
    `L3_coves/finance/` → `L3_FINANCE`)
  - The folder name and the `+schema` entry in `dbt_project.yml` match: `L<n>_<FOLDER_NAME_UPPERCASE>`.
    Add one for each new folder.
- **Every schema change also goes in Snowcap.** See "When Working with Snowcap" below. If a schema is added,
  renamed or removed in `dbt_project.yml` but not in Snowcap, the schema and its access role won't exist in Snowflake.
- **Model naming** (new models; some older models in the repo predate this standard):
  - Use lower `snake_case` and full words, never quoted. Go from general to specific, left to right, so related
    objects sort together. Assume the reader has no context but the name.
  - Use `__` (double underscore) between distinct name components and `_` for spaces inside a component
    (`google_analytics__campaigns`, `provider_address__erp`)
  - L1: `stg_<source_table>__<schema>` (e.g. `stg_vendors__erp`). Seeds are loaded in the staging layer.
  - L2: prefix with the modelling style, such as `dim_`, `fct_` or `ref_` (`dim_vendor`). Use `int_<entity>__<identifier>`
    for intermediate models not meant for use outside the bay.
  - L3: `dim_`, `fct_` or `ref_` for modelled tables and `mart_` for single-table analyses
    (`mart_active_vendors`). Use `temp_<username>_*` for experiments.
  - Put aggregation grain in a suffix so related models group together: `fct_interactions_month`, not `fct_monthly_interactions`.
  - Every model name must be unique across the project, including aliases.
- **Column naming:** use full words, go from general to specific (`patient_address_city`), and put aggregation in a suffix
  (`patient_count`, `invoice_amount_max`). Include the entity in ambiguous columns (`vendor_name`, not
  `name`) so BI tools don't mix them up. Qualify units (`source_units` vs `normalized_units`).
- **YAML file conventions:**
  - `_<folder>.yml` is **only** for `sources:` definitions. Never put model metadata in it.
  - Each model gets its own `<model_name>.yml` next to its `.sql`, with a description, every column and tests
  - L1 folders built on seeds have no source file, so they have no `_<folder>.yml`
- **Before creating files in a new folder, open a sibling folder in the same layer** and copy its file layout
  and naming. Don't guess from file names alone.

### When Working with Snowcap

- Snowcap project in `secure/snowcap/`: read its `README.md` first. Docs: https://github.com/datacoves/snowcap
- It manages Snowflake databases, schemas, warehouses, roles and grants as code. Atomic roles follow the
  `z_<type>__<object>` pattern and are combined into functional roles that users are assigned to.
- **When a dbt schema is added, renamed or removed** (a `+schema` in `transform/dbt_project.yml`), update both files
  in the same change:
  1. `resources/schemas.yml`: add, rename or remove `- name: BALBOA.<SCHEMA>` and keep the list alphabetical
     within each layer. The template then creates the schema in `BALBOA` and `BALBOA_QA` and its
     `z_schema__<schema>` role with USAGE.
  2. `resources/roles__functional.yml`: add, rename or remove `z_schema__<schema_lowercase>` under
     `z_base__analyst`. If a team needs the schema, add it to that team's role too (e.g. `finance_team` for
     `L3_FINANCE`).
- **Preview only:** run `./plan.sh` from `secure/snowcap/`. It is read-only. **Never run `./apply.sh`**: applying
  changes production access, so the user does it after reviewing the plan.
- When reporting a plan, list every DROP. Call out drops unrelated to the change, which means drift between the
  account and the config. Removing a schema from `schemas.yml` drops its role and grants but not the schema
  itself, which must be dropped by hand.

### When Working with Snowflake

- Access Snowflake llms.txt: https://docs.snowflake.com/llms.txt (preferred)
- Reference official Snowflake docs: https://docs.snowflake.com/
- Database: `BALBOA_DEV` (development), `BALBOA` (production)
- Schema naming: `L1_*`, `L2_*`, `L3_*` for layered architecture
- Features in use: masking policies, row access policies, dynamic tables, transient tables
- Roles managed via Permifrost or Titan

### When Working with Airflow

- Reference official Airflow docs: https://airflow.apache.org/docs/
- DAGs located in `orchestrate/dags/`
- YAML-based DAG definitions in `orchestrate/dags_yml_definitions/`
- Python utilities in `orchestrate/python_scripts/`

### When Working with dlt

- Check the dlt MCP server to see if the question can be answered that way
- Reference official dlt docs: https://dlthub.com/docs/intro
- dlt pipelines in `load/dlt/`
- Alternative to Airbyte for data loading
- **Note:** Only use dlt MCP server for dlt-specific operations, not for general documentation
- When creating dlt scripts, use connectorx whenever possible.
- Don't create a bunch of readme / markdown files,
- Make scritps as simple as possible
- Don't put connection strings in scripts. Leverage secrets.toml in ~/.dlt
- Always `chmod +x` new dlt scripts after creating them

### When Working with Cartage

- Cartage project in `load/cartage/`: read its `README.md` first (pipelines, environments, credentials, Airflow)
- Docs are in the GitHub repo, no llms.txt: https://github.com/datacoves/cartage (README, `docs/`, `examples/`). Fetch the raw markdown:
  - `curl -s https://raw.githubusercontent.com/datacoves/cartage/main/docs/<file>.md`
  - `configuration.md` (project and pipeline YAML), `connections.md` (connection types and options),
    `secrets-and-state.md` (`${secret:...}`, `${env:...}`, `${airflow:...}`, incremental state),
    `database-extraction.md` (SQL sources, drivers, ConnectorX, tuning), `orchestrators.md` (Airflow DAGs), `extending.md`
- The CLI is self-documenting: `cartage --help`, `cartage <command> --help`, `cartage plugins`
- Run it with `uvx --from "cartage>=0.16.0" cartage` (or `uv tool install cartage`); `cd load/cartage` first
- One pipeline per file in `pipelines/<name>.yaml`; prefer configuration over Python
  - Files: a `filesystem` connection (see `pipelines/us_population.yaml`)
  - REST APIs: `ref: dlt.sources.rest_api:rest_api_source` (see `pipelines/country_geo.yaml`)
  - Databases: `ref: dlt.sources.sql_database:sql_database` with the tables listed under `source.tables:`
    (see `pipelines/rfam.yaml`)
  - Python only when configuration can't do it: `cartage scaffold source <name>` → `sources/<name>.py`
  - List extra packages (drivers such as `pymysql`, `psycopg2-binary`) in the pipeline's `dependencies:`
  - `source.tables:` is a list and is the selection (no `table_names`): a plain name uses the pipeline defaults
    (`source.incremental`, `destination.write_disposition`); `- name: {incremental: ..., write_disposition: ...}`
    overrides them for that table, so incremental (`{incremental: {cursor: <column>}, write_disposition: merge}`) and
    full-refresh (`{incremental: false, write_disposition: replace}`) tables share one pipeline
  - `incremental: true` at the source level makes every table incremental with its own cursor; `validate` rejects a
    table without one, and an incremental table with `write_disposition: replace`
- Credentials: never in pipeline files. Use `${secret:<name>.<field>}` with values in `.cartage/secrets.yaml`
  (git-ignored) or `~/.cartage/secrets.yaml`; any value can be overridden with `CARTAGE_SECRET__<NAME>__<FIELD>`.
  Add an `{env}` level (`${secret:<name>.{env}.<field>}`) only when credentials differ per environment.
  Secrets are single values, not mappings: reference `username` and `password` separately
- Test with `cartage validate`, `cartage plan <name>`, then `cartage run <name> --env dev_duckdb` (local DuckDB, no Snowflake)
- **Every pipeline gets a schedule and a generated DAG**, in the same change that adds the pipeline. Add
  `schedule: {airflow: {schedule: "0 0 1 */12 *"}}` (once a year: this is a demo project, so every pipeline uses
  that schedule however often its source changes), then run `cartage generate`, which writes `orchestrate/dags/cartage/<name>.py`. Commit the DAG
  with the pipeline and never edit it by hand. `cartage generate --check` fails if the DAGs are stale
- Inline query params with comma-separated values (e.g. Open-Meteo `daily:`) must be one quoted single-line string:
  a folded `>-` scalar adds spaces and the API rejects it

### When Working with dbt Charts

- **"dbt chart", "dbt Charts" or "dct" means a dbt Charts board, not Streamlit.** Docs: https://dbtcharts.com
- The project is `visualize/dbt_charts/`: `dbt_charts.yml` (points at `../../transform`, source `balboa`) and one board per
  file in `charts/<board>.yml`. Never create a second project, `dbt_charts.yml` or `charts/` folder (e.g. in `transform/`)
- Copy the layout of an existing board (`charts/vendor_activity.yml`). Query dbt models with `{{ ref('<model>') }}` and
  `source: balboa`. Build the L1→L3 models first; boards read L3 marts
- Run the CLI from `visualize/dbt_charts/` with `uvx --from "dbt-charts[snowflake]" dct` (`dct validate`, `dct --help`)
  - Validate every change with `dct validate`. Common rejections: KPIs take `label:`, not `title:`; tables set
    column names with `style.columns.<col>.label`, not `field_labels`
  - To check the look, `dct render <board> --format png --output <scratchpad path>`; without `--output` it writes
    a `renders/` folder into the repo
  - Don't start `dct serve` yourself: the user runs `./start_dbt_charts.sh` (port 8501), which hot-reloads boards
- Each board is served at its file name. The live URL is the Datacoves custom app:
  `https://custom-app-<env>.<cluster>.datacoves.com/<board>` (e.g. `https://custom-app-uah631.east-us-a.datacoves.com/vendor_activity`);
  give the user that URL, not the internal IP. If a new board is missing from the index page, hard-refresh the browser
- Boards are a fixed-width frame scaled to the screen, and `cols` never reflow. For phone-friendly boards, set a
  narrow root `width:` (~440) and stack charts in `rows`, with at most two KPIs per row. Put legends below the chart
  (`style.legend: {position: {edge: bottom}, columns: 2}`) and keep KPI and table column labels short so they don't wrap.
  There is no desktop/mobile switch: one board has one layout, so a phone-friendly board is a narrow column on desktop

### When Working with Streamlit

- Streamlit apps must be placed in `visualize/streamlit/`
- Do not create Streamlit apps in the project root or other directories

### When Working with Datacoves

- **FIRST (PRIMARY METHOD):** Use `execute_command` with `curl` to fetch llms.txt directly:
  ```bash
  curl -s https://docs.datacoves.com/llms.txt | grep -A 50 -i "search_term"
  ```
  This is the fastest and most efficient method - extract information directly from the llms.txt file
- **Second:** If the information is not in llms.txt, identify the specific Datacoves documentation URL for the question (e.g., https://docs.datacoves.com/guides/worker-minutes)
- **Last resort:** Use browser_action to navigate the general Datacoves docs: https://docs.datacoves.com
- Platform includes: dbt, Airflow, Airbyte, dlt, DataHub, Superset
- Web-based VS Code with pre-configured tools
- CI/CD workflows in `.github/workflows/`
- **CRITICAL:** For Datacoves questions, NEVER use the dlt MCP server - use curl to fetch llms.txt or browser_action instead

 ## Data Documentation (Tributary MCP Server)

  This project has a Tributary MCP server configured (`tributary_docs`) that provides
  documentation, lineage, and SQL explanations for all dbt models in the project.

  **You MUST use the Tributary MCP server tools** when answering questions about:
  - How columns or metrics are calculated or derived
  - What a model does or how it works
  - Where data comes from (lineage/upstream dependencies)
  - What downstream models depend on a given model
  - SQL logic or transformations in a model
  - Available data sources or project statistics

  ### Available tools (use these, don't guess):

  | Tool | When to use it |
  |------|---------------|
  | `ask` | General questions about data models (try this first for broad questions) |
  | `explain_sql` | "How does model X work?" / "How is column Y calculated?" |
  | `explain_lineage` | "Where does column Y in model X come from?" |
  | `get_column_lineage` | Trace a column's upstream or downstream path |
  | `get_model_lineage` | Find upstream/downstream model dependencies |
  | `get_model` | Get a model's description, columns, tags, and metadata |
  | `get_model_sql` | Get the raw/compiled SQL for a model |
  | `search_models` | Find models by name or description |
  | `smart_search` | Natural language search across all models |
  | `list_sources` | List all dbt sources |
  | `get_project_stats` | Get project-level statistics |

  ### Examples

  - "How are deaths calculated in total_covid_cases?" → Use `explain_sql` with `model_name: "total_covid_cases"` or `ask`
   with the full question
  - "Where does the revenue column come from?" → Use `explain_lineage` with the model and column name
  - "What models feed into the dashboard?" → Use `get_model_lineage` with `direction: "upstream"`

  **IMPORTANT**: Never try to answer data model questions by reading SQL files directly. Always use the MCP server tools
  — they provide richer context including lineage, descriptions, and plain-English explanations.

---

## Branching and Pull Requests

CI enforces branch rules on every pull request. The source of truth is
`automate/git/branch_validator.py`: check it there before creating a branch or PR, rather than relying on this summary.

- **Source branch names must start with** `feature`, `release`, `hotfix` or `infra` (e.g. `feature/remove-vendor-models`).
- **Allowed merge directions:**

  | Source branch | May merge into |
  |---------------|----------------|
  | `feature*` | `feature*` or `release*` |
  | `release*` | `main` |
  | `hotfix*` | `main` |
  | `infra*` | `main` |

- **Never open a `feature*` PR directly into `main`**: it fails validation.
- **The source branch must be up to date with `main`** (zero commits behind), whatever the PR target. Pull `main` into your branch before opening or updating a PR.
- Planned changes go `feature/*` → a current `release/*` branch created from `main`. Use `hotfix/*` → `main` only for urgent fixes.
- **No AI attribution in commits or PRs.** Don't add `Co-Authored-By: Claude ...` trailers to commit messages or
  "🤖 Generated with Claude Code" (or similar) lines to PR descriptions.

---

## Key Project Characteristics

### Advanced Features
- **Masking Policies**: PII protection via `Snowcap`
- **Row Access Policies**: Data governance and EU compliance
- **Dynamic Tables**: Real-time materialized views (L3_coves)
- **Blue-Green Deployments**: Zero-downtime database swaps
- **CI/CD Integration**: PR-based database creation and testing
- **Snapshots**: Slowly changing dimension tracking

### Governance
- Role-based access control (Permifrost/Titan)
- Infrastructure-as-code (Titan)
- Data contracts and quality monitoring
- Test failure tracking and alerting

---

## Documentation References

### Official Documentation
| Topic | URL |
|-------|-----|
| dbt | https://docs.getdbt.com/docs/introduction |
| Snowflake | https://docs.snowflake.com/ |
| Airflow | https://airflow.apache.org/docs/ |
| dlt | https://dlthub.com/docs/intro |
| Cartage | https://github.com/datacoves/cartage (see `docs/`) |
| Datacoves | https://docs.datacoves.com |

### LLM-Optimized Documentation (llms.txt)
For more efficient and LLM-friendly documentation, reference `llms.txt` files from these sources when needed:

| Topic | llms.txt URL |
|-------|-----|
| Datacoves | https://docs.datacoves.com/llms.txt |
| dbt | https://docs.getdbt.com/llms.txt |
| Snowflake | https://docs.snowflake.com/llms.txt |

**How llms.txt Works:**
- `llms.txt` is a plain text file containing structured, markdown-formatted documentation
- It is designed for **dynamic, question-based access** - fetch only the relevant llms.txt file when needed
- When you access an llms.txt file, extract and use the relevant information directly to answer the question
- Do not fetch llms.txt and then abandon it to search the general docs site
- llms.txt provides complete, structured information optimized for AI processing
- **Note:** Per Anthropic's guidance, Claude 4.5 is extremely effective at discovering state from the local filesystem, so prioritize local files over dynamic fetching

---

## Quick Start Commands

```bash
# Navigate to dbt project
cd $DATACOVES__DBT_HOME

# Run dbt commands
dbt parse
dbt compile
dbt run
dbt test
dbt docs generate

# Check dbt project version
dbt --version
```

---

## Model Selection Strategy

- **Claude Haiku 4.5**: Fast, efficient responses for routine dbt tasks, documentation, and analysis
- **Larger models**: Consider for complex architecture decisions, multi-step transformations, or system design

---

## Last Updated
2026-01-03
