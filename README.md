# Analytics Engineering in the Modern Data Stack

This repository is a monorepo that contains an example full-stack analytics engineering implementation.
The following sections will describe how to get this running locally in your environment.

## Local Setup
### Prerequisites:
1. Install [uv](https://docs.astral.sh/uv/getting-started/installation/) to manage the various virtual environments, python versions, and dependencies
2. Install [docker](https://docs.docker.com/desktop/) to manage the containers (mainly for metabase and its backing postgres db)
3. [Optional, but encouraged] Install [DuckDB](https://duckdb.org/install/) CLI so that you can easily explore the data (or you can use your preferred SQL IDE) 

### Installing Virtual Environments
There are two virtual environments that need to be set up. Each has a committed `uv.lock` so
`uv sync` installs the exact same dependency versions this repo was built and tested against.

The first is for the overall project here, which will include dependencies for data generation, dbt, and linting/formatting.

From the root of this repository, simply run:
```bash
uv sync
```

The second is the repository for the dagster project, which has its own dependencies.
In another terminal, navigate to the dagster project and then run uv sync as follows:

```bash
cd ./analytics_system

uv sync
```

### Installing dbt Packages

After setting up your virtual environments, install the dbt packages used by the `call_center` project from the top level of this repo:

```bash
uv run dbt deps --project-dir call_center --profiles-dir call_center
```

This downloads packages declared in `call_center/packages.yml` (such as `dbt_utils`) into `dbt_packages/`. This step is required before running any dbt commands and must be re-run any time `packages.yml` changes.

### Generating data
This repo will generate some data that will be used for all of the pipelines.

To generate that data, simply run the following command from the top of this repository:
```bash
uv run mds generate-source-data
```

### Setting up Dagster
You need to make your Dagster environment persistent so that when you run assets/pipelines, those states are saved.
To do this, you need to copy the `.env.example` file to a `.env` file and update the path to be the specific location.

There is a helper function to do this for you:
```bash
uv run mds init-env
```
If there is a .env file present, it will ask if you want to overwrite it.

If you want to do this without answering the prompts, simply pass the `-no-prompt` flag:
```bash
uv run mds init-env --no-prompt
```

### Running Dagster
Dagster will be the "single pane of glass" application where you will run the various pipelines to create the assets.

To run dagster, in your terminal, move to the `analytics_system` directory and run the `dg dev command as follows:

```bash
cd ./analytics_system

uv run dg dev
```

Then open your browser to the url in the log that shows `Serving dagster-webserver on http://<your local host>:<port>` and you should see the Dagster UI.

### Exploring your warehouse
Once you've run the various pipelines that build out the data warehouse, you can explore the data with your favorite SQL IDE.

The DuckDB UI is quite nice, so the init-env script you ran generated some helpful startup SQL to combine each of the database files (ingestion for each source, as well as the combined warehouse).

The following command will bring up DuckDB's UI in your browser with everything in one place:

```bash
duckdb -ui -init scripts/warehouse-startup.sql
```

### Generating and serving dbt docs
This project runs dbt v2 (the Fusion engine), which requires this exact three-step sequence —
build, then generate without recompiling, then serve with an explicit target path:

```bash
# 1. Build first — dbt docs generate doesn't forward --vars itself, so incremental models
#    must already be built with the date window you want reflected in the docs
uv run dbt build --project-dir call_center --profiles-dir call_center --vars '{"start_date": "2025-01-01", "end_date": "2025-01-31"}'

# 2. Generate docs from the already-built state, skipping a (var-less) recompile
uv run dbt docs generate --project-dir call_center --profiles-dir call_center --no-compile

# 3. Serve the docs — pass --target-path explicitly; it is not inferred from --project-dir
uv run dbt docs serve --project-dir call_center --target-path call_center/target
```

Then open the URL printed in the terminal (defaults to `http://127.0.0.1:8580`).

### Running Metabase
Once you have built your data warehouse via Dagster, you can run metabase as a container using docker.

To do so, in your terminal simply navigate to the `data_vis_metabase` directory and run the docker compose commands as follows:

```bash
cd ./data_vis_metabase

docker compose up -d  
```

### Shutting Down Metabase

To gracefully stop and remove the Metabase containers, run:

```bash
cd ./data_vis_metabase

docker compose down
```

Once your docker images are up and running, open your browser to: [http://localhost](http://localhost/).

If this is your first time using the container, you need to fill out data for metabase and set up your warehouse.

You will select `DuckDB` from the options and use the following path for the warehouse:
```
/warehouse/warehouse_dev.duckdb
```

### Cleaning up and resetting environment

Because this project runs locally, there may be times when you need to clear things out and start fresh.
The following commands should help you reset state for the various components (dlt state, warehouse state, dagster state, etc.)
You need to run these commands from the root of this project.

You can also combine any options (dagster, dlt, warehouse, source-data) into a single command.
Simply provide the options after one another, as in this example that will clear eveyrthing but the source data:

```bash
uv run mds reset dagster dlt warehouse
```

#### Clear dagster state
```bash
uv run mds reset dagster
```

#### Clear dlt state
```bash
uv run mds reset dlt
```

#### Clear warehouse state
```bash
uv run mds reset warehouse
```

#### Clear Metabase BI/Visualization state
```bash
uv run mds reset metabase
```

#### Clear all state
```bash
uv run mds reset all
```

## Upgrading an existing clone (Migration Guide)

This repo tracks the latest major versions of dbt, Dagster, dlt, and DuckDB (as of this writing:
dbt v2 / the Fusion engine, Dagster 1.13.x, dlt 1.33.x, DuckDB 2.x). `uv.lock` and
`analytics_system/uv.lock` are committed to the repo precisely so that pulling this branch gives
you the exact same resolved dependency versions used to build and test it — if you already have a
local clone and just pulled changes bumping any of these, follow these steps **in order**.
Skipping the reset/regenerate steps is the most common cause of confusing post-upgrade failures,
such as "table does not exist" errors from dbt or DuckDB storage-version mismatches.

> **One-time catch for existing clones:** `uv.lock`/`analytics_system/uv.lock` used to be
> gitignored, so if you cloned this repo before they were committed, you already have local,
> *untracked* copies of both files. Git refuses to pull/checkout over an untracked file it would
> need to overwrite, so `git pull` may fail with something like "the following untracked working
> tree files would be overwritten by merge." If that happens, remove your local copies first, then
> pull:
> ```bash
> rm uv.lock analytics_system/uv.lock
> git pull
> ```

1. **Re-sync both virtual environments** so the versions now pinned in the (freshly pulled)
   lockfiles actually get installed — a `git pull` alone does not touch an already-installed
   `.venv`:
   ```bash
   uv sync

   cd analytics_system
   uv sync
   cd ..
   ```
2. **Reinstall dbt packages.** `call_center/packages.yml`/`package-lock.yml` may have changed
   between versions (for example, picking up a new package needed for the upgrade):
   ```bash
   uv run dbt deps --project-dir call_center --profiles-dir call_center
   ```
3. **Reset all local state.** A major version bump — especially DuckDB — can change the on-disk
   file format or warehouse schema shape in ways that aren't compatible with state left over from
   the previous version:
   ```bash
   uv run mds reset all
   ```
4. **Regenerate the source data**, since `reset all` also clears out the generated parquet files:
   ```bash
   uv run mds generate-source-data
   ```
5. **Re-run `init-env`** if your `.env`/`profiles.yml` are missing or you're unsure they're still
   valid (safe to re-run even if nothing changed):
   ```bash
   uv run mds init-env --no-prompt
   ```
6. **Rematerialize everything in Dagster** (`dg dev` → "Materialize All", or `dg launch`) to
   confirm the whole pipeline runs cleanly end-to-end on the new versions before you start making
   further changes.

## High Level Structure of the monorepo

```
.
├── analytics_system
├── assignments
├── call_center
├── data
├── data_vis_metabase
├── mds
└── notes
```

### analytics_system
This is the directory that houses the [dagster](https://docs.dagster.io/) and orchestration code.

It is its own self-contained module that co-exists next to items like `call_center` so that it can reference the dbt definitions/lineages.
This is also the layer that directly defines the ingestion pipelines from the raw data sources.

### call_center
This is the [dbt](https://docs.getdbt.com/) project, which defines all of the templated dynamic SQL for the project.
In other words, this houses all of the transformation logic that models our data warehouse from the ingested data.

### data
This directory houses the raw data for each datasource, as well as the actual data warehouse duckdb files.

### data_generation (inside `mds/`)
This module holds the logic used to simulate the call center.
It is used by the `mds` CLI command `generate-source-data`, and also manages the creation of the agents, managers, and their relational assignments

### mds
This is the `mds` CLI package, which is a CLI to manage everything we need to setup data and state for this repo and its assignments.
See [`mds/README.md`](mds/README.md) for full command documentation.

### data_vis_metabase
This is where the docker logic lives that will run the [Metabase](https://www.metabase.com/) business intelligence tool.
The postgres database that backs the Metabase instance's state will also live here.

### notes
This is just where internal notes, presentations, and any other miscellaneous items are stored.

---

## Course Assignments

This repository includes hands-on assignments for each module of the course. Assignments work by
temporarily replacing live source files with **stub versions** that have `TODO` gaps for students
to fill in. The original finished code is always available as an answer key.

### Assignment structure

Each assignment lives under `assignments/moduleN/`:

```
assignments/
  module5/
    README.md          ← assignment instructions and written-response prompts
    stubs/             ← stub files installed over the live project when the assignment is set up
    answers/           ← finished answer key (current state of the live files)
  module6/
    ...
  module8/
    ...
```

| Module | Topic | Files targeted |
|--------|-------|---------------|
| 5 | dbt Core — staging models & deduplication | `stg_calls.sql`, `stg_crm.sql`, `stg_surveys.sql` |
| 6 | dbt Advanced — NPS calc & FCR evolution | `mart_surveys.sql`, `mart_first_call_resolution.sql` |
| 8 | Medallion Architecture — gold-layer aggregations | `daily_agent_metrics.sql`, `monthly_agent_metrics.sql`, and three more ops_analysis models |

### Prerequisites

Before running any assignment, make sure you have completed the standard setup:

```bash
uv run mds generate-source-data
uv run mds init-env
```

### Student workflow

**1. Install the assignment stubs**

```bash
uv run mds assignment --module 5
```

This replaces the relevant live files with stub versions, injects any assignment-specific test
data (Module 5 injects duplicate parquet files to trigger deduplication failures), and prompts
you to reset pipeline state so you start fresh. You can skip the reset prompt with `--no-reset`.

**2. Read the assignment README**

Each module's `assignments/moduleN/README.md` contains the full assignment instructions,
business context, and written-response questions.

**3. Fill in the TODOs and verify in Dagster**

Edit the stubbed files, run the pipeline in Dagster, and verify that the dbt asset checks pass.

**4. Restore the answer key (when you're done, or if you get stuck)**

```bash
uv run mds assignment --module 5 --restore
```

This copies the finished answer key files back over your working files. You can also browse the
answers directly at `assignments/module5/answers/` without overwriting your work.

### Instructor commands

**Sync answer keys after updating a live model:**

```bash
uv run mds sync-answers
```

Run this any time you update one of the live model files so the `answers/` directories stay in
sync with the finished code.

**Remove duplicate parquet files after Module 5:**

```bash
uv run mds cleanup-dupes
```
