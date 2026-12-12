# Call Center dbt Project

This directory is the [dbt](https://docs.getdbt.com/) project for the course. It contains all of the transformation logic that models the call center data warehouse from the ingested raw data.

## What is dbt?

dbt (data build tool) is an open-source framework that lets you transform data in your warehouse using SQL. You write modular SQL `SELECT` statements (called *models*), and dbt handles dependency resolution, testing, and documentation. It follows software engineering best practices — version control, testing, and CI/CD — applied to data transformation.

> This project runs on **dbt v2**, powered by dbt Labs' Rust-based **Fusion** engine (installed as
> the plain `dbt` package). Fusion bundles its own native DuckDB engine directly, so there's no
> separate `dbt-duckdb` adapter dependency. See [`AGENTS.md`](AGENTS.md) for Fusion-specific CLI
> quirks (e.g. around `dbt docs generate`/`docs serve`).

## What's in this project?

| Directory / File | Description |
|---|---|
| `models/sources/` | Declares the raw source tables ingested by the pipelines |
| `models/staging/` | Light cleaning and standardization of raw source data |
| `models/ops_analysis/` | Intermediate models for call center operational analysis |
| `models/data_marts/` | Final, business-facing data mart models |
| `seeds/` | Static CSV data (agents, managers, customers, assignments) loaded into the warehouse by dbt |
| `tests/` | Custom data quality tests |
| `macros/` | Reusable Jinja/SQL macros |
| `dbt_project.yml` | Main dbt project configuration |
| `packages.yml` | dbt package dependencies |

## Setup

Before running any dbt commands, install the declared packages:

```bash
# From the repo root
uv run dbt deps --project-dir call_center --profiles-dir call_center
```

This is required after a fresh clone and any time `packages.yml` is updated.

## Building, generating, and serving docs

Build the models first (incremental models require the `start_date`/`end_date` vars), then
generate the docs site **without** recompiling, and finally serve it with an explicit
`--target-path`. This exact order is required under dbt v2 (Fusion):

```bash
# From the repo root

# 1. Build — dbt docs generate doesn't forward --vars itself, so incremental models
#    must already be built with the date window you want reflected in the docs
uv run dbt build --project-dir call_center --profiles-dir call_center --vars '{"start_date": "2025-01-01", "end_date": "2025-01-31"}'

# 2. Generate docs from the already-built state, skipping a (var-less) recompile
uv run dbt docs generate --project-dir call_center --profiles-dir call_center --no-compile

# 3. Serve the docs — pass --target-path explicitly; it is not inferred from --project-dir
uv run dbt docs serve --project-dir call_center --target-path call_center/target
```

Then open the URL printed in the terminal (defaults to `http://127.0.0.1:8580`).
