# Repository Guidelines

## Project Structure & Module Organization

- `notebooks/` contains the course labs as Databricks source-format Python notebooks. Files are numbered in teaching order, for example `lab-1-explorando-a-arquitetura-com-a-spark-ui.py`.
- `boards/` contains one PDF per lesson, exported from the author's Excalidraw boards. Do not edit the PDFs here.
- `README.md` documents prerequisites, dataset behavior, and the expected execution sequence.
- Runtime data is not versioned. Labs create files under `/Volumes/<catalog>/spark_fundamentals/dados/` and managed tables in the `spark_fundamentals` schema.

Preserve notebook dependencies: Lab 1 prepares source data, Lab 3 creates `bitcoin_limpo`, Lab 4 reads that table, and Lab 6 updates and restores it.

## Build, Test, and Development Commands

This repository has no local build, package manager, or automated test suite. Develop and validate in Databricks Runtime 17.3 LTS.

- Import the repository as a Databricks Git folder, then run notebooks interactively in numeric order.
- Use classic all-purpose compute with Unity Catalog. Labs using Spark UI or `df.rdd` require Dedicated access mode, at least one worker, and Photon disabled.
- Run `git diff --check` before submitting to catch whitespace errors.
- Run `git status --short` to confirm that generated data or unrelated files are not included.

## Coding Style & Naming Conventions

Keep Databricks source markers intact: `# Databricks notebook source`, `# COMMAND ----------`, and `# MAGIC %md`. Use four-space Python indentation, `snake_case` for functions and DataFrames, and uppercase names for shared configuration constants such as `CATALOGO`, `SCHEMA`, and `VOLUME`. Prefer explicit Spark schemas and readable, chained transformations. Keep instructional prose and user-facing messages in Portuguese, matching the existing labs.

Name new labs `notebooks/lab-<number>-<descriptive-slug>.py`. Avoid committing exported HTML, datasets, checkpoints, or credentials.

## Testing Guidelines

Execute every changed cell and its downstream cells in a clean or reset workspace. Verify displayed counts, schemas, assertions, table state, and Spark UI observations described in the Markdown. For cross-lab changes, rerun all dependent labs. Confirm Lab 6 reaches its restore step so repeated runs begin from a known state.

## Commit & Pull Request Guidelines

History uses short, imperative or descriptive commit subjects, often in Portuguese (for example, `README: escola é DL Treinamentos`). Keep each commit focused on one lesson or documentation change. Pull requests should explain the teaching goal, list affected labs, document the compute used for validation, and note any changed outputs or prerequisites. Link related issues; include screenshots only when Spark UI behavior or rendered notebook content changes.
