---
name: repository-notes
description: What ibmas-manufacturing-lakehouse-ikc is, what the factory can and cannot run for it, and the rules every agent follows here. Read before the first change or verdict.
---

# ibmas-manufacturing-lakehouse-ikc in the factory

The repository is a public dbt + watsonx.data (Presto/Iceberg) medallion lakehouse for manufacturing data, with Spark and Kafka paths, IBM Knowledge Catalog governance CSVs and a MkDocs site. You work in a fresh checkout inside a Linux container with no access to the owner's machine, services or credentials.

- Read CLAUDE.md and AGENTS.md first: dbt conventions (always `bin/demo dbt`, PARQUET only, one view per query, never `dbt seed` raw data), schema families, governance CSVs in `governance/ikc/` as the source of truth.
- The factory cannot reach the watsonx.data cluster, IKC, Spark or Kafka, and has no credentials. Prove a change by reading, by the `docs`, `shell` and `python` commands and, for dbt models, by reasoning against the conventions in CLAUDE.md; say plainly in the pull request what must be run against the cluster before merging.
- Docs are part of the product: update the page in `docs/` that explains a changed behaviour.
- **This repository is public.** Never write an internal hostname, an employer-internal URL, a work e-mail address, a real customer's or colleague's name, a token, or anything copied from a real system. Examples use `example.com` and fictional names.
- The engine pushes and opens the pull request: never push, never change `.github/workflows/`, never commit `.venv/`, `node_modules/` or build output.
