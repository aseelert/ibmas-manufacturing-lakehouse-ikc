# Frequently Asked Questions (FAQ)

Common questions about the Medallion Lakehouse IKC project.

## General Questions

??? question "What is this project?"
    
    The Medallion Lakehouse IKC project demonstrates:
    
    - **Bronze → Silver → Gold** medallion architecture
    - **dbt** transformations on watsonx.data
    - **IBM Knowledge Catalog** governance integration
    - **OpenMetadata** and **Marquez** for lineage
    - **Metabase** BI dashboards
    
    It processes manufacturing data (production orders, operations, quality complaints, component states).

??? question "Do I need access to IBM Cloud?"
    
    Yes, you need access to:
    
    - IBM Software Hub cluster (`cpd-cpd-instance.apps.cluster.example.com`)
    - Valid CPD API key
    - OpenShift CLI (`oc`) access
    
    The project connects to an on-premise CPD cluster, not public IBM Cloud.

??? question "Can I run this locally?"
    
    **Partially**:
    
    - Metabase, OpenMetadata, Marquez run in Docker locally
    - dbt runs locally but connects to remote Presto
    - Presto engine runs on the cluster (not local)
    - Iceberg tables are stored on cluster MinIO
    
    You need cluster access for data processing.

## Setup Questions

??? question "Why does setup take so long?"
    
    `bin/demo setup` does many things:
    
    1. Creates Python virtual environment
    2. Installs 40+ packages
    3. Downloads cpdctl binary
    4. Converts Excel/CSV files
    5. Logs into OpenShift
    6. Extracts CA certificate
    7. Fetches API keys and tokens
    
    It first checks every input offline (about 1 s) and lists what is missing, before it
    installs anything. The `oc` login goes into `.state/kubeconfig`, never your own kubeconfig.
    The connection JSONs are built from the cluster, so no UI export is needed.

    **First run**: 3-5 minutes  
    **Subsequent runs**: 30-60 seconds (pip is skipped while `requirements.txt` is unchanged)

??? question "What's the minimum Python version?"
    
    **Python 3.10 or newer** (3.11 is pinned in `.python-version`). `setup` builds `.venv`
    with the newest `python3.13` ... `python3.10` it finds, and rebuilds an older `.venv`.
    macOS's `/usr/bin/python3` is 3.9 and too old.
    
    `bin/demo preflight` reports which interpreter setup will use. If none is new enough,
    install one via Homebrew, pyenv or the system package manager.

??? question "Do I need Docker?"
    
    **Optional**. Docker, OrbStack or podman is only for local services (the `docker` stage is off
    in `run-all` unless you pass `--with docker`):
    
    - Marquez (lineage tracking)
    - Metabase (BI dashboards)
    - OpenMetadata (data catalog)
    
    The core pipeline works without Docker.

## Command Questions

??? question "What's the difference between `upload` and `spark upload`?"
    
    | Command | Status | What It Does |
    |---------|--------|--------------|
    | `bin/demo upload` | **Current** | Upload CSVs to MinIO |
    | `bin/demo spark upload` | **Deprecated** | Same thing (old name) |
    
    The old name was confusing - it uploads CSVs for **cpdctl ingestion**, not for Spark.
    Both work, but `upload` is clearer.

??? question "Why `bin/demo ingest` instead of `dbt seed`?"
    
    **Presto has a 4 GB memory limit.**
    
    - `dbt seed` sends INSERT statements → OOMs on large CSVs
    - `bin/demo ingest` uses cpdctl + Spark → handles GBs of data
    
    Use `bin/demo ingest` for production data loading.

??? question "When should I use `bin/demo rotate` vs `bin/demo token`?"
    
    | Command | When to Use | Duration |
    |---------|-------------|----------|
    | `bin/demo token` | Quick bearer-token refresh; never mints a new key (a rejected key stops with a hint) | ~5 sec |
    | `bin/demo rotate` | The API key is rejected: mints a new one, repairs Metabase + OpenMetadata | ~2 min |
    
    Use `token` for daily refreshes. The API key never expires; use `rotate` only when it
    was rejected — a new key breaks other checkouts, running MCP servers and the CPD
    connection (`bin/demo catalog --refresh-credentials`).

## Pipeline Questions

??? question "How long does the pipeline take?"
    
    **End-to-end (upload → ingest → dbt → test)**:
    
    - **First run**: 10-15 minutes
    - **Incremental**: 3-5 minutes
    
    Breakdown:
    - Upload: 15-30 seconds
    - Ingest: 2-3 minutes (largest table: raw_sap_operations)
    - dbt run: 2-4 minutes
    - dbt test: 30-60 seconds

??? question "Can I run just one layer (bronze, silver, or gold)?"
    
    Yes!
    
    ```bash
    # Run just bronze
    bin/demo dbt run --select bronze
    
    # Run just silver
    bin/demo dbt run --select silver
    
    # Run just gold
    bin/demo dbt run --select gold
    
    # Run one model + downstream
    bin/demo dbt run --select silver_sap_operations+
    ```

??? question "What if a model fails?"
    
    **Diagnosis**:
    ```bash
    # See error details
    bin/demo dbt run --debug --select <failing_model>
    
    # Check compiled SQL
    cat target/compiled/lakehouse_demo/<path>/<model>.sql
    ```
    
    **Common fixes**:
    - Source table missing → re-run ingest
    - SQL syntax error → fix model file
    - Timeout → add WHERE filter to reduce data

## Data Questions

??? question "Where does my source data go?"
    
    **Source data flow**:
    
    ```
    data/input/csv/           # Your CSV files
    data/input/excel/         # Your Excel files
         ↓ (bin/demo setup)
    01-dbt/seeds/raw_*.csv    # Converted comma-delimited
         ↓ (bin/demo upload)
    MinIO: s3://iceberg-bucket/lakehouse_demo/raw/
         ↓ (bin/demo ingest)
    Iceberg: dbt_lh_01_raw schema
         ↓ (bin/demo dbt run)
    dbt_lh_02_bronze → silver → gold
    ```

??? question "Can I add my own data?"
    
    **Yes!** Follow these steps:
    
    1. Drop CSV or Excel in `data/input/`
    2. Run `bin/demo setup` to convert
    3. Add to bronze sources: `models/bronze/bronze_sources.yml`
    4. Create bronze model: `models/bronze/bronze_<name>.sql`
    5. Run pipeline: `bin/demo upload && bin/demo ingest --wait && bin/demo dbt run`
    
    See [Add New Data Entity](../transform/models.md) for details.

??? question "How do I query the data?"
    
    **Option 1: dbt run-operation**
    ```bash
    bin/demo dbt run-operation query --args '{sql: "SELECT * FROM dbt_lh_04_gold.gold_production_quality_kpi LIMIT 10"}'
    ```
    
    **Option 2: Metabase**
    - http://localhost:3003
    - Visual query builder or SQL editor
    
    **Option 3: Presto CLI**
    ```bash
    presto-cli --server $WXD_HOST:$WXD_PORT \
      --catalog iceberg_data \
      --schema dbt_lh_04_gold
    ```

## Troubleshooting Questions

??? question "Why do I get '401 Unauthorized' errors?"
    
    **Usually the bearer token expired**, which lives hours. The API key itself does not expire,
    but it stops working when it is rotated elsewhere.
    
    ```bash
    bin/demo token          # refresh the token; never mints a key
    bin/demo status --section credentials    # WORKING / REJECTED / UNREACHABLE
    ```
    
    If the key is `REJECTED`, copy the current one into `.env`, or mint a new one
    (`bin/demo token --allow-rotate`, or `bin/demo rotate`, which also repairs Metabase and
    OpenMetadata) and then run `bin/demo catalog --refresh-credentials`.

??? question "Why does Metabase show 'Connection failed'?"
    
    **The password sentinel wasn't replaced.**
    
    Fix:
    ```bash
    bin/demo metabase-repair
    bin/demo docker restart metabase
    ```

??? question "Why does `bin/demo upload` timeout?"
    
    **Port-forward conflict or network issue.**
    
    Fix:
    ```bash
    # Kill existing port-forward
    ps aux | grep "port-forward.*9000"
    kill <PID>
    
    # Retry
    bin/demo upload
    ```

??? question "How do I completely start over?"
    
    ```bash
    # Preview, then reset (you type DELETE; --yes skips the prompt)
    bin/demo reset --dry-run
    bin/demo reset
    
    # Rebuild on the minimal .env that reset rewrote (do NOT copy .env.example over it;
    # only with no .env at all: cp .env.example .env and set the three login values)
    bin/demo run-all --from setup
    ```
    
    Keep the slow part with `bin/demo reset --keep-data` and rebuild with
    `bin/demo run-all --from setup --skip upload --skip ingest`.

## Governance Questions

??? question "What order do I import IKC artifacts?"
    
    **Critical order** (must publish after each):
    
    1. `01_categories.csv`
    2. `03_classifications.csv`
    3. `02_business_terms.csv`
    4. `04_data_classes.csv`
    5. `06_rules.csv`
    
    Classifications must exist before terms can reference them.

??? question "How do I add governance to my tables?"
    
    1. Create business terms CSV
    2. Create data classes CSV with column name filters
    3. Import in IKC console
    4. Publish all drafts
    5. Run metadata enrichment in CPD project
    
    The enrichment auto-assigns data classes based on column name patterns.

## Performance Questions

??? question "Why is my query slow?"
    
    **Common causes**:
    
    - Full table scan (no WHERE filter)
    - Large joins without filters
    - Complex aggregations
    - Presto engine scaled to minimum
    
    **Fixes**:
    ```sql
    -- Add date filters
    WHERE _ingested_at >= CURRENT_DATE - INTERVAL '30' DAY
    
    -- Run with fewer threads
    bin/demo dbt run --threads 1
    
    -- Scale Presto engine: watsonx.data console → Infrastructure → Engines →
    -- the engine named by WXD_PRESTO_ENGINE_ID → Resize (or MCP scale_presto_engine)
    ```

??? question "Can I make gold tables materialized?"
    
    Yes!
    
    ```bash
    # In .env
    export WXD_GOLD_MATERIALIZED=table
    
    # Re-run
    bin/demo dbt run --select gold --full-refresh
    ```
    
    Trade-off: Faster queries, slower builds, more storage.

## Documentation Questions

??? question "Where is the documentation?"
    
    **Online**: https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/
    
    **Local**:
    - README.md - Quick overview and quick start
    - docs/getting-started/installation.md - Installation guide
    - docs/CHANGELOG.md - What changed recently
    - docs/operations/runbook.md - Operations procedures
    - docs/ - Full MkDocs site

??? question "How do I contribute to docs?"
    
    1. Edit markdown files in `docs/`
    2. Test locally: `mkdocs serve`
    3. Build: `mkdocs build`
    4. Deploy: `mkdocs gh-deploy`
    
    Or just edit and commit - GitHub Actions can auto-deploy.

## Advanced Questions

??? question "Can I run Spark jobs instead of dbt?"
    
    **Yes**, the Spark path is available:
    
    ```bash
    # Upload already done via bin/demo upload
    
    # Dry run (default): prints the payload
    bin/demo spark submit
    # Really submit
    bin/demo spark submit --submit
    
    # Check status
    bin/demo spark status <app_id>
    ```
    
    But dbt is recommended for most transformations.

??? question "How does lineage tracking work?"
    
    **dbt → Marquez**:
    - dbt emits OpenLineage events
    - Events sent to `OPENLINEAGE_URL` in .env
    - Marquez stores and visualizes
    
    **OpenMetadata**:
    - Reads dbt `manifest.json`
    - Auto-discovers table relationships
    - Shows column-level lineage

??? question "Can I use this with my own cluster?"
    
    Yes! Update `.env`:
    
    ```bash
    WXD_HOST=<your-cluster-host>
    WXD_PORT=<your-presto-port>
    WXD_CATALOG=<your-iceberg-catalog>
    WXD_SCHEMA=<your-schema-prefix>
    ```
    
    Then `bin/demo setup` to bootstrap.

## Still Have Questions?

1. Check [Troubleshooting Guide](troubleshooting.md)
2. Review [Operations Runbook](troubleshooting.md)
3. Search [GitHub Issues](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/issues)
4. Ask in your team channel

---

**Related**: [Troubleshooting](troubleshooting.md) | [Commands Reference](../reference/commands.md) | [Runbook](troubleshooting.md)
