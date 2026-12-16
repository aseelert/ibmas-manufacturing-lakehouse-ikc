# Project Notes - Best Practices

## Data Ingestion Best Practice

**ALWAYS drop raw schema before ingestion** to ensure error-free runs:

```bash
# Recommended workflow:
bin/demo upload                                          # Upload CSVs to MinIO

# Drop raw schema first (prevents conflicts)
bin/demo dbt run-operation query --args '{sql: "DROP SCHEMA IF EXISTS dbt_lh_01_raw CASCADE"}'

# Then ingest fresh
bin/demo ingest --wait                                   # Ingest all 4 tables

bin/demo dbt run --threads 1                            # Transform
bin/demo dbt test                                        # Validate
```

### Why This Matters

- **Prevents errors**: No conflicts with existing tables
- **Clean state**: Every ingestion starts fresh
- **Idempotent**: Can run multiple times safely

### Alternative: Use bin/demo reset

For a complete clean slate:
```bash
bin/demo reset --yes       # Drops all schemas (raw, bronze, silver, gold)
bin/demo setup             # Fresh setup
# ... continue with pipeline
```

---

**Updated**: September 2, 2026
**Validated**: End-to-end testing
