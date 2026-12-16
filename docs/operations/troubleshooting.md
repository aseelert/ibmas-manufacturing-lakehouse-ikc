# Troubleshooting Guide

Common issues and solutions for the Medallion Lakehouse IKC project.

Issues that bit us on the live cluster (search index, MinIO TLS, stale credentials) are
written up with cause and fix in [Known issues](known-issues.md).

## Quick Diagnostics

Run these commands first to identify the issue:

```bash
# 1. What is missing or stale, with the fixing command (read-only)
bin/demo status
bin/demo preflight --doctor

# 2. Check the Presto connection
bin/demo dbt debug

# 3. Check local services
bin/demo docker ps

# 4. Every run is logged; the newest log and last result
tail -n 40 logs/latest.log
cat logs/last-status.json
```

Do not use your own `oc` context: `bin/demo` talks to the cluster through
`.state/kubeconfig`, logged in with the `.env` credentials.

## Symptom table

| Symptom | Cause | Fix |
|---|---|---|
| `setup` stops at "input(s) missing" | step 0 found gaps (Python < 3.10, `.env` keys or placeholders, `oc`) | fix what the list names; nothing was installed yet |
| Docker stage or `docker up` stops with a reason | daemon down, or no `compose` plugin | start OrbStack / Docker Desktop / `podman machine start`; check `bin/demo status --require-runtime`. The stage is off by default |
| `API key REJECTED`, HTTP 401 | the key was rotated elsewhere, or expired | `bin/demo token` stops and leaves `.env` alone; copy the current key, or `bin/demo token --allow-rotate`, or `bin/demo rotate`; then `bin/demo catalog --refresh-credentials` |
| Exit **75**, "another run holds the lock" | `.state/demo.lock` is held | wait for the holder shown by `bin/demo status`; a lock whose pid is gone is taken over automatically |
| `catalog` refuses the project / catalog / connection | a same-named object without this demo's `[owner:...]` marker | choose another name in `WXD_CPD_*`, or `bin/demo catalog --adopt-foreign` (use it) / `--mark-owned` (mark it; `--drop` and `reset` will then delete it) |
| `catalog` exit 3 / 4 | CPD job unfinished / finished with problems | `bin/demo catalog --status`; `run-all --resume` retries |
| "TLS failure", `SSL certificate verify failed` | `certs/watsonxdata-ca.pem` missing or from another cluster | `bin/demo env` (rebuilds it); never silently disabled: `WXD_SSL_VERIFY=false` must be set by you |
| "OpenShift CA changed" | `.state/ocp-ca.<host>.pem` no longer matches the API server | compare the printed fingerprints, delete the file; or set `WXD_OPENSHIFT_CA` |
| `oc ... timed out after Ns` | VPN, or wrong `WXD_OPENSHIFT_API` | check both |
| Lineage "not delivered" | Manta DSD missing, key rejected, or backend down | `bin/demo preflight --only lineage`; first run: the `catalog` stage creates the DSD and `run-all` re-sends |
| `dbt debug`: `Connection test: [ERROR]` | key or token rejected, or the Presto engine is down | `bin/demo token`; `bin/demo status --section credentials,endpoints` |
| `Pass 2 failed` in `om-ingest` | `catalog.json` or `manifest.json` missing or stale | `bin/demo dbt docs generate`, retry |
| OpenMetadata stuck at "Migrating..." | first start | wait for `om-execute-migrate-all` to exit 0 |
| Metabase "Database connection error" | the API key was rotated | `bin/demo metabase-repair` |
| Port already in use (3002, 3003, 5020, 8595) | another process holds it | stop it, or change the left side of the mapping in `docker/docker-compose.yml` |
| Presto `503`, "authenticator was not loaded" | engine restarting | wait about a minute and retry |
| Reset ends "NOT clean" | an object is LEFT or UNKNOWN | read the verdict line; fix the cause (login, 5xx) and run `bin/demo reset` again |

---

## Authentication & Connection Issues

### Problem: "401 Unauthorized" errors

**Symptoms:**
- dbt fails with HTTP 401
- Metabase can't connect to Presto
- API calls fail with authentication errors

**Diagnosis:**
```bash
# WORKING / REJECTED / UNREACHABLE for the API key, expiry of the bearer token
bin/demo status --section credentials
```

**Solution:**
```bash
# Quick fix: refresh the bearer token (never mints a new API key)
bin/demo token

# It says "WXD_API_KEY rejected (401)": another checkout may have rotated it —
# copy that key into .env. Otherwise mint a new one and repair the holders:
bin/demo rotate
bin/demo catalog --refresh-credentials

# Verify fix
bin/demo dbt debug
# Should show "Connection test: OK"
```

---

### Problem: "SSL certificate verify failed"

**Symptoms:**
- dbt debug fails with SSL error
- Python requests fail with certificate verification error

**Diagnosis:**
```bash
# Check cert file exists
ls -la certs/watsonxdata-ca.pem

# Check cert is valid
openssl x509 -in certs/watsonxdata-ca.pem -noout -dates
```

**Solution:**
```bash
# Rebuild the CA bundle and connection JSON from the cluster
bin/demo env

# Or the full setup (safe to repeat)
bin/demo setup

# Verify fix
bin/demo dbt debug
```

---

### Problem: "Could not connect to Presto"

**Symptoms:**
- dbt debug shows connection failed
- Timeout errors

**Diagnosis:**
```bash
# Test basic connectivity
nc -zv $WXD_HOST $WXD_PORT

# Check Presto engine is running
# oc only through the .env login bin/demo keeps in .state/kubeconfig — never your own context
set -a; . ./.env; set +a; export KUBECONFIG="$PWD/.state/kubeconfig"
oc get wxdengine -n "$WXD_OPENSHIFT_NAMESPACE"
# The CR for $WXD_PRESTO_ENGINE_ID (named lakehouse-<engine>) should be RUNNING
```

**Solutions:**

**If Presto engine is stopped:** resume it in the watsonx.data console
(Infrastructure → Engines → the engine named by `WXD_PRESTO_ENGINE_ID` → Resume), or
with the lakehouse MCP tool `resume_presto_engine`. Engine ids drift when an engine is
re-provisioned; `bin/demo setup` re-discovers the current one.

**If network issue:**
```bash
# Check VPN connection
ping api.cluster.example.com

# The .env login is re-done by setup / env; do not oc login by hand
bin/demo env
```

---

## Data Ingestion Issues

### Problem: `bin/demo upload` fails

**Symptoms:**
- Port-forward fails
- Upload times out
- "Connection refused" errors

**Diagnosis:**
```bash
# upload starts its own oc port-forward when the MinIO endpoint is local
# (WXD_OBJECT_STORE_AUTO_PORT_FORWARD=true); check nothing else holds port 9000
lsof -i :9000

# Check MinIO service
oc get svc -n cpd-instance | grep minio
```

**Solutions:**

**Kill existing port-forward:**
```bash
# Find PID
ps aux | grep "port-forward.*9000"

# Kill it
kill <PID>

# Retry upload
bin/demo upload
```

**Manual port-forward:**
```bash
# Start manually
export KUBECONFIG="$PWD/.state/kubeconfig"
oc port-forward -n cpd-instance svc/ibm-lh-lakehouse-minio-svc 9000:9000 &

# Then upload
bin/demo upload
```

---

### Problem: `bin/demo ingest` job fails

**Symptoms:**
- Ingestion job shows FAILED status
- cpdctl returns error
- Tables not created in `dbt_lh_01_raw`

**Diagnosis:**
```bash
# Check job status
bin/demo ingest --status --batch <batch-id>

# Check Spark driver logs
oc logs -n cpd-instance -l component=spark-driver --tail=100

# Verify CSVs exist in MinIO
oc port-forward -n cpd-instance svc/ibm-lh-lakehouse-minio-svc 9000:9000 &
# Browse to http://localhost:9000 and check bucket
```

**Common Causes & Solutions:**

**1. CSV file not found in MinIO:**
```bash
# Solution: Re-upload
bin/demo upload

# Verify files
aws s3 ls s3://iceberg-bucket/lakehouse_demo/raw/ --endpoint-url http://localhost:9000
```

**2. Schema inference failed (bad CSV format):**
```bash
# Solution: Check CSV is comma-delimited and has header
head -n 5 01-dbt/seeds/raw_sap_operations.csv

# Re-convert if needed
bin/demo setup
```

**3. Memory limits exceeded (large CSV):**
```bash
# Solution: Increase Spark executor memory via CPD console
# Or split large CSV into smaller chunks
```

**Retry single table:**
```bash
bin/demo ingest --table raw_sap_operations --wait
```

---

## dbt Issues

### Problem: dbt models fail to build

**Symptoms:**
- `bin/demo dbt run` fails with SQL error
- Models show ERROR status
- Timeout errors

**Diagnosis:**
```bash
# Run with debug logging
bin/demo dbt run --debug --select <failing_model>

# Check compiled SQL
cat target/compiled/lakehouse_demo/<model_path>/<model>.sql

# Test SQL directly
bin/demo dbt run-operation query --args '{sql: "SELECT COUNT(*) FROM dbt_lh_02_bronze.bronze_sap_operations"}'
```

**Common Solutions:**

**1. Syntax error in model SQL:**
```bash
# Compile without running
bin/demo dbt compile --select <model>

# Fix SQL in models/ directory
vi 01-dbt/models/silver/silver_sap_operations.sql
```

**2. Missing source table:**
```bash
# Check source exists
bin/demo dbt run-operation query --args '{sql: "SHOW TABLES IN dbt_lh_01_raw"}'

# Re-run ingestion if missing
bin/demo ingest --table raw_operations --wait
```

**3. Memory/timeout issues:**
```bash
# Run with single thread
bin/demo dbt run --threads 1

# Limit rows for testing
# Add WHERE clause to model for testing:
-- WHERE _ingested_at >= CURRENT_DATE - INTERVAL '7' DAY
```

---

### Problem: "Relation already exists" error

**Symptoms:**
- dbt fails with "table already exists"
- Cannot create model

**Solution:**
```bash
# Drop and recreate
bin/demo dbt run --full-refresh --select <model>

# Or drop manually
bin/demo dbt run-operation query --args '{sql: "DROP TABLE IF EXISTS dbt_lh_03_silver.silver_sap_operations"}'

# Then re-run
bin/demo dbt run --select silver_sap_operations
```

---

### Problem: dbt tests fail

**Symptoms:**
- `bin/demo dbt test` shows FAIL
- Data quality violations

**Diagnosis:**
```bash
# Run tests with details
bin/demo dbt test --store-failures

# Check failed rows
bin/demo dbt run-operation query --args '{sql: "SELECT * FROM dbt_lh_03_silver.unique_bronze_operations_vorgang_id LIMIT 10"}'
```

**Solutions:**

**Duplicate key violations:**
```bash
# Find duplicates
bin/demo dbt run-operation query --args '{sql: "
  SELECT vorgang_id, COUNT(*) as cnt
  FROM dbt_lh_02_bronze.bronze_sap_operations
  GROUP BY vorgang_id
  HAVING COUNT(*) > 1
"}'

# Fix in source data or add dedupe logic to bronze model
```

**Null constraint violations:**
```bash
# Find nulls
bin/demo dbt run-operation query --args '{sql: "
  SELECT COUNT(*)
  FROM dbt_lh_02_bronze.bronze_sap_operations
  WHERE vorgang_id IS NULL
"}'

# Add COALESCE or filter in model
```

---

## Docker Services Issues

### Problem: Docker services won't start

**Symptoms:**
- `bin/demo docker up` fails
- Containers crash immediately
- Port already in use errors

**Diagnosis:**
```bash
# Check what's using ports
lsof -i :3002  # Marquez
lsof -i :3003  # Metabase
lsof -i :8595  # OpenMetadata

# Check the daemon is running (docker, OrbStack or podman)
bin/demo status --require-runtime

# Check logs
bin/demo docker logs metabase
bin/demo docker logs openmetadata-server
```

**Solutions:**

**Port conflicts:**
```bash
# Kill process using port
lsof -ti :3003 | xargs kill -9

# Or change port in docker-compose.yml
vi docker/docker-compose.yml
# Change "127.0.0.1:3003:3000" to "127.0.0.1:3004:3000"
```

**Docker out of memory:**
```bash
# Increase Docker memory limit
# Docker Desktop → Settings → Resources → Memory: 8GB+

# Restart Docker
```

**Corrupted volumes:**
```bash
# Remove volumes and restart (deleting volumes needs --yes or a typed DELETE)
bin/demo docker down -v --yes
bin/demo docker up
```

---

### Problem: Metabase connection fails

**Symptoms:**
- Metabase UI loads but can't query Presto
- "**MetabasePass**" sentinel still present

**Solution:**
```bash
# Repair Metabase credentials
bin/demo metabase-repair

# Restart Metabase
docker restart lakehouse-metabase

# Test connection in Metabase UI:
# Settings → Admin → Databases → watsonx.data (Presto) → Test Connection
```

---

### Problem: OpenMetadata ingestion fails

**Symptoms:**
- `bin/demo om-ingest` fails
- No tables appear in OpenMetadata
- Airflow DAG errors

**Diagnosis:**
```bash
# Check OpenMetadata health
curl http://localhost:8595/api/v1/system/version

# Check Airflow logs
bin/demo docker logs om-ingestion
```

**Solutions:**

**dbt manifest not found:**
```bash
# Generate dbt docs first
bin/demo dbt docs generate

# Verify manifest exists
ls -la target/manifest.json

# Retry ingestion
bin/demo om-ingest
```

**Connection timeout:**
```bash
# Check Presto is reachable from container
docker exec lakehouse-openmetadata ping $WXD_HOST

# May need to update connection in OM UI
```

---

## Performance Issues

### Problem: Queries are very slow

**Symptoms:**
- dbt models take >5 minutes
- Simple queries timeout

**Diagnosis:**
```bash
# Check Presto coordinator memory
# oc only through the .env login bin/demo keeps in .state/kubeconfig — never your own context
set -a; . ./.env; set +a; export KUBECONFIG="$PWD/.state/kubeconfig"
oc describe pod -n "$WXD_OPENSHIFT_NAMESPACE" -l component=coordinator

# Check for large scans
bin/demo dbt run --debug --select <slow_model>
# Look for "Full table scan" in logs
```

**Solutions:**

**Add filters to reduce data:**
```sql
-- In your model, add WHERE clause
WHERE _ingested_at >= CURRENT_DATE - INTERVAL '30' DAY
```

**Run with fewer threads:**
```bash
bin/demo dbt run --threads 1
```

**Scale up Presto engine:** in the watsonx.data console (Infrastructure → Engines →
the engine named by `WXD_PRESTO_ENGINE_ID` → Resize), or with the lakehouse MCP tool
`scale_presto_engine`. See the `ibmas-watsonxdata-engine-control` skill for sizes.

---

## File & Path Issues

### Problem: "No such file or directory"

**Symptoms:**
- Scripts fail with path errors
- CSV files not found

**Diagnosis:**
```bash
# Check current directory
pwd
# Should be: /Users/<you>/GitHub/ibmas-manufacturing-lakehouse-ikc

# List expected files
ls -la 01-dbt/seeds/raw_*.csv
ls -la data/input/csv/
```

**Solutions:**

**Wrong directory:**
```bash
# Always run from repo root
cd /Users/<you>/GitHub/ibmas-manufacturing-lakehouse-ikc
bin/demo <command>
```

**CSV files missing:**
```bash
# Re-run setup to convert
bin/demo setup

# Or convert manually
bin/demo excel
```

---

## Python / venv Issues

### Problem: "Command not found: dbt"

**Symptoms:**
- `dbt` command fails
- Python packages not found

**Solution:**
```bash
# Recreate venv
rm -rf .venv
bin/demo setup

# Verify
ls -la .venv/bin/dbt
```

---

### Problem: Python dependency conflicts

**Symptoms:**
- pip install fails
- Version conflicts

**Solution:**
```bash
# Clean install
rm -rf .venv
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

---

## General Debugging Tips

### Enable verbose logging

```bash
# dbt
bin/demo dbt run --debug

# See compiled SQL
cat target/compiled/lakehouse_demo/<path>/<model>.sql

# oc commands
oc --loglevel=9 get pods
```

### Check system resources

```bash
# Disk space
df -h

# Memory
free -h  # Linux
vm_stat  # macOS

# Docker
docker stats
```

### Reset to known-good state

```bash
# Preview, then reset (type DELETE; --yes skips the prompt)
bin/demo reset --dry-run
bin/demo reset

# Re-setup on the minimal .env that reset rewrote (do not copy .env.example over it)
bin/demo run-all --from setup

# Verify
bin/demo dbt debug
```

---

## Still Stuck?

1. **Check logs:**
   - dbt: `01-dbt/logs/dbt.log`
   - Docker: `bin/demo docker logs <service>`
   - OpenShift: `oc logs <pod>`

2. **Search issues:**
   - GitHub: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/issues
   - dbt: https://github.com/dbt-labs/dbt-core/issues

3. **Get help:**
   - Review [FAQ](faq.md)
   - Check [Runbook](runbook.md)
   - Raise an issue with:
     - Error message (full stack trace)
     - Steps to reproduce
     - Output of `bin/demo dbt debug`

---

**Related**: [FAQ](faq.md) | [Runbook](runbook.md) | [Commands Reference](../reference/commands.md)
