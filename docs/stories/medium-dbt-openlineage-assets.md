# Asset Notes for the Medium Story

This file tracks which visuals are public-safe for the Medium story and which internal screenshots should not be published without redaction.

## Public-safe generated visuals

| Asset | Purpose |
| --- | --- |
| `docs/assets/medium-dbt-lineage-flow.svg` | Main architecture flow |
| `docs/assets/medium-dbt-lineage-flow.png` | PNG export for Medium upload |
| `docs/assets/medium-dbt-manta-vs-marquez.svg` | Marquez versus IBM Manta comparison |
| `docs/assets/medium-dbt-manta-vs-marquez.png` | PNG export for Medium upload |
| `docs/assets/medium-enterprise-lineage-coverage.svg` | Enterprise lineage coverage across transformations, BI, Manta, and MCP |
| `docs/assets/medium-enterprise-lineage-coverage.png` | PNG export for Medium upload |
| `docs/assets/medium-manta-dbt-lineage-example.svg` | Sanitized Manta dbt OpenLineage canvas retained as a generated fallback |
| `docs/assets/medium-manta-dbt-lineage-example.png` | PNG export retained as a generated fallback |
| `docs/assets/medium-manta-exact-masked.png` | Exact Manta screenshot with only the sensitive word masked by overlays |
| `docs/assets/medium-marquez-dbt-ol-lineage-example.svg` | Sanitized Marquez dbt-ol OpenLineage canvas based on the provided example |
| `docs/assets/medium-marquez-dbt-ol-lineage-example.png` | PNG export for Medium upload |

## Internal screenshots that need redaction before publication

| Asset | Reason |
| --- | --- |
| `docs/assets/marquez-dbt-lineage.png` | Contains internal namespace and schema names |
| `docs/assets/marquez-dataops.png` | Contains internal namespace and run metadata |
| `docs/assets/manta-lineage-example.png` | Contains internal catalog, schema, and connection labels |
| `docs/assets/wxd-data-manager-raw.png` | Contains platform and schema/table details |
| `docs/assets/metabase-dashboard.png` | Contains internal dashboard labels and domain terms |

For public publication, use the generated visuals above unless a screenshot has been reviewed and redacted.
