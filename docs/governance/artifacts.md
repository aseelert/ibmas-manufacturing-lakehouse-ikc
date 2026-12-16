# Governance Artifacts

The artifacts provisioned into [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) by `bin/demo governance` are the
CSVs in `governance/ikc/`. They are the **source of truth**, edited by hand and reviewed in
git (not generated; `build_artifacts.py` only validates the historic design JSON).

!!! info "Why this page is short"
    The full inventory (every count, the per-category split, the terms without a data class
    and why, the two silent-failure traps) lives in one place:
    [`governance/ikc/README.md`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/governance/ikc/README.md).
    Duplicating it here is how this page went stale once already, so it holds only the
    format reference below.

## The model in numbers

| Type | Count | File |
|---|---:|---|
| Categories | 7 (root `Manufacturing Lakehouse` + 6) | `01_categories.csv` |
| Classifications | 4 (`Intern`, `Vertraulich`, `Mitbestimmungspflichtig`, `Freitext mit Personenbezugsrisiko`) | `03_classifications.csv` |
| Business terms | 100 | `02_business_terms.csv` |
| Term relationships | 105 rows, 70 terms | `02b_term_relationships.csv` |
| Data classes | 96 (all `MFG `), 22 classified, 85 distinct terms bound | `04_data_classes.csv` |
| Rules | 19 | `06_rules.csv` |

Category paths use `>>` as the separator - **not** `/` - and a term's `Category` column
carries the full path from the root: `Manufacturing Lakehouse >> Fertigung`. Terms are named
after the **source column names**, in the source system's own (German) language.

!!! danger "Two traps"
    **`Classifications` on a data class must be the full `>>` path**
    (`Manufacturing Lakehouse >> Data Governance >> Intern`); a bare name is silently dropped.
    **`Related Terms` are symmetric**; importing them one term at a time loses links.
    Details: `governance/ikc/README.md`.

## CSV Authoring

### Multiple values need multiple rows

This is the single most common cause of a failed import. Tags, Classifications
and Related Terms are **not** comma- or semicolon-separated lists:

```csv
Name,Artifact Type,Category,Description,Tags
Fertigungsauftrag,glossary_term,Manufacturing Lakehouse >> Fertigung,Production order,sap
,,,,production
```

The continuation row repeats nothing — Name, Artifact Type and Category are left
blank, and the row carries exactly one additional value. A comma-separated list
in one cell is read as a single name and fails with `GIM00015E`.

### Column reference

=== "Categories"

    ```csv
    Name,Artifact Type,Category,Description
    ```

=== "Business terms"

    ```csv
    Name,Artifact Type,Category,Description,Tags,Abbreviations
    ```

=== "Classifications"

    ```csv
    Name,Artifact Type,Category,Description,Parent Classification
    ```

=== "Data classes"

    ```csv
    Name,Artifact Type,Category,Description,Tags,Classifications,Related Terms,Enabled,Definition
    ```

    `Classifications` and `Related Terms` take the **full `>>` path**.

=== "Term relationships (02b)"

    ```csv
    Name,Artifact Type,Category,Related Terms,Type of Terms,Part of Terms,Synonyms
    ```

=== "Rules"

    ```csv
    Name,Artifact Type,Category,Description
    ```

    Artifact type is `rule` — **not** `governance_rule`, which fails with `GIM00006E`.

### Data class XML

The `Definition` column holds an inline XML document. Note the `MFG_` id prefix
and the two-part match — value regex plus column-name filter. The element is
`<RegexClassifier>`; `<RegularExpressionClassifier>` is not an IBM element and silently
degrades the class to column-name matching (`OtherMatchingCriteria`):

```xml
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<DataClasses xmlns="http://www.ibm.com/infosphere/ia/classification/DataclassesDefinition">
  <DataClass id="MFG_OrderNumber" name="MFG Order Number"
             description="Matches source column order_number"
             priority="100" active="true" provider="CUSTOM">
    <RegexClassifier scope="value">
      <RegularExpression>^sdv-id-[0-9]{8}$</RegularExpression>
    </RegexClassifier>
    <ColumnNameFilter>
      <ColumnNameRegularExpression>^order_number$</ColumnNameRegularExpression>
    </ColumnNameFilter>
  </DataClass>
</DataClasses>
```

## Provisioning

```bash
bin/demo governance --dry-run     # preview every write
bin/demo governance               # import + publish + verify, in order
bin/demo governance --verify-only # inventory what is published
bin/demo governance check         # read-only diff of the CSVs against the cluster
```

Import order is load-bearing and each stage is published before the next runs (the
publish gate stops the run with exit 1 if a stage cannot be confirmed) - see
[governance/README.md](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/governance/README.md)
and [scripts/governance/README.md](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/tree/main/scripts/governance)
for the dependency table and error-code reference.

## Next Steps

- [IKC Integration](ikc.md) — how the catalog connects to [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata)
- [Metadata Enrichment](enrichment.md) — applying data classes to Gold columns
