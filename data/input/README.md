# Input Data

Place source data files here before ingestion.

```
data/input/
├── csv/           ← Source CSV files converted to upload-ready raw_*.csv files
└── excel/         ← Excel files (.xlsx / .xls) — convert with `bin/demo excel` (scripts/data/excel_to_csv.py)
```

The conversion script reads every sheet of an Excel file and writes one CSV per sheet
into `01-dbt/seeds/` with the naming pattern `raw_<sheet_name>.csv`. Those files
are staged to object storage by `bin/demo upload` and loaded into Iceberg by
`bin/demo ingest --wait`.

`bin/demo setup` converts `data/input/csv/*.csv` (fixed filename map in `scripts/data/csv_to_seeds.py`)
and checks the inputs first; `bin/demo upload` and `bin/demo ingest` skip files and tables that are
already current (manifests in `.state/`; `bin/demo data status` shows what would run).
