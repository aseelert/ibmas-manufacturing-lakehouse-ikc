#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  build_artifacts.py — generate the IKC governance CSVs from the design inputs
#
#  Location  : scripts/governance/build_artifacts.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Assemble governance/ikc/*.csv from the reviewed design inputs.

WHY A GENERATOR
  The design was produced by several independent passes, and they disagreed:
  three different spellings of the same six categories circulated between the
  category, term, data class and rule deliverables. IKC does not reject a bad
  '>>' path — it imports the artifact and silently drops the reference, so a
  model can publish clean and be inert. Hand-merging four files invites exactly
  that. This script freezes one vocabulary and rewrites every path from it, then
  refuses to emit anything unless every reference resolves.

WHAT IT ENFORCES
  * ONE category vocabulary. CATEGORY_ALIASES maps every spelling seen in the
    design inputs onto the frozen names; anything unmapped is a hard error.
  * Every 'Category' cell and every '>>' path resolves to a frozen category.
  * Every 'Related Terms' path resolves to a term this build actually emits.
  * Every 'Classifications' value resolves to a classification this build emits,
    or is a documented IBM built-in.
  * Data classes carry <RegexClassifier>, never <RegularExpressionClassifier>.
    The latter is not in IBM's schema: IKC parses the XML, finds no recognised
    value classifier and silently degrades the class to OtherMatchingCriteria —
    column-name matching only, value regex never evaluated. Verified on this
    cluster by reading data_class_type back after publish.
  * ColumnNameRegularExpression is rebuilt as an explicit alternation of the
    REAL column names, in every casing they actually occur in. 44 column names
    in this estate differ only by case between the raw German headers and the
    lowercase silver/gold names, and whether IKC honours an inline (?i) in the
    column-name engine is undocumented. Listing the casings removes the
    dependency entirely.
  * DataLengthFilter is dropped. An anchored value regex already bounds the
    value, and the tight min/max the design pinned to the synthetic seed's
    extremes would reject a longer real value. It is also unclear whether the
    filter counts characters or UTF-8 bytes, which matters for PRÜF-01.

STATUS - READ THIS BEFORE RUNNING IT
  governance/ikc/*.csv are the source of truth, not the output of this script. The design
  JSON in governance/design/ describes only the original core (18 of the 92 data classes,
  75 of the 100 terms): everything added since was edited in the CSVs directly. Writing from
  the design would therefore DELETE the rest. The script refuses to do that unless you pass
  --force-overwrite; --check still validates the design inputs and writes nothing.
  Validate the CSVs themselves with validate_dataclasses.py and `bin/demo governance check`.

USAGE
      .venv/bin/python scripts/governance/build_artifacts.py [--check] [--force-overwrite]

  --check            validates and reports without writing.
  --force-overwrite  write even though it would drop artifacts that exist only in the CSVs.
"""
import argparse
import csv
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

SRC = "artifacts"

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT = os.path.join(REPO, "governance", "ikc")
DESIGN = os.path.join(REPO, "governance", "design")
COLUMNS_TSV = os.path.join(REPO, "scripts", "analysis", "medallion_columns.tsv")
SEEDS = os.path.join(REPO, "01-dbt", "seeds")

def _root_category() -> str:
    """The root category the artifacts hang off.

    DEMO_GOVERNANCE_ROOT wins (provision_ikc.py reads the same variable). Otherwise the first
    top-level category in the design input. It used to be DEMO_NAME, which is the prefix of the
    CPD object names ("ibmas-lakehouse-demo") and so never matched the glossary root.
    """
    env = os.environ.get("DEMO_GOVERNANCE_ROOT", "").strip()
    if env:
        return env
    try:
        with open(os.path.join(DESIGN, "categories.json"), encoding="utf-8") as fh:
            for r in json.load(fh).get("rows", []):
                if r.get("Artifact Type") == "category" and not (r.get("Category") or "").strip():
                    return r["Name"]
    except (OSError, ValueError, KeyError):
        pass
    return "Manufacturing Lakehouse"


ROOT_CATEGORY = _root_category()

# The frozen vocabulary. Every other spelling seen in the design inputs maps here.
CATEGORIES = [
    "Fertigung",
    "Qualität",
    "Anlagen und Maschinen",
    "Stammdaten und Organisation",
    "Kennzahlen",
    "Data Governance",
]
CATEGORY_ALIASES = {
    "Organisation & Stammdaten": "Stammdaten und Organisation",
    "Organisation und Stammdaten": "Stammdaten und Organisation",
    "Anlagen & Maschinenzustand": "Anlagen und Maschinen",
    "Anlagen und Maschinenzustand": "Anlagen und Maschinen",
    "Kennzahlen & Analytik": "Kennzahlen",
    "Kennzahlen und Analytik": "Kennzahlen",
    "Qualitaet": "Qualität",
}
# Classifications the design referenced but never created.
CLASSIFICATION_ALIASES = {
    "Personenbezogen": "Mitbestimmungspflichtig",
    "Beschaeftigtendaten": "Mitbestimmungspflichtig",
    "Freitext Pruefung erforderlich": "Freitext mit Personenbezugsrisiko",
}

# Second-pass term columns. Verified empirically on this cluster by importing a
# two-row probe and reading GET /v3/glossary_terms/{id}/relationships?type=all:
#   Related Terms  -> relationship_type "related"
#   Type of Terms  -> relationship_type "is_type_of"   (narrower row names the broader term)
#   Part of Terms  -> relationship_type "is_part_of"   (part row names the whole)
# IBM only accepts the "Is a ..." half; the reciprocal is created automatically.
REL_COLUMNS = {
    "Related term": "Related Terms",
    "Is a type of": "Type of Terms",
    "Is a part of": "Part of Terms",
    "Synonym": "Synonyms",
}

# The critics rejected two hierarchies as category errors: a department acting as
# creator or as QM owner is a ROLE the same department plays in one process, not a
# subtype of department. Demoted to a plain related term.
REL_OVERRIDES = {
    ("Erstellerabteilung", "Abteilung"): "Related term",
    ("QM-Abteilung", "Abteilung"): "Related term",
}

HEADERS = {
    "01_categories": ["Name", "Artifact Type", "Category", "Description"],
    "03_classifications": ["Name", "Artifact Type", "Category", "Description",
                           "Parent Classification"],
    "02_business_terms": ["Name", "Artifact Type", "Category", "Description",
                          "Tags", "Abbreviations"],
    "04_data_classes": ["Name", "Artifact Type", "Category", "Description", "Tags",
                        "Classifications", "Related Terms", "Enabled", "Definition"],
    "06_rules": ["Name", "Artifact Type", "Category", "Description"],
    "02b_term_relationships": ["Name", "Artifact Type", "Category", "Related Terms",
                               "Type of Terms", "Part of Terms", "Synonyms"],
}


# ── helpers ─────────────────────────────────────────────────────────────────
def normalise_category(path: str, errors: list) -> str:
    """Map any category path onto the frozen vocabulary."""
    if not path:
        return ""
    parts = [p.strip() for p in path.split(">>")]
    fixed = []
    for p in parts:
        p = CATEGORY_ALIASES.get(p, p)
        fixed.append(p)
    if fixed[0] != ROOT_CATEGORY:
        fixed = [ROOT_CATEGORY] + fixed
    if len(fixed) >= 2 and fixed[1] not in CATEGORIES:
        errors.append(f"unknown category '{fixed[1]}' in path '{path}'")
    return " >> ".join(fixed)


def column_universe():
    """Every real column name, raw German headers included, keyed by lowercase.

    Both sources are needed and neither is sufficient: the seeds carry the raw
    German headers that only exist in the bronze layer, and medallion_columns.tsv
    carries the lowercase silver/gold names that only exist after dbt runs. A
    data class has to match in whichever layer the column actually lives, so the
    regex is built from the union — grouped by lowercase form, because the whole
    point is to emit every casing a name occurs in.
    """
    names = set()
    for f in sorted(os.listdir(SEEDS)):
        if f.endswith(".csv"):
            with open(os.path.join(SEEDS, f), encoding="utf-8") as fh:
                for c in next(csv.reader(fh)):
                    names.add(c.strip())
    if os.path.exists(COLUMNS_TSV):
        with open(COLUMNS_TSV, encoding="utf-8") as fh:
            for row in csv.DictReader(fh, delimiter="\t"):
                names.add(row["column"].strip())
    by_lower = {}
    for n in names:
        by_lower.setdefault(n.lower(), set()).add(n)
    return by_lower


def rebuild_column_regex(expr: str, by_lower: dict, dc_name: str, notes: list) -> str:
    """Replace a column-name regex with an explicit alternation of real names.

    The design wrote lowercase alternations guarded by an inline (?i). Whether
    IKC's column-name engine honours that flag is undocumented, and 44 names in
    this estate differ only by case between layers — so a flag that is ignored
    would make every class miss the raw layer, which is where three of the four
    person-key columns live. Listing the real casings removes the question.
    """
    inner = expr
    inner = re.sub(r"\(\?i\)", "", inner)
    inner = inner.strip()
    inner = re.sub(r"^\^", "", inner)
    inner = re.sub(r"\$$", "", inner)
    inner = re.sub(r"^\(\?:", "(", inner)
    inner = inner.strip("()")
    wanted = [a.strip() for a in inner.split("|") if a.strip()]

    real, missing = [], []
    for w in wanted:
        if not re.fullmatch(r"[A-Za-z0-9_]+", w):
            notes.append(f"{dc_name}: alternative '{w}' is a pattern, kept verbatim")
            real.append(w)
            continue
        hits = by_lower.get(w.lower())
        if hits:
            real.extend(sorted(hits))
        else:
            missing.append(w)
    if missing:
        notes.append(f"{dc_name}: dropped {len(missing)} name(s) matching no real "
                     f"column: {', '.join(missing)}")
    if not real:
        return ""
    uniq = sorted(set(real))
    return "^(?:" + "|".join(re.escape(n) for n in uniq) + ")$"


def fix_definition(xml_text: str, dc_name: str, by_lower: dict,
                   errors: list, notes: list) -> str:
    """Normalise one DataClass XML: RegexClassifier, real column names, no length filter."""
    if "<RegularExpressionClassifier" in xml_text:
        xml_text = (xml_text.replace("<RegularExpressionClassifier scope=\"value\">",
                                     "<RegexClassifier>")
                            .replace("<RegularExpressionClassifier>", "<RegexClassifier>")
                            .replace("</RegularExpressionClassifier>", "</RegexClassifier>"))
        notes.append(f"{dc_name}: RegularExpressionClassifier -> RegexClassifier")

    # Strip DataLengthFilter wholesale.
    before = xml_text
    xml_text = re.sub(r"<DataLengthFilter[^>]*/>", "", xml_text)
    xml_text = re.sub(r"<DataLengthFilter.*?</DataLengthFilter>", "", xml_text, flags=re.S)
    if xml_text != before:
        notes.append(f"{dc_name}: dropped DataLengthFilter")

    # Rebuild the column-name expression.
    def _col(mo):
        inner = mo.group(1)
        cdata = re.fullmatch(r"\s*<!\[CDATA\[(.*?)\]\]>\s*", inner, flags=re.S)
        expr = cdata.group(1) if cdata else inner
        rebuilt = rebuild_column_regex(expr, by_lower, dc_name, notes)
        if not rebuilt:
            errors.append(f"{dc_name}: column-name regex matches no real column: {expr}")
            rebuilt = expr
        return f"<ColumnNameRegularExpression><![CDATA[{rebuilt}]]></ColumnNameRegularExpression>"

    xml_text = re.sub(r"<ColumnNameRegularExpression>(.*?)</ColumnNameRegularExpression>",
                      _col, xml_text, flags=re.S)

    try:
        ET.fromstring(xml_text)
    except ET.ParseError as exc:
        errors.append(f"{dc_name}: XML no longer parses after rewrite: {exc}")
    return xml_text


def load(name):
    """Read one reviewed design input from governance/design/.

    Deliberately not tolerant of a missing file: these four JSON documents are
    the entire input to the generator, and quietly treating an absent one as
    empty would emit a valid-looking CSV set with a whole artifact type silently
    missing from it.
    """
    path = os.path.join(DESIGN, name)
    if not os.path.isfile(path):
        raise SystemExit(
            f"design input not found: {path}\n"
            f"  The generator reads governance/design/*.json — restore the file "
            f"or check out the branch that carries it."
        )
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


# ── build ───────────────────────────────────────────────────────────────────
def _artifacts_only_in_csvs(files: dict) -> dict:
    """{csv name: how many committed artifacts the generated set would drop}."""
    lost = {}
    for k in ("02_business_terms", "04_data_classes"):
        path = os.path.join(OUT, f"{k}.csv")
        if not os.path.isfile(path):
            continue
        with open(path, newline="", encoding="utf-8") as fh:
            have = {row["Name"] for row in csv.DictReader(fh) if row.get("Name")}
        gone = have - {r[0] for r in files.get(k, [])}
        if gone:
            lost[k] = len(gone)
    return lost


def build(check_only=False, force_overwrite=False):
    """Generate every CSV from the design inputs. Returns (exit code, files).

    Nothing is written unless every reference resolves. That is the point of the
    whole script: IKC accepts a category path or a related-term path that points
    nowhere, imports the artifact, and drops the reference — so a partially
    valid write would publish clean and be inert, which is the failure this
    refuses to produce.
    """
    errors, notes = [], []
    by_lower = column_universe()

    cats_design = load("categories.json")
    terms_design = load("terms.json")
    dcs_design = load("data_classes.json")
    rules_design = load("rules.json")

    files = {}

    # 01 categories + 03 classifications ------------------------------------
    cat_rows = [[ROOT_CATEGORY, "category", "",
                 next((r["Description"] for r in cats_design["rows"]
                       if r["Name"] == ROOT_CATEGORY), "")]]
    for c in CATEGORIES:
        desc = next((r["Description"] for r in cats_design["rows"]
                     if CATEGORY_ALIASES.get(r["Name"], r["Name"]) == c
                     and r["Artifact Type"] == "category"), "")
        cat_rows.append([c, "category", ROOT_CATEGORY, desc])
    files["01_categories"] = cat_rows

    cls_rows, classifications = [], set()
    for r in cats_design["rows"]:
        if r.get("Artifact Type") != "classification":
            continue
        name = r["Name"]
        classifications.add(name)
        cls_rows.append([name, "classification",
                         normalise_category(r.get("Category", ""), errors),
                         r.get("Description", ""), r.get("Parent Classification", "")])
    files["03_classifications"] = cls_rows

    # 02 business terms ------------------------------------------------------
    term_rows, term_paths = [], set()
    for r in terms_design["rows"]:
        if r.get("Artifact Type") != "glossary_term":
            continue
        cat = normalise_category(r.get("Category", ""), errors)
        term_rows.append([r["Name"], "glossary_term", cat, r.get("Description", ""),
                          r.get("Tags", ""), r.get("Abbreviations", "")])
        term_paths.add(f"{cat} >> {r['Name']}")
    files["02_business_terms"] = term_rows
    notes.append(f"terms: dropped custom_Quellfeld (needs a custom property that "
                 f"does not exist on this cluster); source field stays in the description")

    # 04 data classes --------------------------------------------------------
    dc_rows = []
    for r in dcs_design["rows"]:
        if r.get("Artifact Type") != "data_class":
            continue
        name = r["Name"]
        cat = normalise_category(r.get("Category", ""), errors)
        cls = CLASSIFICATION_ALIASES.get(r.get("Classifications", ""),
                                         r.get("Classifications", ""))
        if cls and cls not in classifications:
            errors.append(f"{name}: classification '{cls}' is not created by this build")
        rel = normalise_category(r.get("Related Terms", ""), errors)
        if rel and rel not in term_paths:
            errors.append(f"{name}: Related Terms path does not resolve to a term: {rel}")
        definition = fix_definition(r.get("Definition", ""), name, by_lower, errors, notes)
        dc_rows.append([name, "data_class", cat, r.get("Description", ""),
                        r.get("Tags", ""), cls, rel, "true", definition])
    files["04_data_classes"] = dc_rows

    # 02b term relationships (second pass) -----------------------------------
    # Runs only after the terms above are published: a relationship value is a
    # full '>>' path and resolves against something already live.
    rel_rows, skipped, rel_by_term = [], [], {}
    term_home = {}
    for r in terms_design["rows"]:
        if r.get("Artifact Type") == "glossary_term":
            term_home[r["Name"]] = normalise_category(r.get("Category", ""), errors)

    def resolve(path):
        """Accept a full path or a bare name; return the normalised full path."""
        if ">>" in path:
            p = normalise_category(path.rsplit(">>", 1)[0].strip(), [])
            leaf = path.rsplit(">>", 1)[1].strip()
        else:
            leaf, p = path.strip(), term_home.get(path.strip())
        if not p or leaf not in term_home:
            return None, leaf
        return f"{term_home[leaf]} >> {leaf}", leaf

    for rel in (terms_design.get("relationships") or []):
        kind = rel.get("type", "").split(" (")[0].strip()
        src_path, src = resolve(rel.get("from", ""))
        tgt_path, tgt = resolve(rel.get("to", ""))
        if not src_path or not tgt_path:
            skipped.append(f"{rel.get('from')} --{kind}--> {rel.get('to')} (unresolved)")
            continue
        kind = REL_OVERRIDES.get((src, tgt), kind)
        col = REL_COLUMNS.get(kind)
        if not col:
            skipped.append(f"{src} --{kind}--> {tgt} (no CSV column for this type)")
            continue
        if src == tgt:
            skipped.append(f"{src} --{kind}--> itself")
            continue
        # Multiple values = multiple rows. The rows for one term MUST be emitted
        # as a primary row followed by continuation rows with an empty Name:
        # provision_ikc.py's per-artifact splitter groups on "non-empty column 0
        # plus the following blank-name rows", and merge_option=all replaces all
        # values — so repeating the Name on every row would import each
        # relationship as a separate artifact and each one would wipe the last.
        rel_by_term.setdefault(src, []).append((col, tgt_path))

    for src in sorted(rel_by_term):
        first = True
        for col, tgt_path in rel_by_term[src]:
            row = ([src, "glossary_term", term_home[src], "", "", "", ""] if first
                   else ["", "", "", "", "", "", ""])
            row[HEADERS["02b_term_relationships"].index(col)] = tgt_path
            rel_rows.append(row)
            first = False
    files["02b_term_relationships"] = rel_rows
    if skipped:
        notes.append(f"relationships: skipped {len(skipped)} "
                     f"({'; '.join(skipped[:3])}{' ...' if len(skipped) > 3 else ''})")

    # 06 rules ---------------------------------------------------------------
    rule_rows, dprs = [], []
    for r in rules_design["rows"]:
        t = r.get("Artifact Type")
        if t == "rule":
            rule_rows.append([r["Name"], "rule",
                              normalise_category(r.get("Category", ""), errors),
                              r.get("Description", "")])
        elif t == "data_protection_rule":
            dprs.append(r)
    files["06_rules"] = rule_rows

    # ── report ─────────────────────────────────────────────────────────────
    progress.detail(SRC, "generated artifact set")
    for k in ["01_categories", "03_classifications", "02_business_terms",
              "02b_term_relationships", "04_data_classes", "06_rules"]:
        progress.detail(SRC, f"   {k:22s} {len(files[k]):3d} rows")
    if dprs:
        progress.detail(SRC, f"   data protection rules  {len(dprs):3d}  (held back "
                             f"— the accepted POST /v3/enforcement/rules body is "
                             f"not attested on this cluster)", "SKIP")
    if notes:
        progress.detail(SRC, f"normalisations applied ({len(notes)}):")
        for n in notes[:24]:
            progress.detail(SRC, f"   - {n}")
        if len(notes) > 24:
            progress.detail(SRC, f"   ... {len(notes)-24} more")
    if errors:
        progress.detail(SRC, f"{len(errors)} error(s) — nothing written:", "FAIL")
        for e in errors:
            progress.detail(SRC, f"   ! {e}", "FAIL")
        return 1, files
    if check_only:
        progress.detail(SRC, "--check: validation passed, nothing written", "OK")
        return 0, files

    if not force_overwrite:
        lost = _artifacts_only_in_csvs(files)
        if lost:
            progress.detail(SRC, "refusing to write: the design inputs would DROP "
                                 + ", ".join(f"{n} {k}" for k, n in lost.items())
                                 + " that exist only in governance/ikc/*.csv. The CSVs are the "
                                   "source of truth (see this file's docstring); pass "
                                   "--force-overwrite only to deliberately reset them.", "FAIL")
            return 1, files

    os.makedirs(OUT, exist_ok=True)
    total = len(files)
    for index, (k, rows) in enumerate(sorted(files.items()), start=1):
        with progress.step(SRC, f"{k}.csv", index=index, total=total,
                           history_step="artifacts/csv"):
            path = os.path.join(OUT, f"{k}.csv")
            with open(path, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh, quoting=csv.QUOTE_MINIMAL)
                w.writerow(HEADERS[k])
                w.writerows(rows)
            progress.detail(SRC, f"wrote {os.path.relpath(path, REPO)} "
                                 f"({len(rows)} rows)", "OK")
    return 0, files


def main(argv=None):
    """Regenerate governance/ikc/*.csv, or validate the inputs without writing.

    Exit 1 means at least one reference did not resolve and nothing was written.
    That is a hard gate on purpose — see :func:`build`.
    """
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true",
                    help="Validate and report without writing any file.")
    ap.add_argument("--force-overwrite", action="store_true",
                    help="Write even if that drops artifacts that exist only in the CSVs.")
    args = ap.parse_args(argv)
    progress.banner("Build IKC governance CSVs", [
        ("Design", os.path.relpath(DESIGN, REPO)),
        ("Output", os.path.relpath(OUT, REPO)),
        ("Mode", "check only" if args.check else "write"),
    ])
    rc, files = build(check_only=args.check, force_overwrite=args.force_overwrite)
    progress.summary(SRC, [
        ("Artifact sets", len(files)),
        ("Rows", sum(len(rows) for rows in files.values())),
        ("Result", "validated" if args.check else ("written" if rc == 0 else "failed")),
    ], ok=rc == 0)
    return rc


if __name__ == "__main__":
    sys.exit(main())
