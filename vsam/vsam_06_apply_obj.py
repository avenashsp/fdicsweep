#!/usr/bin/env python3
"""
=============================================================================
vsam/vsam_06_apply_obj.py - Step 06: Apply Primary Keys (apply-obj)
=============================================================================
Creates the primary keys of the VSAM tables. Optional: skip this step and every table stays keyless (Step 07 then
truncates and reloads each table on every run). Run it later, for the tables you choose, to key them.

Which keys: only the planned ones from Step 04 (outputs/vsam/gen_ddl/pk_plan.csv / all_pk.sql): the override sheet
(korg_overrides) key if the table has one, else the copybook KEY group. Nothing is guessed. A table with no key in either
stays keyless.

  --tables a,b     only these tables           (table or schema.table)
  --exclude x,y    leave these tables keyless  (applied after --tables)
  --schema s       only tables in this schema
  --dry-run        check and list what would happen, create nothing

A key cannot be created when the table already holds duplicate keys or NULLs in a key column: that table stays keyless, the
reason is logged (how many NULL rows / duplicate keys) and the other tables continue. Re-running is safe: a table that has
the planned key is left alone, a table with a different key is reported, never changed.

Once a table has its key, Step 07 loads only valid rows into it and upserts (NULL / blank key rows are rejected, of a repeated
key the last row loads).

Generates:
  - reports/vsam/<db>_vsam_06_apply_obj_report_<ts>.xlsx
=============================================================================
"""
import argparse
import re
import sys
from pathlib import Path

import pandas as pd

from sweep_common import (
    VSAM_GEN_DDL_DIR, VSAM_REPORTS_DIR, generate_excel_report, get_db_name, get_logger, get_timestamp, lit, log_summary, q, run_psql,
)
from vsam.common_config import reject_removed_force_pk

logger = get_logger("vsam_06_apply_obj", "vsam_06_apply_obj")

PK_RE = re.compile(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"\s+ADD CONSTRAINT\s+"[^"]+"\s+PRIMARY KEY\s*\(([^)]*)\)')


def load_plan():
    """[{schema, table, cols}] - the keys Step 04 planned (pk_plan.csv, else all_pk.sql)."""
    plan_csv = VSAM_GEN_DDL_DIR / "pk_plan.csv"
    rows = []
    if plan_csv.exists():
        df = pd.read_csv(plan_csv, dtype=str).fillna("")
        rows = [{"schema": r["schema"], "table": r["table"], "cols": [c.strip() for c in r["key_columns"].split(",") if c.strip()]}
                for r in df.to_dict(orient="records") if r["key_columns"].strip()]
    elif (VSAM_GEN_DDL_DIR / "all_pk.sql").exists():
        for m in PK_RE.finditer((VSAM_GEN_DDL_DIR / "all_pk.sql").read_text(encoding="utf-8")):
            rows.append({"schema": m.group(1), "table": m.group(2), "cols": [c.strip().strip('"') for c in m.group(3).split(",")]})
    else:
        raise FileNotFoundError(f"Key plan not found in {VSAM_GEN_DDL_DIR}: run 'sweep.py vsam gen-ddl' (Step 04) first.")
    seen, out = set(), []
    for r in rows:
        if (r["schema"], r["table"]) not in seen:
            seen.add((r["schema"], r["table"]))
            out.append(r)
    return out


def parse_names(raw):
    return [n.strip().lower() for n in re.split(r"[,;\s]+", raw or "") if n.strip()]


def matches(entry, names):
    """True when a name of --tables / --exclude is this entry's table or schema.table."""
    return any(n == entry["table"].lower() or n == f"{entry['schema']}.{entry['table']}".lower() for n in names)


def scalar(sql):
    return (run_psql(sql, tuples_only=True, unaligned=True) or "").strip()


def table_state(schema, table):
    """(exists, columns of the table, columns of its primary key)"""
    reg = lit(f"{q(schema)}.{q(table)}")
    if scalar(f"SELECT to_regclass({reg}) IS NOT NULL") != "t":
        return False, set(), []
    cols = {c for c in scalar(
        f"SELECT coalesce(string_agg(column_name, ',' ORDER BY ordinal_position), '') FROM information_schema.columns "
        f"WHERE table_schema = {lit(schema)} AND table_name = {lit(table)}").split(",") if c}
    pk = [c for c in scalar(
        f"SELECT coalesce(string_agg(a.attname, ',' ORDER BY array_position(i.indkey::int2[], a.attnum)), '') FROM pg_index i "
        f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        f"WHERE i.indrelid = to_regclass({reg}) AND i.indisprimary").split(",") if c]
    return True, cols, pk


def diagnose(schema, table, key):
    """Why the key cannot be created: NULL key rows and duplicate keys in the table (best effort)."""
    parts = []
    try:
        cols = ", ".join(q(c) for c in key)
        null_rows = scalar(f"SELECT count(*) FROM {q(schema)}.{q(table)} WHERE " + " OR ".join(f"{q(c)} IS NULL" for c in key))
        dup = scalar(f"SELECT count(*) || ' / ' || coalesce(sum(n), 0) FROM (SELECT count(*) AS n FROM {q(schema)}.{q(table)} "
                     f"WHERE " + " AND ".join(f"{q(c)} IS NOT NULL" for c in key) + f" GROUP BY {cols} HAVING count(*) > 1) d")
        parts.append(f"{null_rows} row(s) with a NULL key column")
        parts.append(f"{dup.split(' / ')[0]} duplicated key value(s) in {dup.split(' / ')[1]} row(s)")
    except RuntimeError as exc:
        parts.append(f"(diagnosis failed: {str(exc).splitlines()[-1][:120]})")
    return "; ".join(parts)


def main():
    parser = argparse.ArgumentParser(description="Step 06: Create the primary keys of the VSAM tables (optional; skip it to keep every table keyless).")
    parser.add_argument("--tables", help="Comma-separated tables to key (table or schema.table); default: every table that has a planned key")
    parser.add_argument("--exclude", help="Comma-separated tables to leave keyless (table or schema.table); applied after --tables")
    parser.add_argument("--schema", help="Only tables of this schema")
    parser.add_argument("--dry-run", action="store_true", help="Check and list what would be applied; create nothing")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    args = parser.parse_args()
    reject_removed_force_pk()

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 06: APPLY PRIMARY KEYS (apply-obj)")
    logger.info("Keys applied: only the planned ones - override sheet key, else copybook key. A table that cannot take its key "
                "(duplicates / NULLs) stays keyless.")
    logger.info("=" * 75)

    try:
        plan = load_plan()
    except FileNotFoundError as exc:
        logger.error(str(exc))
        return False
    only, skip = parse_names(args.tables), parse_names(args.exclude)
    known = {e["table"].lower() for e in plan} | {f"{e['schema']}.{e['table']}".lower() for e in plan}
    for n in only + skip:
        if n not in known:
            logger.warning(f"'{n}' is not in the key plan (no key in the override sheet / copybook, or not a VSAM table): ignored")

    rows, selected = [], []
    n_not_selected = 0
    for e in plan:
        if args.schema and e["schema"].lower() != args.schema.lower():
            n_not_selected += 1
        elif only and not matches(e, only):
            n_not_selected += 1
        elif skip and matches(e, skip):
            rows.append({"schema": e["schema"], "table": e["table"], "key": ", ".join(e["cols"]), "status": "EXCLUDED", "detail": "--exclude"})
        else:
            selected.append(e)
    logger.info(f"Key plan: {len(plan)} table(s); selected {len(selected)}, excluded {sum(1 for r in rows if r['status'] == 'EXCLUDED')}, "
                f"not selected {n_not_selected}.")

    applied = present = 0
    failed = {"duplicates / NULLs in the data": 0, "key column not in the table": 0, "different key already in place": 0, "table missing": 0}
    would = 0
    for e in selected:
        schema, table, key = e["schema"], e["table"], e["cols"]
        base = {"schema": schema, "table": table, "key": ", ".join(key)}
        try:
            exists, cols, pk = table_state(schema, table)
        except RuntimeError as exc:
            exists, cols, pk = False, set(), []
            logger.error(f"{schema}.{table}: cannot read the catalog: {str(exc).splitlines()[-1][:200]}")
        if not exists:
            failed["table missing"] += 1
            rows.append({**base, "status": "FAILED", "detail": "table does not exist (run Steps 04-05)"})
            logger.error(f"{schema}.{table}: table does not exist (run Steps 04-05)")
            continue
        if pk:
            if {c.lower() for c in pk} == {c.lower() for c in key}:
                present += 1
                rows.append({**base, "status": "ALREADY_IN_PLACE", "detail": ""})
            else:
                failed["different key already in place"] += 1
                rows.append({**base, "status": "FAILED", "detail": f"the table has a different key ({', '.join(pk)}); not changed"})
                logger.error(f"{schema}.{table}: has the key ({', '.join(pk)}), planned is ({', '.join(key)}): not changed")
            continue
        gone = [c for c in key if c.lower() not in {x.lower() for x in cols}]
        if gone:
            failed["key column not in the table"] += 1
            rows.append({**base, "status": "FAILED", "detail": f"key column(s) not in the table: {', '.join(gone)}"})
            logger.error(f"{schema}.{table}: key column(s) not in the table: {', '.join(gone)} (fix the override sheet / column map, re-run Steps 04-05)")
            continue
        if args.dry_run:
            would += 1
            rows.append({**base, "status": "WOULD_APPLY", "detail": "dry run"})
            logger.info(f"[dry-run] {schema}.{table}: would create the key ({', '.join(key)})")
            continue
        stmt = (f"ALTER TABLE {q(schema)}.{q(table)} ADD CONSTRAINT {q('pk_' + table)} PRIMARY KEY ({', '.join(q(c) for c in key)});")
        try:
            run_psql(stmt)
            applied += 1
            rows.append({**base, "status": "APPLIED", "detail": ""})
            logger.info(f"[+] {schema}.{table}: primary key ({', '.join(key)}) created")
        except RuntimeError as exc:
            why = diagnose(schema, table, key)
            failed["duplicates / NULLs in the data"] += 1
            rows.append({**base, "status": "FAILED", "detail": f"{why} | {str(exc).splitlines()[-1][:200]}"})
            logger.error(f"{schema}.{table}: primary key ({', '.join(key)}) NOT created - the table stays keyless: {why}")

    ts = get_timestamp()
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_06_apply_obj_report_{ts}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {"PrimaryKeys": rows or [{"info": "No key planned"}]})
    logger.info(f"Excel Report: {report_file}")

    n_failed = sum(failed.values())
    n_excluded = sum(1 for r in rows if r["status"] == "EXCLUDED")
    log_summary(logger, Path(__file__).name, [
        "STEP 6:",
        ("tables with a planned key", len(plan)),
        ("  - selected", len(selected)),
        ("  - excluded (--exclude)", n_excluded),
        ("  - not selected (--tables / --schema)", n_not_selected),
        ("keys created", applied),
        ("keys already in place", present),
        *([("keys that would be created (dry run)", would)] if args.dry_run else []),
        ("keys failed (table stays keyless)", n_failed),
        *[(f"  - {k}", v) for k, v in failed.items()],
        ("tables left keyless by choice (excluded / not selected)", n_excluded + n_not_selected),
    ])
    return n_failed == 0


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
