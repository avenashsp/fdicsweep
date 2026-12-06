#!/usr/bin/env python3
"""
=============================================================================
vsam/vsam_04_generate_ddl.py - Step 04: PostgreSQL DDL Generation
=============================================================================
Generates valid PostgreSQL DDL for all VSAM target tables using:
  - Column metadata from Step 01 (copybook_extracts.csv) or Step 03 profile
  - Table/schema mapping from Step 02 (load_matrix.csv)
  - Profile (including schema_col & key columns) from Step 03 (type_gate.json)

Every source company alike (no company is special):
  - Column types come from the copybook (standard COBOL -> PostgreSQL mapping). PIC X(n) and unsigned
    PIC 9(n) are varchar(n) (leading zeros kept); the data only widens them to the longest value. No dates / timestamps. Without a copybook every column is text (nothing is inferred).
  - Keys come from korg_overrides (first) or the copybook KEY group only; nothing is auto-detected - and they are applied ONLY
    with --force-pk. Without it no table gets a primary key (every run truncates the table and loads it again).

Generates inside outputs/vsam/gen_ddl/:
  - outputs/vsam/gen_ddl/<schema>.sql      (CREATE SCHEMA + CREATE TABLE)
  - outputs/vsam/gen_ddl/all_tables.sql    (all tables combined)
  - outputs/vsam/gen_ddl/<schema>_pk.sql  (ALTER TABLE ADD PRIMARY KEY)
  - outputs/vsam/gen_ddl/all_pk.sql       (all pk constraints combined)
  - reports/vsam/<db>_vsam_04_generate_ddl_report_<ts>.xlsx
=============================================================================
"""
import sys
import re
import json
import shutil
import argparse
from pathlib import Path
import pandas as pd

from sweep_common import (
    log_summary,
    VSAM_OUTPUTS_DIR,
    VSAM_GEN_DDL_DIR,
    VSAM_REPORTS_DIR,
    get_logger,
    get_timestamp,
    get_db_name,
    generate_excel_report,
    run_psql,
    q,
    norm_col,
)
from vsam.common_colmap import effective_columns_meta
from vsam.common_config import force_pk_enabled
from vsam.vsam_common import get_all_active_schemas, get_korg_override_pkey, load_csv_safe, load_master_copybook_info, OUT

logger = get_logger("vsam_04_generate_ddl", "vsam_04_generate_ddl")

AUDIT_COLS = [
    '  "createddate" timestamp without time zone DEFAULT CURRENT_TIMESTAMP',
    '  "createdby" character varying(40) DEFAULT CURRENT_USER',
    '  "modifieddate" timestamp without time zone DEFAULT CURRENT_TIMESTAMP',
    '  "modifiedby" character varying(40) DEFAULT CURRENT_USER',
    '  "createddate_m" timestamp without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP',
    '  "createdby_m" character varying(40) NOT NULL DEFAULT CURRENT_USER',
]

CTL_DDL = """CREATE SCHEMA IF NOT EXISTS sweep_ctl;
CREATE TABLE IF NOT EXISTS sweep_ctl.load_log (
    uri             text PRIMARY KEY,
    target_schema   text NOT NULL,
    target_table    text NOT NULL,
    size_bytes      bigint DEFAULT 0,
    loaded_rows     bigint DEFAULT 0,
    seconds         numeric DEFAULT 0,
    file_format     text DEFAULT 'csv',
    worker_id       int DEFAULT 1,
    status          text DEFAULT 'SUCCESS',
    message         text,
    loaded_at       timestamptz DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_sweep_vsam_target ON sweep_ctl.load_log (target_schema, target_table);
ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_last_modified text;
ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_etag          text;
ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_size          bigint;
"""


AUDIT_COL_NAMES = {
    "createddate", "createdby", "modifieddate", "modifiedby",
    "createddate_m", "createdby_m"
}


def build_table_ddl(schema, table, columns, key_cols):
    """
    Returns (pre_load_sql, post_load_sql) tuple.
    pre_load: CREATE TABLE without PK constraint.
    post_load: ALTER TABLE ADD CONSTRAINT pk.
    Deduplicates column names (case-insensitive) — first occurrence wins.
    Skips data columns whose names clash with reserved audit column names.
    """
    col_lines = []
    seen_cols = set()  # normalised names already emitted
    for c in columns:
        if c.get("is_filler") == "YES":
            continue
        col_name_raw = norm_col(c.get("col_name", ""))
        if not col_name_raw:
            continue
        if col_name_raw in seen_cols:
            logger.warning(
                "Duplicate column '%s' in %s.%s — keeping first occurrence, skipping duplicate.",
                col_name_raw, schema, table
            )
            continue
        # Reserve audit column names for the audit block below
        if col_name_raw in AUDIT_COL_NAMES:
            logger.warning(
                "Data column '%s' in %s.%s clashes with audit column name — skipping data column.",
                col_name_raw, schema, table
            )
            continue
        seen_cols.add(col_name_raw)
        col_type = c.get("sql_type") or "text"
        col_lines.append(f"  {q(col_name_raw)} {col_type}")

    col_lines.extend(AUDIT_COLS)

    pre_sql = (
        f"CREATE TABLE IF NOT EXISTS {q(schema)}.{q(table)} (\n"
        + ",\n".join(col_lines)
        + "\n);"
    )

    post_sql = ""
    if key_cols:
        pk_name = q(f"pk_{table}")
        pk_def = ", ".join(q(k) for k in key_cols)
        post_sql = (
            f"ALTER TABLE {q(schema)}.{q(table)}\n"
            f"  ADD CONSTRAINT {pk_name} PRIMARY KEY ({pk_def});"
        )

    return pre_sql, post_sql


def main():
    parser = argparse.ArgumentParser(description="Step 04: Generate PostgreSQL DDL for VSAM tables.")
    parser.add_argument("--execute", action="store_true", help="Apply pre-load DDL to PostgreSQL immediately")
    parser.add_argument("--company", help="Comma-separated company filter")
    parser.add_argument("--force-pk", action="store_true",
                        help="Generate a primary key for every table that has one (korg_overrides entry, else copybook key). "
                             "Default: no keys. Env VSAM_FORCE_PK=1")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    args = parser.parse_args()
    force_pk = force_pk_enabled(args.force_pk)

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 04: TARGET DDL GENERATION")
    logger.info("Primary keys: " + ("--force-pk (korg_overrides key, else copybook key)" if force_pk
                                    else "OFF - no table gets a key (every run truncates and reloads); use --force-pk to apply keys"))
    logger.info("=" * 75)

    # Load Step 02 load matrix
    lm_file = OUT / "vsam_02_load_matrix.csv" if (OUT / "vsam_02_load_matrix.csv").exists() else OUT / "load_matrix.csv"
    lm = load_csv_safe(lm_file)
    if args.company:
        cos = [c.strip().upper() for c in args.company.split(",")]
        lm = lm[lm["source_company"].isin(cos)]

    # Load Step 01 copybook extracts
    cb_csv = OUT / "vsam_01_copybook_extracts.csv"
    cb_meta = {}  # copybook_name_upper -> [field_dict]
    if cb_csv.exists():
        cb_df = pd.read_csv(cb_csv, dtype=str).fillna("")
        for cb_name, grp in cb_df.groupby("copybook_file"):
            cb_key = cb_name.upper().split(".")[0]
            cb_meta[cb_key] = grp.to_dict(orient="records")

    # Load Step 03 profile (for schema_col and pk_valid info)
    tg_file = OUT / "vsam_03_type_gate.json"
    tg_prof = {}
    if tg_file.exists():
        tg_prof = json.loads(tg_file.read_text(encoding="utf-8"))

    # Prepare output directories
    VSAM_GEN_DDL_DIR.mkdir(parents=True, exist_ok=True)

    # Clean old SQL files in gen_ddl
    for old in VSAM_GEN_DDL_DIR.glob("*.sql"):
        try:
            old.unlink()
        except OSError as exc:
            logger.debug(f"Could not remove old DDL file {old}: {exc}")

    # Remove obsolete pre_load and post_load directories if they exist
    for obsolete_dir in [VSAM_OUTPUTS_DIR / "pre_load", VSAM_OUTPUTS_DIR / "post_load"]:
        if obsolete_dir.exists():
            try:
                shutil.rmtree(obsolete_dir)
                logger.info(f"Removed legacy directory: {obsolete_dir}")
            except OSError as e:
                logger.debug(f"Could not remove {obsolete_dir}: {e}")

    src_col = "source_filename" if "source_filename" in lm.columns else "source_file"
    targets = lm.drop_duplicates(["target_schema", "target_table"])
    per_schema_pre = {}   # schema -> [pre_sql, ...]
    per_schema_post = {}  # schema -> [post_sql, ...]
    report = []
    pk_errors = []        # --force-pk: a key column that is not a column of its table

    for r in targets.itertuples():
        schema = r.target_schema
        table = r.target_table

        # Find the source company and source file for this target
        src_rows = lm[(lm["target_schema"] == schema) & (lm["target_table"] == table)]
        if src_rows.empty:
            report.append({
                "schema": schema, "table": table, "status": "SKIPPED",
                "columns_count": 0, "pk_cols": "", "schema_col": "", "detail": "No source rows in load matrix"
            })
            continue

        # Get copybook name
        cb_name_raw = src_rows["copybook_map"].iloc[0] if "copybook_map" in src_rows.columns else ""
        cb_key = cb_name_raw.upper().split(".")[0] if cb_name_raw else ""
        columns_meta = cb_meta.get(cb_key, [])

        # Get key columns from load matrix
        key_cols_raw = src_rows["key_columns"].iloc[0] if "key_columns" in src_rows.columns else ""
        key_cols = [norm_col(c.strip()) for c in re.split(r"[,;+]", key_cols_raw) if c.strip()] if key_cols_raw else []

        # Get schema_col and dynamic type_overrides from Step 03 profile
        co = src_rows["source_company"].iloc[0]
        src = src_rows[src_col].iloc[0]
        tg = tg_prof.get(f"{co}|{src}", {})
        schema_col = tg.get("schema_col")
        type_overrides = tg.get("type_overrides", {})

        cb_display = cb_name_raw if (cb_name_raw and cb_name_raw.upper() != "NO_COPYBOOK") else "NO_COPYBOOK"
        sc_display = schema_col if (schema_col and schema_col.upper() != "NO_KORG") else "NO_KORG"

        # Keys exist only with --force-pk. The load matrix holds the Step 02 key (korg_overrides first, else copybook); fall
        # back to the Step 03 profile or the override sheet if it was blank.
        if not force_pk:
            key_cols = []
        else:
            if not key_cols and tg.get("pk_cols"):
                key_cols = [norm_col(c) for c in tg["pk_cols"] if c]
            if not key_cols:
                first_fn = src_rows["s3_filename"].iloc[0] if "s3_filename" in src_rows.columns else ""
                key_cols = get_korg_override_pkey(co, src, first_fn)

        if columns_meta:
            # Step 02 column map: columns named per --tbl-col, datatype from the mapped copybook column.
            # Sources that share this table contribute their columns too (union, first occurrence wins).
            merged, seen = [], set()
            src_pairs = src_rows[["source_company", src_col]].drop_duplicates().itertuples(index=False)
            for co_i, src_i in src_pairs:
                for c in effective_columns_meta(co_i, src_i, cb_meta.get(cb_key, [])):
                    if c["col_name"] not in seen:
                        seen.add(c["col_name"])
                        merged.append(c)
            columns_meta = merged
        elif not columns_meta:
            # When copybook is missing: text columns taken from the file headers in Step 03
            columns_meta = tg.get("columns", [])

        if not columns_meta:
            report.append({
                "schema": schema, "table": table, "status": "NO_COLUMNS",
                "columns_count": 0, "pk_cols": ", ".join(key_cols),
                "copybook": cb_display,
                "schema_col": sc_display,
                "detail": f"No copybook metadata or file header columns found for '{cb_display}'"
            })
            continue

        # Apply dynamic type overrides (regex date types DATE / VARCHAR(10) & widened varchars)
        effective_cols = []
        for c in columns_meta:
            c_eff = dict(c)
            cn = c_eff.get("col_name", "")
            if cn in type_overrides:
                c_eff["sql_type"] = type_overrides[cn]
            effective_cols.append(c_eff)

        table_cols = {norm_col(c.get("col_name", "")) for c in effective_cols if c.get("is_filler") != "YES"}
        missing_pk = [k for k in key_cols if k not in table_cols]
        if missing_pk:
            pk_errors.append(f"{schema}.{table}")
            logger.error(f"[{table}] primary key column(s) {', '.join(missing_pk)} are not columns of the table: the key cannot be created "
                         f"(fix the override sheet / column map, then re-run Steps 04-05)")
        pre_sql, post_sql = build_table_ddl(schema, table, effective_cols, [] if missing_pk else key_cols)
        per_schema_pre.setdefault(schema, []).append(pre_sql)
        if post_sql:
            per_schema_post.setdefault(schema, []).append(post_sql)

        # Provision table across ALL active schemas and 'bcs' fallback schema
        # (Ensures cross-company active schema records e.g. 110 in FDIC file have destination table ready)
        for act_s in get_all_active_schemas():
            act_tables = per_schema_pre.setdefault(act_s, [])
            act_pre_sql, act_post_sql = build_table_ddl(act_s, table, effective_cols, [] if missing_pk else key_cols)
            if act_pre_sql not in act_tables:
                act_tables.append(act_pre_sql)
                if act_post_sql:
                    per_schema_post.setdefault(act_s, []).append(act_post_sql)

        data_cols = [c for c in effective_cols if c.get("is_filler") != "YES"]
        pk_desc = f"pk={','.join(key_cols)}" if key_cols else "NO_PK"
        status_desc = ("PK_ERROR" if missing_pk else "DDL_OK") if key_cols else "DDL_OK (NO_PK)"
        report.append({
            "schema": schema, "table": table, "status": status_desc,
            "columns_count": len(data_cols),
            "pk_cols": ", ".join(key_cols) if key_cols else "NONE",
            "copybook": cb_display,
            "schema_col": sc_display,
            "detail": f"{pk_desc} | korg={sc_display} | copybook={cb_display}"
        })

    # Every table of the mapping workbook must exist in EVERY active schema (the korg value of any row can route it
    # there), also when no S3 file of that table has been found yet. Such a table is built from its copybook.
    done_tables = {str(t).lower() for t in targets["target_table"]}
    active_schemas = get_all_active_schemas()
    seen_items = set()
    for item in load_master_copybook_info().values():
        if id(item) in seen_items:
            continue
        seen_items.add(id(item))
        table = str(item.get("table") or "").lower()
        only_schema = None
        if "." in table:                                  # 'schema.table' in the sheet: that schema only
            only_schema, table = table.split(".", 1)
        if not table or table in done_tables:
            continue
        done_tables.add(table)
        cb_key = (item.get("copybook") or "").upper().split(".")[0]
        fields = [f for f in cb_meta.get(cb_key, []) if f.get("is_filler") != "YES"]
        if not fields:
            logger.warning(f"[{table}] in the mapping but no copybook columns found ('{item.get('copybook_display')}'): no table generated")
            report.append({"schema": only_schema or "ALL", "table": table, "status": "SKIPPED", "columns_count": 0, "pk_cols": "",
                           "schema_col": "", "detail": f"No copybook columns for {item.get('copybook_display')}"})
            continue
        cols = [{"col_name": f["col_name"], "field_name": f.get("field_name", ""), "sql_type": f["sql_type"], "is_filler": "NO"} for f in fields]
        if force_pk:                 # the override sheet wins over the copybook key
            key_cols = get_korg_override_pkey("", item.get("filename", ""), "") or [f["col_name"] for f in fields if f.get("is_key") == "YES"]
        else:
            key_cols = []
        if key_cols and not all(k in {c["col_name"] for c in cols} for k in key_cols):
            pk_errors.append(f"{only_schema or 'ALL'}.{table}")
            logger.error(f"[{table}] key column(s) {', '.join(key_cols)} are not copybook columns: the key cannot be created, table generated without it")
            key_cols = []
        schemas_for = [only_schema] if only_schema else active_schemas
        for sch in schemas_for:
            pre_sql, post_sql = build_table_ddl(sch, table, cols, key_cols)
            per_schema_pre.setdefault(sch, []).append(pre_sql)
            if post_sql:
                per_schema_post.setdefault(sch, []).append(post_sql)
        logger.warning(f"[{table}] no S3 file mapped: generated from copybook {item.get('copybook_display')} "
                       f"(copybook column names) in {len(schemas_for)} schema(s). If a file arrives with different headers, "
                       f"drop the table and re-run Steps 04-05.")
        report.append({"schema": "ALL" if not only_schema else only_schema, "table": table,
                       "status": "DDL_OK (FROM_COPYBOOK)" if key_cols else "DDL_OK (FROM_COPYBOOK, NO_PK)",
                       "columns_count": len(cols), "pk_cols": ", ".join(key_cols) if key_cols else "NONE",
                       "copybook": item.get("copybook_display"), "schema_col": item.get("korg_display", "NO_KORG"),
                       "detail": f"{len(schemas_for)} schemas | no S3 file mapped | copybook={item.get('copybook_display')}"})

    # Write per-schema table SQL files inside gen_ddl
    all_pre_sql = [CTL_DDL]
    for s, stmts in sorted(per_schema_pre.items()):
        body = f"CREATE SCHEMA IF NOT EXISTS {q(s)};\n\n" + "\n\n".join(stmts) + "\n"
        (VSAM_GEN_DDL_DIR / f"{s}.sql").write_text(body, encoding="utf-8")
        all_pre_sql.append(body)

    all_pre_file = VSAM_GEN_DDL_DIR / "all_tables.sql"
    all_pre_file.write_text("\n".join(all_pre_sql), encoding="utf-8")
    (VSAM_GEN_DDL_DIR / "vsam_04_all.sql").write_text("\n".join(all_pre_sql), encoding="utf-8")

    # Write per-schema PK SQL files inside gen_ddl
    all_post_sql = []
    for s, stmts in sorted(per_schema_post.items()):
        body = "\n\n".join(stmts) + "\n"
        (VSAM_GEN_DDL_DIR / f"{s}_pk.sql").write_text(body, encoding="utf-8")
        all_post_sql.append(body)

    all_post_file = VSAM_GEN_DDL_DIR / "all_pk.sql"
    if all_post_sql:
        all_post_file.write_text("\n".join(all_post_sql), encoding="utf-8")
        (VSAM_GEN_DDL_DIR / "vsam_04_all_pk.sql").write_text("\n".join(all_post_sql), encoding="utf-8")
    else:
        empty_note = ("-- No primary keys: " + ("no table has a key in the override sheet / copybook.\n" if force_pk else
                      "run without --force-pk (every run truncates the table and loads it again).\n"))
        all_post_file.write_text(empty_note, encoding="utf-8")
        (VSAM_GEN_DDL_DIR / "vsam_04_all_pk.sql").write_text(empty_note, encoding="utf-8")

    ts = get_timestamp()
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_04_generate_ddl_report_{ts}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {
        "DDL_Summary": report,
        "GeneratedSchemas": [
            {"schema": s, "table_count": len(t), "has_pk": s in per_schema_post}
            for s, t in per_schema_pre.items()
        ]
    })

    logger.info(f"DDL generated: {len(per_schema_pre)} schemas, {sum(len(v) for v in per_schema_pre.values())} tables.")
    logger.info(f"Tables DDL file : {all_pre_file}")
    logger.info(f"PK DDL file     : {all_post_file}")
    logger.info(f"Excel Report    : {report_file}")

    if args.execute:
        logger.info("Executing pre-load DDL in PostgreSQL...")
        run_psql(all_pre_file, is_file=True)
        logger.info("[+] Pre-load DDL executed successfully.")
    else:
        logger.info("Dry run complete. Use --execute or 'sweep.py vsam apply-ddl' to provision tables.")

    # distinct (schema, table) pairs - a table that several sources feed is counted once
    gen_tables = {m for v in per_schema_pre.values() for st in v for m in re.findall(r'CREATE TABLE IF NOT EXISTS "([^"]+)"\."([^"]+)"', st)}
    gen_pks = {m for v in per_schema_post.values() for st in v for m in re.findall(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"', st)}
    log_summary(logger, Path(__file__).name, [
        "STEP 4:",
        ("primary keys", "--force-pk" if force_pk else "OFF (keyless run)"),
        ("schemas generated", len({sch for sch, _ in gen_tables})),
        ("tables generated", len(gen_tables)),
        ("  - with pk (upsert on load)", len(gen_pks)),
        ("  - without pk (truncate + reload on every run)", len(gen_tables) - len(gen_pks)),
        ("pk generated", len(gen_pks)),
        ("pk errors (key column not in the table)", len(set(pk_errors))),
    ])
    return True        # a missing key column is reported above and fails that file in Step 06; it does not block every other table


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
