#!/usr/bin/env python3
"""
=============================================================================
vsam/vsam_05_apply_ddl.py - Step 05: Apply the Target DDL (Tables and Primary Keys)
=============================================================================
Applies the control schema (sweep_ctl, sweep_meta, sweep_stage) and executes the
target DDL from Step 04: the CREATE TABLE statements and then the primary keys
(all_pk.sql, from korg_overrides / the copybook KEY group) - ONLY with --force-pk; without it
no table gets a key (every run truncates the table and loads it again). Tables are empty on
Day-1, so the keys always apply; on a table that already holds rows a key that
cannot be applied (duplicates) is an ERROR (exit code 1). Step 06 only loads data.

Generates:
  - reports/vsam/<db>_vsam_05_apply_ddl_report_<ts>.xlsx
=============================================================================
"""
import re
import sys
import argparse
from pathlib import Path

from vsam.common_config import force_pk_enabled
from sweep_common import (
    log_summary,
    VSAM_OUTPUTS_DIR, VSAM_GEN_DDL_DIR, VSAM_PRE_LOAD_DIR, VSAM_REPORTS_DIR, SWEEP_META_SQL,
    get_logger, get_timestamp, get_db_name, generate_excel_report, run_psql, query_db_rows, lit, q
)

logger = get_logger("vsam_05_apply_ddl", "vsam_05_apply_ddl")


def main():
    parser = argparse.ArgumentParser(description="Step 05: Apply the target DDL (tables and primary keys) to PostgreSQL.")
    parser.add_argument("--skip-meta", action="store_true", help="Skip re-deploying sweep_meta.sql control schema")
    parser.add_argument("--force-pk", action="store_true",
                        help="Apply the primary keys of Step 04 (all_pk.sql). Default: none is applied. Env VSAM_FORCE_PK=1")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    args = parser.parse_args()
    force_pk = force_pk_enabled(args.force_pk)

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 05: TARGET DDL DEPLOYMENT (TABLES AND PRIMARY KEYS)")
    logger.info("=" * 75)

    # 1. Apply Control & Metadata Schema
    if not args.skip_meta:
        if SWEEP_META_SQL.exists():
            logger.info(f"Deploying control schema: {SWEEP_META_SQL}...")
            run_psql(SWEEP_META_SQL, is_file=True)
            logger.info("[+] sweep_ctl & sweep_meta deployed.")

    # 2. Apply the table DDL
    ddl_file = (
        VSAM_GEN_DDL_DIR / "vsam_04_all.sql" if (VSAM_GEN_DDL_DIR / "vsam_04_all.sql").exists() else
        VSAM_GEN_DDL_DIR / "all_tables.sql"
    )
    if not ddl_file.exists():
        ddl_file = VSAM_PRE_LOAD_DIR / "all_tables.sql"
    if not ddl_file.exists():
        ddl_file = VSAM_OUTPUTS_DIR / "ddl" / "all.sql"

    if not ddl_file.exists():
        logger.error(f"DDL file not found at {ddl_file}. Run 'sweep.py vsam gen-ddl' first.")
        sys.exit(1)

    logger.info(f"Executing table DDL: {ddl_file}...")
    run_psql(ddl_file, is_file=True)
    logger.info("[+] Target tables and schemas provisioned.")

    # 2b. Primary keys (copybook KEY group / korg_overrides). Idempotent: a table that already has a key is left alone.
    wanted_tables = list(dict.fromkeys(re.findall(r'CREATE TABLE IF NOT EXISTS "([^"]+)"\."([^"]+)"', ddl_file.read_text(encoding="utf-8"))))
    pk_file = VSAM_GEN_DDL_DIR / "all_pk.sql"
    pk_stmts = []
    if pk_file.exists() and not force_pk:
        n_skipped = len(set(re.findall(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"\s+ADD CONSTRAINT', pk_file.read_text(encoding="utf-8"))))
        logger.info("Primary keys: OFF (no --force-pk): no key is applied" + (f"; {n_skipped} key(s) in {pk_file.name} are ignored" if n_skipped else ""))
    elif pk_file.exists():
        unique = {}                       # a table's key may appear more than once in the file: apply / count it once
        for m in re.finditer(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"\s+ADD CONSTRAINT[^;]*;', pk_file.read_text(encoding="utf-8")):
            unique.setdefault((m.group(1), m.group(2)), m.group(0))
        pk_stmts = list(unique.values())
    pk_applied, pk_present, pk_failed = 0, 0, []
    for stmt in pk_stmts:
        sch, tbl = re.match(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"', stmt).groups()
        has = query_db_rows(f"SELECT 1 FROM pg_index i WHERE i.indrelid = to_regclass({lit(q(sch) + '.' + q(tbl))}) AND i.indisprimary")
        if has:
            pk_present += 1
            continue
        try:
            run_psql(stmt)
            pk_applied += 1
        except RuntimeError as e:
            pk_failed.append(f"{sch}.{tbl}")
            logger.error(f"Primary key of {sch}.{tbl} cannot be applied: {str(e).splitlines()[-1][:300]}")
    logger.info(f"[+] Primary keys: {pk_applied} applied, {pk_present} already in place, {len(pk_failed)} failed (of {len(pk_stmts)}).")

    # 3. Catalog verification
    logger.info("Verifying provisioned tables in PostgreSQL catalog...")
    sql_check = """
    SELECT table_schema, table_name, table_type
    FROM information_schema.tables
    WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'sweep_ctl', 'sweep_meta', 'sweep_stage')
    ORDER BY table_schema, table_name;
    """
    rows = query_db_rows(sql_check)
    existing = set()
    for r in rows:
        parts = r.split("|")
        if len(parts) >= 2:
            existing.add((parts[0], parts[1]))
    # only the tables of THIS run (Step 04 DDL); other tables in the database are not counted
    res = [{"schema": sch, "table": tbl, "status": "EXISTS" if (sch, tbl) in existing else "MISSING"} for sch, tbl in wanted_tables]
    pk_report = {f"{a}.{b}" for a, b in
                 (re.match(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"', st).groups() for st in pk_stmts)}
    for r in res:
        r["primary_key"] = "FAILED" if f"{r['schema']}.{r['table']}" in pk_failed else ("YES" if f"{r['schema']}.{r['table']}" in pk_report else "NO")

    ts = get_timestamp()
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_05_apply_ddl_report_{ts}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {
        "ProvisionedTables": res
    })

    logger.info(f"Target Provisioning Complete: {sum(1 for r in res if r['status'] == 'EXISTS')} of {len(res)} tables verified in catalog.")
    logger.info(f"Excel Report: {report_file}")

    applied_tables = [r for r in res if r["status"] == "EXISTS"]
    log_summary(logger, Path(__file__).name, [
        "STEP 5:",
        ("schemas applied", len({r["schema"] for r in applied_tables})),
        ("tables applied", len(applied_tables)),
        ("primary keys", "--force-pk" if force_pk else "OFF (keyless run)"),
        ("tables without pk (truncate + reload on every run)", sum(1 for r in applied_tables if r["primary_key"] == "NO")),
        ("pk applied", pk_applied + pk_present),
        ("  - applied in this run", pk_applied),
        ("  - already in place", pk_present),
        ("pk failed", len(pk_failed)),
    ])
    return not pk_failed and len(applied_tables) == len(res)


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
