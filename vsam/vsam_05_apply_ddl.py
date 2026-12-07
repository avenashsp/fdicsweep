#!/usr/bin/env python3
"""
=============================================================================
vsam/vsam_05_apply_ddl.py - Step 05: Apply the Target DDL (Tables)
=============================================================================
Applies the control schema (sweep_ctl, sweep_meta, sweep_stage) and executes the target DDL
from Step 04: the CREATE TABLE statements. The tables are created WITHOUT primary keys; Step 06
(apply-obj) creates the keys you choose.

Generates:
  - reports/vsam/<db>_vsam_05_apply_ddl_report_<ts>.xlsx
=============================================================================
"""
import re
import sys
import argparse
from pathlib import Path

from vsam.common_config import reject_removed_force_pk
from sweep_common import (
    log_summary,
    VSAM_OUTPUTS_DIR, VSAM_GEN_DDL_DIR, VSAM_PRE_LOAD_DIR, VSAM_REPORTS_DIR, SWEEP_META_SQL,
    get_logger, get_timestamp, get_db_name, generate_excel_report, run_psql, query_db_rows, lit, q
)

logger = get_logger("vsam_05_apply_ddl", "vsam_05_apply_ddl")


def main():
    parser = argparse.ArgumentParser(description="Step 05: Apply the target DDL (tables) to PostgreSQL.")
    parser.add_argument("--skip-meta", action="store_true", help="Skip re-deploying sweep_meta.sql control schema")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    args = parser.parse_args()
    reject_removed_force_pk()

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 05: TARGET DDL DEPLOYMENT (TABLES)")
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

    wanted_tables = list(dict.fromkeys(re.findall(r'CREATE TABLE IF NOT EXISTS "([^"]+)"\."([^"]+)"', ddl_file.read_text(encoding="utf-8"))))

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
    ])
    return len(applied_tables) == len(res)


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
