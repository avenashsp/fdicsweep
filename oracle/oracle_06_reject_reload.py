#!/usr/bin/env python3
"""
oracle/oracle_06_reject_reload.py - Oracle Step 06 `--rejects-only`: load the rows of sweep_ctl.load_rejects again.

The rejected rows are kept with their whole row (`row_data`), so after the cause is fixed (the parent rows are loaded, a CHECK
is relaxed, an alternate-key clash is resolved) they are loaded again WITHOUT reading the S3 files. Per target table, in chunks:

    BEGIN
      triggers off for this transaction
      the rows of load_rejects (id order = oldest first, so the last version of a key wins) -> an all-text staging table
      the same staged pipeline as a file load: BAD_VALUE, NOT_NULL, CHECK, FK_MISSING, duplicates, ALT_KEY_CONFLICT
      insert-only (default): a row whose key is already in the table is skipped; --overwrite-existing upserts it instead
      row-count check: read = inserted + updated + unchanged + rejected + duplicates + skipped, else roll back
      the rows that loaded (or were superseded by a newer reject of the same key) are DELETED from load_rejects;
      the rows that fail again stay, with the new reason / detail; skipped rows stay unchanged
    COMMIT

DUP_IN_FILE rows (only a sample of superseded rows is kept) and rows of files that were rolled back (file_status FILE_FAILED) are
never reloaded. Tables are processed parents first (the foreign-key order of the file loads).
"""
import time
from collections import defaultdict

from sweep_common import (
    ORACLE_REPORTS_DIR, clip_error, generate_excel_report, get_db_name, get_logger, get_timestamp, has_db_auth, AUTH_HELP,
    log_stall, log_summary, lit, q, query_db_dicts, run_load_with_retries, run_psql_script, stall_seconds,
)
from oracle.oracle_06_pipeline import (
    COUNTS_ECHO, _trigger_off_on, ensure_reject_table, load_table_meta, parse_output, plan_load, probe_trigger_mode, staged_chunk,
    staged_prologue,
)
from oracle.oracle_06_order import plan_levels
from sweep_loadpipe import REJECT_TABLE, StageNames

logger = get_logger("oracle_06_load_data", "oracle_06_load_data")
LOAD_OPTIONS = "-c synchronous_commit=off -c statement_timeout=0 -c lock_timeout=0"
NEVER_RELOADED = ("DUP_IN_FILE",)


def base_where(reasons=None, file_uri=None, filename=None):
    """WHERE condition (on sweep_ctl.load_rejects) of the rows that may be reloaded."""
    w = ["file_status = 'LOADED'", "target_schema IS NOT NULL", "target_table IS NOT NULL", "row_data IS NOT NULL",
         "reason NOT IN (" + ", ".join(lit(r) for r in NEVER_RELOADED) + ")"]
    if reasons:
        w.append("reason IN (" + ", ".join(lit(r) for r in reasons) + ")")
    if file_uri:
        w.append(f"uri = {lit(file_uri)}")
    if filename:
        w.append(f"(uri = {lit(filename)} OR right(uri, {len(filename) + 1}) = {lit('/' + filename)})")
    return " AND ".join(w)


def table_selected(schema, table, tables=None, exclude=None):
    names = {table.upper(), f"{schema}.{table}".upper()}
    if tables and not names & tables:
        return False
    return not (exclude and names & exclude)


def build_reload_script(schema, table, header_cols, meta, plan, trigger_mode, where, lo, hi, overwrite):
    """One transaction: reload the reject rows with `lo < id <= hi` of schema.table."""
    N = StageNames("temp")
    col_list = ", ".join(q(c) for c in header_cols)
    values = ", ".join(f"row_data ->> {lit(c)}" for c in header_cols)
    _, on = _trigger_off_on(schema, table, meta, trigger_mode)
    s = [staged_prologue(schema, table, header_cols, meta, trigger_mode, N),
         # one entry per source row: a row rejected for several reasons has one load_rejects row per reason - the newest represents it
         f"CREATE TEMP TABLE _sel ON COMMIT DROP AS SELECT rid, (row_number() OVER (ORDER BY rid))::bigint AS rn, row_data, uri, row_no FROM "
         f"(SELECT DISTINCT ON (uri, coalesce(row_no, -id)) id AS rid, row_data, uri, row_no FROM {REJECT_TABLE} "
         f"WHERE {where} AND target_schema = {lit(schema)} AND target_table = {lit(table)} "
         "ORDER BY uri, coalesce(row_no, -id), id DESC) g "
         f"WHERE rid > {int(lo)} AND rid <= {int(hi)};\n"
         f"CREATE TEMP TABLE _mem ON COMMIT DROP AS SELECT s.rid, r.id AS mid FROM _sel s JOIN {REJECT_TABLE} r "
         f"ON r.target_schema = {lit(schema)} AND r.target_table = {lit(table)} AND r.uri = s.uri "
         "AND (r.id = s.rid OR (s.row_no IS NOT NULL AND r.row_no = s.row_no));\n"
         "CREATE TEMP TABLE _skipped (_row_no bigint) ON COMMIT DROP;\n"
         f"INSERT INTO {N.raw} (_row_no, {col_list}) OVERRIDING SYSTEM VALUE SELECT rn, {values} FROM _sel ORDER BY rn;\n",
         staged_chunk(schema, table, header_cols, meta, plan, 0, 1, N, insert_only=not overwrite)]
    s.append(
        "DO $$ DECLARE raw_n bigint; acc bigint; BEGIN "
        "SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; "
        "SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN "
        "('inserted', 'updated', 'unchanged', 'rejected', 'dup', 'skipped'); "
        "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
        "(inserted + updated + unchanged + rejected + duplicates + skipped)', raw_n, acc; END IF; END $$;\n"
        # rows that load again (or were superseded by a newer reject of the same key) leave load_rejects; of a row that fails again
        # or is skipped only its newest entry stays (the other reasons of the same row are stale)
        f"WITH d AS (DELETE FROM {REJECT_TABLE} r USING _mem m JOIN _sel s ON s.rid = m.rid WHERE r.id = m.mid "
        "AND NOT (m.mid = m.rid AND (EXISTS (SELECT 1 FROM _rej j WHERE j.row_no = s.rn AND j.reason <> 'DUP_IN_FILE') "
        "OR EXISTS (SELECT 1 FROM _skipped k WHERE k._row_no = s.rn))) RETURNING 1) "
        "INSERT INTO _c SELECT 'removed|1', count(*) FROM d;\n"
        # rows that fail again stay, with the latest reason
        f"UPDATE {REJECT_TABLE} r SET reason = x.reason, detail = x.detail, rejected_at = now() FROM "
        "(SELECT DISTINCT ON (row_no) row_no, reason, detail FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no, reason) x "
        "JOIN _sel s ON s.rn = x.row_no WHERE r.id = s.rid;\n"
        + COUNTS_ECHO + on + "COMMIT;\n")
    return "".join(s)


def _scalar(sql):
    rows = query_db_dicts(sql)
    return list(rows[0].values())[0] if rows else None


def reload_table(schema, table, where, overwrite, trigger_mode, chunk_rows):
    """Reloads the matching reject rows of one table; returns a dict of counters (and `error` when it failed)."""
    out = dict(schema=schema, table=table, read=0, inserted=0, updated=0, unchanged=0, skipped=0, rejected=0, duplicates=0,
               removed=0, seconds=0.0, error="")
    t0 = time.time()
    try:
        meta = load_table_meta(schema, table)
        if not meta["columns"]:
            out["error"] = f"Target table {schema}.{table} does not exist in PostgreSQL."
            return out
        tbl = f"target_schema = {lit(schema)} AND target_table = {lit(table)}"
        keys = {r["k"] for r in query_db_dicts(f"SELECT DISTINCT jsonb_object_keys(row_data) AS k FROM {REJECT_TABLE} WHERE {where} AND {tbl}")}
        header_cols = [c for c in meta["columns"] if c in keys]
        unknown = sorted(keys - set(meta["columns"]))
        if unknown:
            logger.warning(f"{schema}.{table}: the rejected rows have columns that the table does not have ({', '.join(unknown)}); they are ignored")
        if not header_cols:
            out["error"] = "none of the columns of the rejected rows exist in the table"
            return out
        plan, problem = plan_load(meta, header_cols)
        if problem:
            out["error"] = problem
            return out
        last = 0
        while True:
            hi = _scalar(f"SELECT max(id) FROM (SELECT id FROM {REJECT_TABLE} WHERE {where} AND {tbl} AND id > {last} "
                         f"ORDER BY id LIMIT {int(chunk_rows)}) x")
            if not hi:
                break
            script = build_reload_script(schema, table, header_cols, meta, plan, trigger_mode, where, last, int(hi), overwrite)
            label = f"{schema}.{table} (rejects up to id {hi})"
            res = run_load_with_retries(
                lambda: run_psql_script(script, options=LOAD_OPTIONS, stall_after=stall_seconds(),
                                        on_stall=lambda idle: log_stall(logger, label, idle)), label=label, log=logger)
            if res.returncode != 0:
                out["error"] = clip_error(res.stderr or res.stdout or "psql failed")
                return out
            c = parse_output(res.stdout)[0]
            for k_out, k_in in (("read", "raw"), ("inserted", "inserted"), ("updated", "updated"), ("unchanged", "unchanged"),
                                ("skipped", "skipped"), ("rejected", "rejected"), ("duplicates", "dup"), ("removed", "removed")):
                out[k_out] += c.get(k_in, 0)
            logger.info(f"{schema}.{table}: {c.get('raw', 0):,} rejected rows read: {c.get('inserted', 0):,} inserted, "
                        f"{c.get('updated', 0):,} updated, {c.get('unchanged', 0):,} unchanged, {c.get('skipped', 0):,} skipped (key exists), "
                        f"{c.get('rejected', 0):,} rejected again, {c.get('dup', 0):,} superseded; {c.get('removed', 0):,} removed from load_rejects")
            last = int(hi)
    except Exception as e:  # noqa: BLE001 - one table must not stop the others
        out["error"] = clip_error(e)
    finally:
        out["seconds"] = round(time.time() - t0, 2)
    return out


def run_reject_reload(tables=None, exclude_tables=None, file_uri=None, filename=None, reasons=None, overwrite_existing=False,
                      dry_run=False, trigger_mode="auto", chunk_rows=1_000_000):
    """Entry point of `oracle load-data --rejects-only`. Returns True when every table was reloaded without a technical error."""
    if not has_db_auth():
        logger.error(AUTH_HELP)
        return False
    ts = get_timestamp()
    ensure_reject_table()
    reasons = [r.strip().upper() for r in (reasons or []) if r.strip()]
    ignored = [r for r in reasons if r in NEVER_RELOADED]
    if ignored:
        logger.warning(f"{', '.join(ignored)} rows are never reloaded (they are superseded older versions of a key, only a sample is kept)")
    requested = bool(reasons)
    reasons = [r for r in reasons if r not in NEVER_RELOADED]
    if requested and not reasons:
        logger.info("Nothing to reload: none of the requested reasons can be reloaded.")
        return True
    where = base_where(reasons, file_uri, filename)
    groups = [g for g in query_db_dicts(
        f"SELECT target_schema, target_table, reason, count(*) AS n FROM {REJECT_TABLE} WHERE {where} "
        "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
        if table_selected(g["target_schema"], g["target_table"], tables, exclude_tables)]
    if not groups:
        logger.info("No rejected rows in sweep_ctl.load_rejects match the filters: nothing to reload.")
        return True
    per_table = defaultdict(lambda: defaultdict(int))
    for g in groups:
        per_table[(g["target_schema"], g["target_table"])][g["reason"]] += int(g["n"])
    logger.info(f"Reloading rejected rows of {len(per_table)} table(s), {sum(int(g['n']) for g in groups):,} row(s)"
                f"{' (dry run: nothing is loaded)' if dry_run else ''}:")
    for (s, t), rs in sorted(per_table.items()):
        logger.info(f"  {s}.{t}: " + ", ".join(f"{r} {n:,}" for r, n in sorted(rs.items())))
    if dry_run:
        return True

    if trigger_mode == "auto":
        trigger_mode = probe_trigger_mode()
    jobs = [{"target_schema": s, "target_table": t, "size_bytes": sum(rs.values()), "filename": ""} for (s, t), rs in per_table.items()]
    results = []
    for _level, files in plan_levels(jobs):                      # parents first
        for j in files:
            logger.info(f"{j['target_schema']}.{j['target_table']}: reloading rejected rows ("
                        f"{'upsert existing keys' if overwrite_existing else 'insert only: rows whose key exists are skipped'})")
            results.append(reload_table(j["target_schema"], j["target_table"], where, overwrite_existing, trigger_mode, chunk_rows))

    failed = [r for r in results if r["error"]]
    for r in failed:
        logger.error(f"{r['schema']}.{r['table']}: reload failed (nothing of the failed chunk was changed): {r['error']}")
    tot = {k: sum(r[k] for r in results) for k in ("read", "inserted", "updated", "unchanged", "skipped", "rejected", "duplicates", "removed")}
    log_summary(logger, "oracle_06_load_data.py --rejects-only", [
        "STEP 6 (rejected rows):",
        ("tables", len(results)), ("tables failed", len(failed)),
        ("rejected rows read", tot["read"]), ("inserted", tot["inserted"]), ("updated", tot["updated"]), ("unchanged", tot["unchanged"]),
        ("skipped (key already in the table)", tot["skipped"]), ("rejected again", tot["rejected"]),
        ("superseded (newer reject of the same key)", tot["duplicates"]),
        ("removed from sweep_ctl.load_rejects", tot["removed"]),
    ])
    try:
        left = query_db_dicts(f"SELECT target_schema, target_table, reason, detail, count(*) AS rows FROM {REJECT_TABLE} WHERE {where} "
                              "GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC LIMIT 500")
        left = [r for r in left if table_selected(r["target_schema"], r["target_table"], tables, exclude_tables)]
        generate_excel_report(ORACLE_REPORTS_DIR / f"{get_db_name()}_oracle_06_reload_rejects_report_{ts}.xlsx", {
            "Reload_Summary": [{**r, "status": "FAILED" if r["error"] else "OK"} for r in results],
            "Still_In_load_rejects": left or [{"info": "No rejected rows are left for these filters"}]})
    except Exception as e:  # noqa: BLE001 - the report is a convenience; the reload is done
        logger.warning(f"Could not write the report: {e}")
    return not failed
