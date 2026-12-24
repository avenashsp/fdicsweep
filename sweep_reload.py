#!/usr/bin/env python3
"""
sweep_reload.py - `sweep.py oracle|vsam reload-table`: empty a table, forget its loads, load the newest snapshot.

    1. refresh   the full Step 02 inventory (the load steps read its file list, not S3: a new file name is unknown without it)
    2. check     every table has a file in that list and the file exists in S3 - otherwise stop, nothing was changed
    3. preview   rows, control entries, foreign keys, files; without --yes the command ends here
    4. clear     ONE transaction: TRUNCATE, delete the load_log / load_rejects rows, one row in load_audit
    5. load      the normal load step for these tables (Oracle with --plain-insert: the table is empty)

Oracle tables are named `schema.table` (or `table` = in every schema that has it). A VSAM table is always cleared in ALL schemas:
one file feeds many schemas and Step 07 skips a file while any schema still has a load_log row for it.
There is no CASCADE: PostgreSQL refuses to truncate a table that a foreign key of another table references, so parent and child
tables have to be named together.
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time
from collections import defaultdict

from sweep_common import (
    AUTH_HELP, BASE_DIR, CTL_SCHEMA, DEFAULT_WORKERS, LOAD_AUDIT_TABLE, LOAD_LOG_TABLE, ORACLE_OUTPUTS_DIR, PSQL_APP_NAME,
    VSAM_OUTPUTS_DIR, clip_error, format_size_actual, get_logger, get_timestamp, has_db_auth, lit, q, query_db_dicts, run_psql_script,
)
from sweep_loadpipe import REJECT_TABLE, ensure_reject_table
from sweep_s3meta import head_many

PROTECTED_SCHEMAS = ("pg_catalog", "information_schema", "sweep_ctl", "sweep_meta", "sweep_stage")
MODULES = {"oracle": ("oracle.oracle_02_inventory", "oracle.oracle_06_load_data"),
           "vsam": ("vsam.vsam_02_inventory", "vsam.vsam_07_load_data")}


class ReloadError(Exception):
    """A reason to stop; the message is shown to the operator."""


# -----------------------------------------------------------------------------
# What to reload
# -----------------------------------------------------------------------------
def parse_tables(text, track):
    """[(schema or None, table)] in lower case, without repeats."""
    out = []
    for item in (text or "").split(","):
        item = item.strip().lower().replace('"', "")
        if not item:
            continue
        parts = item.split(".")
        if len(parts) > 2 or not all(parts):
            raise ReloadError(f"{item!r} is not a table name (use table or schema.table)")
        if track == "vsam" and len(parts) == 2:
            raise ReloadError(f"{item}: name a VSAM table without its schema ({parts[1]}). It is cleared in all schemas, because one file "
                              f"feeds many schemas and would be skipped while one of them still counts as loaded")
        key = (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])
        if key not in out:
            out.append(key)
    if not out:
        raise ReloadError("no table given (--tables)")
    return out


def resolve_targets(wanted):
    """Existing tables behind the names: [(schema, table)]. A partition is refused: its parent is the table that is loaded."""
    names = ", ".join(lit(t) for t in sorted({t for _, t in wanted}))
    rows = query_db_dicts(
        "SELECT n.nspname AS s, c.relname AS t, c.relispartition AS part FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE c.relkind IN ('r', 'p') AND c.relname IN ({names}) AND n.nspname NOT IN ({', '.join(lit(s) for s in PROTECTED_SCHEMAS)}) "
        "ORDER BY 1, 2")
    out = []
    for schema, table in wanted:
        hits = [r for r in rows if r["t"] == table and schema in (None, r["s"])]
        shown = f"{schema}.{table}" if schema else table
        if not hits:
            raise ReloadError(f"table {shown} does not exist in the database")
        if any(r["part"] in ("t", "true") for r in hits):
            raise ReloadError(f"{shown} is a partition; name the partitioned table it belongs to")
        out.extend((r["s"], r["t"]) for r in hits if (r["s"], r["t"]) not in out)
    return out


def read_plan(track):
    """Rows of the Step 02 file list: [{schema (None for VSAM), table, uri, name, size, modified, load_name}]."""
    names = ("oracle_02_s3_file_map.csv", "s3_file_map.csv") if track == "oracle" else ("vsam_02_load_matrix.csv", "load_matrix.csv")
    folder = ORACLE_OUTPUTS_DIR if track == "oracle" else VSAM_OUTPUTS_DIR
    path = next((folder / n for n in names if (folder / n).exists()), None)
    if path is None:
        raise ReloadError(f"no file list in {folder} - run the inventory (without --skip-inventory)")
    out, seen = [], set()
    with open(path, "r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            table = (r.get("target_table") or "").strip().lower()
            uri = (r.get("uri") if track == "oracle" else r.get("full_path")) or ""
            schema = (r.get("target_schema") or "").strip().lower() if track == "oracle" else None
            if not table or not uri or (schema, table, uri) in seen:
                continue
            seen.add((schema, table, uri))
            out.append({"schema": schema, "table": table, "uri": uri,
                        "load_name": f"{r['owner']}.{r['table_name']}" if track == "oracle" else table})
    return out


def files_of(target, plan):
    return [p for p in plan if p["table"] == target[1] and p["schema"] in (None, target[0])]


# -----------------------------------------------------------------------------
# Checks
# -----------------------------------------------------------------------------
def _tree_sql(targets):
    """CTE `tree(oid)`: the target tables and all their partitions."""
    regs = ", ".join(f"{lit(q(s) + '.' + q(t))}::regclass" for s, t in targets)
    return (f"WITH tgt AS (SELECT unnest(ARRAY[{regs}])::oid AS oid), tree AS (SELECT oid AS root, oid FROM tgt UNION "
            "SELECT tgt.oid, p.relid::oid FROM tgt, LATERAL pg_partition_tree(tgt.oid::regclass) p) ")


def blocking_foreign_keys(targets):
    """Tables outside `targets` with a foreign key to one of them - PostgreSQL refuses the TRUNCATE even when they are empty."""
    return query_db_dicts(
        _tree_sql(targets) + "SELECT DISTINCT coalesce(pg_partition_root(k.conrelid), k.conrelid)::regclass::text AS child, "
        "coalesce(pg_partition_root(k.confrelid), k.confrelid)::regclass::text AS parent FROM pg_constraint k "
        "WHERE k.contype = 'f' AND k.confrelid IN (SELECT oid FROM tree) AND k.conrelid NOT IN (SELECT oid FROM tree) ORDER BY 1, 2")


def table_sizes(targets):
    """{(schema, table): (estimated rows or None, bytes)} - planner estimates, an exact count could take very long."""
    rows = query_db_dicts(
        _tree_sql(targets) + "SELECT n.nspname AS s, r.relname AS t, sum(CASE WHEN c.relkind = 'r' THEN greatest(c.reltuples, 0) ELSE 0 END)::bigint AS n, "
        "bool_or(c.relkind = 'r' AND c.reltuples < 0) AS unknown, sum(pg_total_relation_size(c.oid)) AS b "
        "FROM tree JOIN pg_class c ON c.oid = tree.oid JOIN pg_class r ON r.oid = tree.root JOIN pg_namespace n ON n.oid = r.relnamespace "
        "GROUP BY 1, 2")
    return {(r["s"], r["t"]): (None if r["unknown"] in ("t", "true") else int(r["n"]), int(r["b"])) for r in rows}


def running_loads(polls=3, wait=0.7):
    """Descriptions of SWEEP work that is running now. A batched load is between two transactions for a moment: look more than once."""
    from sweep_jobs import list_jobs
    own = os.getenv("SWEEP_JOB_NAME")
    found = [f"background job {j['name']} (PID {j['pid']})" for j in list_jobs()
             if j["alive"] and j["name"] != own and re.search(r"load|pipeline|all_tracks", j["name"])]
    for n in range(polls):
        rows = query_db_dicts(
            "SELECT pid, left(regexp_replace(query, '\\s+', ' ', 'g'), 80) AS stmt FROM pg_stat_activity "
            f"WHERE datname = current_database() AND application_name = {lit(PSQL_APP_NAME)} AND pid <> pg_backend_pid() "
            "AND state <> 'idle' AND xact_start < clock_timestamp() - interval '1 second'")
        if rows:
            return found + [f"database session {r['pid']}: {r['stmt']}" for r in rows]
        if n + 1 < polls:
            time.sleep(wait)
    return found


# -----------------------------------------------------------------------------
# Clear
# -----------------------------------------------------------------------------
def control_where(track, targets, uris, uri_suffix):
    """
    Control rows that belong to the reload: by table, and by the files about to be loaded (a file that was logged under another
    table would be skipped). VSAM: by table name alone - a FAILED row holds a list of schemas in target_schema. `uri_suffix`:
    load_log stores a VSAM file as `<uri>#<schema>`.
    """
    if track == "vsam":
        where = f"lower(target_table) IN ({', '.join(lit(t) for t in sorted({t for _, t in targets}))})"
    else:
        where = f"(lower(target_schema), lower(target_table)) IN ({', '.join(f'({lit(s)}, {lit(t)})' for s, t in targets)})"
    if uris:
        arr = "ARRAY[" + ", ".join(lit(u) for u in uris) + "]::text[]"
        where += f" OR uri = ANY({arr})"
        if uri_suffix:
            where += f" OR regexp_replace(uri, '#[^#]*$', '') = ANY({arr})"
    return f"({where})"


def clear_sql(track, targets, uris, run_id, lock_timeout, message):
    """TRUNCATE + control rows + audit row in one transaction."""
    vsam = track == "vsam"
    return ("\\set ON_ERROR_STOP on\nBEGIN;\n"
            f"SET LOCAL lock_timeout = {lit(lock_timeout)};\nSET LOCAL statement_timeout = 0;\n"
            f"TRUNCATE TABLE {', '.join(q(s) + '.' + q(t) for s, t in targets)};\n"
            f"DELETE FROM {LOAD_LOG_TABLE} WHERE {control_where(track, targets, uris, vsam)};\n"
            f"DELETE FROM {REJECT_TABLE} WHERE {control_where(track, targets, uris, False)};\n"
            f"INSERT INTO {LOAD_AUDIT_TABLE} (run_id, step_name, status, total_files, message) VALUES "
            f"({lit(run_id)}, {lit(track + '_reload_table')}, 'CLEARED', {len(uris)}, {lit(message)});\nCOMMIT;\n")


def _count(table, where):
    return int(query_db_dicts(f"SELECT count(*) AS n FROM {table} WHERE {where}")[0]["n"])


def run_module(args):
    """Runs a step as its own process (`python3 -m ...` from the repository root); returns its exit code."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(filter(None, [str(BASE_DIR), os.environ.get("PYTHONPATH", "")])))
    return subprocess.run([sys.executable, "-m", *args], cwd=str(BASE_DIR), env=env).returncode


# -----------------------------------------------------------------------------
# The command
# -----------------------------------------------------------------------------
def reload_tables(track, tables, yes=False, load=True, workers=DEFAULT_WORKERS, skip_inventory=False, inventory_args=(),
                  lock_timeout="30s", runner=run_module, log=None):
    """Returns True when the command did what was asked (a preview included). Raises ReloadError before anything was changed."""
    log = log or get_logger("reload_table", "reload_table", track=track)
    if not re.fullmatch(r"\d+(ms|s|min)", lock_timeout):
        raise ReloadError(f"invalid --lock-timeout {lock_timeout!r}: use e.g. 500ms, 30s or 2min")
    if not has_db_auth():
        raise ReloadError(AUTH_HELP)
    inventory_module, load_module = MODULES[track]
    targets = resolve_targets(parse_tables(tables, track))
    ensure_reject_table()
    if not query_db_dicts(f"SELECT to_regclass({lit(LOAD_AUDIT_TABLE)}) IS NOT NULL AND to_regclass({lit(LOAD_LOG_TABLE)}) IS NOT NULL AS ok")[0]["ok"] in ("t", "true"):
        raise ReloadError(f"the control tables of schema {CTL_SCHEMA} are missing: run the apply-ddl step first")

    # 1. + 2. the files: found and readable BEFORE anything is deleted
    files = []
    if load:
        if skip_inventory:
            log.info("Using the existing Step 02 file list (--skip-inventory): files that arrived later are not in it")
        else:
            log.info("Refreshing the S3 file list (Step 02 inventory, all tables)...")
            if runner([inventory_module, *inventory_args]) != 0:
                raise ReloadError("the inventory failed; nothing was changed")
        plan = read_plan(track)
        if track == "vsam":
            without = sorted({t for _, t in targets if not files_of((None, t), plan)})
        else:
            without = [f"{s}.{t}" for s, t in targets if not files_of((s, t), plan)]
        if without:
            raise ReloadError(f"no file in S3 is mapped to {', '.join(without)}; nothing was changed")
        for t in targets:
            files.extend(p for p in files_of(t, plan) if p not in files)
        heads = head_many([p["uri"] for p in files])
        bad = [p["uri"] for p in files if not heads.get(p["uri"]) or not int(heads[p["uri"]].get("size") or 0)]
        if bad:
            raise ReloadError(f"{len(bad)} file(s) cannot be read or are empty: {', '.join(bad[:5])}; nothing was changed")
    uris = sorted({p["uri"] for p in files})

    # 3. preview
    sizes = table_sizes(targets)
    n_log = _count(LOAD_LOG_TABLE, control_where(track, targets, uris, track == "vsam"))
    n_rej = _count(REJECT_TABLE, control_where(track, targets, uris, False))
    log.info(f"{'Tables to clear' if yes else 'PREVIEW - tables that would be cleared'} ({len(targets)}):")
    for t in targets:
        rows, size = sizes[t]
        log.info(f"  {t[0]}.{t[1]}: {'row count unknown (never analyzed)' if rows is None else f'about {rows:,} rows'}, "
                 f"{format_size_actual(size / 1024 ** 2)} with indexes")
    log.info(f"Control entries to delete: {n_log:,} in {LOAD_LOG_TABLE}, {n_rej:,} in {REJECT_TABLE}")
    if load:
        log.info(f"Files to load ({len(files)}):")
        for p in files:
            h = heads[p["uri"]]
            log.info(f"  {p['load_name']} <- {p['uri']} ({format_size_actual(int(h['size']) / 1024 ** 2)}, modified {h.get('last_modified') or 'unknown'})")
        per_table = defaultdict(int)
        for p in files:
            per_table[p["load_name"]] += 1
        if track == "oracle" and any(n > 1 for n in per_table.values()):
            log.warning("A table has more than one file and ALL of them are loaded. That is right for part files; if one is an OLD "
                        "snapshot, move it out of the S3 folder first.")

    fks = blocking_foreign_keys(targets)
    busy = running_loads()
    problems = []
    if fks:
        problems.append("foreign keys of other tables reference the tables: " + "; ".join(f"{r['child']} -> {r['parent']}" for r in fks)
                        + ". PostgreSQL refuses to truncate them alone: add the child tables to --tables (they are cleared too), or drop "
                          "these foreign keys and create them again afterwards (load-obj --stage fk)")
    if busy:
        problems.append("SWEEP is still working in this database: " + "; ".join(busy) + ". Wait for it or stop it first")
    if not yes:
        for p in problems:
            log.warning(f"Would be refused: {p}")
        log.info("Preview only: no table was changed. Run the same command with --yes to do it.")
        return True
    if problems:
        raise ReloadError(" | ".join(problems) + ". Nothing was changed")

    # 4. clear
    run_id = get_timestamp()
    shown = ", ".join(f"{s}.{t}" for s, t in targets)
    message = f"truncated {shown}; deleted {n_log} load_log and {n_rej} load_rejects rows"
    res = run_psql_script(clear_sql(track, targets, uris, run_id, lock_timeout, message), timeout=0)
    if res.returncode != 0:
        raise ReloadError(f"the tables could not be cleared, nothing was changed: {clip_error(res.stderr or res.stdout)}")
    log.info(f"Cleared: {message}")

    # 5. load
    names = ",".join(sorted({p["load_name"] for p in files}) if load else
                     sorted({t if track == "vsam" else f"{s}.{t}" for s, t in targets}))
    extra = ["--plain-insert"] if track == "oracle" else []
    again = f"python3 sweep.py {track} load-data --tables {names} {' '.join(extra)}".strip()
    if not load:
        log.info(f"The tables are empty now (--no-load). Refresh the file list ('python3 sweep.py {track} inventory'), then load them with: {again}")
        return True
    log.info(f"Loading {names}...")
    if runner([load_module, "--workers", str(workers), "--tables", names, *extra]) != 0:
        log.error(f"The load failed. The tables were cleared before it, so they are empty or partly loaded. Fix the cause and run: {again}")
        return False
    log.info(f"Reload finished: {names}")
    return True


def main(argv=None):
    parser = argparse.ArgumentParser(prog="reload-table", description="Truncate tables, delete their sweep_ctl entries and load the newest snapshot.")
    parser.add_argument("--track", choices=["oracle", "vsam"], required=True)
    parser.add_argument("--tables", required=True)
    parser.add_argument("--yes", action="store_true")
    parser.add_argument("--no-load", action="store_true")
    parser.add_argument("--skip-inventory", action="store_true")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--lock-timeout", default="30s")
    parser.add_argument("--s3")
    parser.add_argument("--tbl-col", choices=["headers", "copybook"])
    args = parser.parse_args(argv)
    log = get_logger("reload_table", "reload_table", track=args.track)
    inv = (["--s3", args.s3] if args.s3 else []) + (["--tbl-col", args.tbl_col] if args.tbl_col and args.track == "vsam" else [])
    try:
        ok = reload_tables(args.track, args.tables, yes=args.yes, load=not args.no_load, workers=args.workers,
                           skip_inventory=args.skip_inventory, inventory_args=inv, lock_timeout=args.lock_timeout, log=log)
    except (ReloadError, RuntimeError) as e:
        log.error(f"STOPPED: {e}")
        return 1
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
