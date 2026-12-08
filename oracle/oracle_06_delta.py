#!/usr/bin/env python3
"""
oracle/oracle_06_delta.py - batched (delta) load of a big file with repeated versions of the same key.

A normal staged load is ONE transaction per file. For a big file that repeats keys (a delta: several versions of the same
row, the LAST line wins) that single transaction stages and probes tens of millions of rows at once, piles up dead row versions
that every probe has to walk, and sorts the whole file to find the duplicates. The delta load keeps the same rules but does the
work in committed steps:

    phase 1  stage     rows are streamed in chunks, validated (type / NOT NULL / CHECK / foreign keys - exactly like a normal
                       load) and appended to ONE committed UNLOGGED table `sweep_stage._all_<token>` (record number kept).
                       The target table is not touched. Rejected rows go to a committed reject table.
    phase 2  prepare   index on key + record number; the key range is cut into batches of ~`batch_rows` rows (a key is never
                       split: every version of a key lands in the same batch).
    phase 3  batches   one transaction per batch: take the batch rows, keep the last version of every key (the older ones are
                       counted as duplicates = "superseded"), keep the last row of every alternate-key value inside the batch,
                       probe the alternate keys against the target (a row whose alternate key is used by a different row that is
                       already in the table - also one an earlier batch of this file committed - is rejected ALT_KEY_CONFLICT),
                       upsert, COMMIT. A transient failure re-runs only that batch (an upsert is idempotent).
    phase 4  finish    row-count check over all phases, rejects + load_log row, staging dropped.

Two options (both only for batched loads, see oracle_06_load_data --plain-insert / --skip-batches):
  plain insert   every batch first inserts its rows, sorted by partition key + primary key, with INSERT ... ON CONFLICT DO NOTHING
                 (no probe): a row that clashes with the table on the primary key or an alternate key is just skipped, the others go
                 in; no rollback. Only the rows that did not go in (and rows with a NULL key column) then run through the normal
                 alternate-key probe + upsert of the same transaction: updated / unchanged / ALT_KEY_CONFLICT as before.
  skip batches   the first N batches are not loaded: they are known to be committed by an earlier run of this file (their rows
                 are counted as `skipped` so the row counts still reconcile).

The file counts as loaded only after phase 4. A failure in phase 3 leaves the batches that already committed in the target
(re-running the file reloads it from the start; the result is the same). Rows read = inserted + updated + unchanged +
rejected + duplicates, as for every other load.
"""
import hashlib
import json
import os
import re
import subprocess
import time

from sweep_common import lit, q, run_load_with_retries, run_psql, run_psql_script_stream, stall_seconds, log_stall
from sweep_loadpipe import (MAX_DUP_ROWS_PRINTED, MAX_REJECT_ROWS_PRINTED, REJECT_TABLE, StageNames, chunked_script, probe_guard_begin,
                            probe_guard_end, upsert_statements)
from oracle.oracle_06_pipeline import (MARK_SQL, _trigger_off_on, copy_from_stdin, counts_echo, load_log_insert, mark_sql,
                                       max_rejects_sql, parse_output, plan_notice_sql, rejects_echo, staged_validate)

DEFAULT_DELTA_BATCH_ROWS = 5_000_000
DEFAULT_DELTA_WORK_MEM = "1GB"
DUP_SAMPLE_PER_BATCH = 200            # superseded rows kept (with their data) per batch; all of them are counted
_HEADER = "\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\n"


def delta_batch_rows(env=None):
    """Rows per batch (SWEEP_DELTA_BATCH_ROWS, default 5,000,000). 0 = delta mode off (one transaction per file as before)."""
    raw = (os.environ if env is None else env).get("SWEEP_DELTA_BATCH_ROWS", "")
    if str(raw).strip() == "":
        return DEFAULT_DELTA_BATCH_ROWS
    try:
        n = int(str(raw).strip().replace("_", "").replace(",", ""))
    except ValueError:
        raise ValueError(f"SWEEP_DELTA_BATCH_ROWS must be a whole number of rows (got {raw!r}); 0 turns the batched load off")
    return max(n, 0)


def delta_work_mem(env=None):
    raw = str((os.environ if env is None else env).get("SWEEP_DELTA_WORK_MEM", "") or DEFAULT_DELTA_WORK_MEM).strip()
    if not re.fullmatch(r"\d+\s*(kB|MB|GB|TB)", raw):
        raise ValueError(f"SWEEP_DELTA_WORK_MEM must look like 1GB or 512MB (got {raw!r})")
    return raw.replace(" ", "")


def delta_applicable(plan, chunked, batch_rows):
    """The batched load needs a key to upsert on, the chunked staged path (big file) and a batch size."""
    return bool(plan["arbiter"]) and bool(chunked) and batch_rows > 0


def delta_names(uri, schema, table):
    """Cluster staging tables with a name derived from the file: a crashed run's leftovers are replaced by the next run."""
    token = hashlib.sha1(f"{uri}|{schema}|{table}".encode()).hexdigest()[:8]
    return StageNames("cluster", token)


def cleanup_sql(names):
    return f"DROP TABLE IF EXISTS {', '.join(names.delta_names())};\n"


def _key(cols, prefix=""):
    return ", ".join(f"{prefix}{q(c)}" for c in cols)


def _notnull(cols, prefix=""):
    return " AND ".join(f"{prefix}{q(c)} IS NOT NULL" for c in cols)


# -----------------------------------------------------------------------------
# phase 1: stage the whole file in one committed table
# -----------------------------------------------------------------------------
def phase1_prologue(header_cols, meta, names):
    cols = meta["columns"]
    raw_defs = ", ".join(f"{q(c)} text" for c in header_cols)
    typed_defs = ", ".join(f"{q(c)} {cols[c]['type']}" for c in header_cols)
    return (_HEADER + "BEGIN;\n" + MARK_SQL +
            f"CREATE UNLOGGED TABLE {names.raw} (_row_no bigint GENERATED ALWAYS AS IDENTITY, {raw_defs});\n"
            "CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
            "CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n"
            f"CREATE UNLOGGED TABLE {names.all} (_row_no bigint, {typed_defs});\n"
            f"CREATE UNLOGGED TABLE {names.cnt} (k text NOT NULL, n bigint NOT NULL);\n"
            f"CREATE UNLOGGED TABLE {names.rejp} (row_no bigint, reason text, detail text, row_data jsonb);\n")


def phase1_chunk(schema, table, header_cols, meta, plan, ci, names):
    """One chunk of the file: normal validation, then its valid rows are appended to the committed table."""
    return (staged_validate(schema, table, header_cols, meta, plan, ci, names, diag=True) +
            f"INSERT INTO _c SELECT 'rejected|{ci}', count(DISTINCT row_no) FROM _rej "
            f"WHERE row_no >= (SELECT n FROM _c WHERE k = 'lo|{ci}');\n"
            f"WITH i AS (INSERT INTO {names.all} SELECT * FROM {names.stg} RETURNING 1) "
            f"INSERT INTO _c SELECT 'toall|{ci}', count(*) FROM i;\n"
            f"DROP TABLE {names.stg};\n" + mark_sql(f"chunk {ci}: appended to the delta table"))


def phase1_epilogue(max_rejects, names):
    return (counts_echo() + rejects_echo() + max_rejects_sql(max_rejects) +
            f"INSERT INTO {names.cnt} SELECT k, n FROM _c WHERE split_part(k, '|', 1) <> 'lo';\n"
            f"INSERT INTO {names.rejp} SELECT * FROM _rej;\n"
            f"DROP TABLE {names.raw};\n"
            "COMMIT;\n")


# -----------------------------------------------------------------------------
# phase 2: index, batch boundaries
# -----------------------------------------------------------------------------
def prepare_sql(plan, names, batch_rows, work_mem):
    """Index + check + batch boundaries. Prints @@ALL@@ / @@BND@@."""
    kc = plan["arbiter"]["cols"]
    keys = _key(kc)
    s = [_HEADER, f"SET work_mem = '{work_mem}';\nSET maintenance_work_mem = '{work_mem}';\n",
         f"CREATE INDEX ON {names.all} ({keys}, _row_no DESC);\nANALYZE {names.all};\n",
         f"SELECT '@@ALL@@' || count(*) FROM {names.all};\n",
         "DO $$ DECLARE a bigint; b bigint; BEGIN "
         f"SELECT count(*) INTO a FROM {names.all}; "
         f"SELECT coalesce(sum(n), 0) INTO b FROM {names.cnt} WHERE split_part(k, '|', 1) = 'toall'; "
         "IF a <> b THEN RAISE EXCEPTION 'Delta staging check failed: % rows staged but % reached the delta table', b, a; END IF; END $$;\n",
         "SELECT '@@BND@@' || json_build_array(" + ", ".join(f"{q(c)}::text" for c in kc) + ") FROM "
         f"(SELECT DISTINCT {keys} FROM (SELECT {keys}, row_number() OVER (ORDER BY {keys}) AS rn FROM {names.all} "
         f"WHERE {_notnull(kc)}) x WHERE rn > 1 AND (rn - 1) % {int(batch_rows)} = 0) d ORDER BY {keys};\n"]
    return "".join(s)


def eta_text(done, total, elapsed, rows_done, rows_total):
    """Progress line after a batch: batches and rows done, time so far, average per batch, estimate of the time left."""
    per = elapsed / done if done else 0
    left = per * (total - done)

    def hm(sec):
        sec = int(sec)
        return f"{sec // 3600}h {sec % 3600 // 60:02d}m" if sec >= 3600 else f"{sec // 60}m {sec % 60:02d}s"
    return (f"progress {done}/{total} batches, {rows_done:,} of {rows_total:,} rows ({100 * done / total:.0f}%); elapsed {hm(elapsed)}, "
            f"average {hm(per)} per batch, about {hm(left)} left")


def parse_prepare(stdout):
    """(rows in the delta table, [boundary key values])"""
    n_all, bounds = 0, []
    for line in (stdout or "").splitlines():
        if line.startswith("@@ALL@@"):
            n_all = int(line[7:])
        elif line.startswith("@@BND@@"):
            bounds.append([str(v) for v in json.loads(line[7:])])
    return n_all, bounds


# -----------------------------------------------------------------------------
# plain insert / skipped batches
# -----------------------------------------------------------------------------
def partition_columns(schema, table):
    """Plain columns of the partition key of the target (none when it is not partitioned)."""
    out = run_psql(f"SELECT coalesce(string_agg(a.attname, ',' ORDER BY k.ord), '') FROM pg_partitioned_table p "
                   f"CROSS JOIN LATERAL unnest(p.partattrs::int2[]) WITH ORDINALITY k(attnum, ord) "
                   f"JOIN pg_attribute a ON a.attrelid = p.partrelid AND a.attnum = k.attnum "
                   f"WHERE p.partrelid = to_regclass({lit(q(schema) + '.' + q(table))})", tuples_only=True, unaligned=True)
    return [c for c in (out or "").strip().split(",") if c]


def insert_order(plan, header_cols, part_cols):
    """Rows go in by partition key, then primary key: one partition at a time, adjacent index pages."""
    order = [c for c in part_cols if c in header_cols]
    return order + [c for c in plan["arbiter"]["cols"] if c in header_cols and c not in order]


def plain_insert_statements(tgt, header_cols, identity, stg, sfx, key_cols):
    """
    First pass of a plain-insert batch: INSERT ... ON CONFLICT DO NOTHING (no conflict target: a clash on the primary key or on
    any alternate key skips that row and the insert goes on) of the rows with a complete key, already sorted. The rows that went
    in are deleted from the batch staging table; what is left (clashes, rows with a NULL key column) is handled by the normal
    alternate-key probe + upsert that follows. Counter `plain` = rows inserted here, `left` = rows left for the probe + upsert.
    """
    head = ", ".join(q(c) for c in header_cols)
    keys = ", ".join(q(c) for c in key_cols)
    join = " AND ".join(f"s.{q(c)} = i.{q(c)}" for c in key_cols)
    return [f"WITH ins AS (INSERT INTO {tgt} AS t ({head})" + (" OVERRIDING SYSTEM VALUE" if identity else "") +
            f" SELECT {head} FROM {stg} WHERE {_notnull(key_cols)} ON CONFLICT DO NOTHING RETURNING {keys}), "
            f"d AS (DELETE FROM {stg} s USING ins i WHERE {join} RETURNING 1) "
            f"INSERT INTO _c SELECT 'plain{sfx}', count(*) FROM d;\n",
            f"INSERT INTO _c SELECT 'left{sfx}', count(*) FROM {stg};\n"]


def skipped_predicate(plan, meta, bounds, skip, stop=None):
    """
    WHERE condition selecting the rows of the batches that are NOT loaded: the first `skip` batches and, when `stop` is given,
    every batch after the first `stop` (the loaded batches are skip+1 .. stop, 1-based). NULL-key rows belong to the first batch.
    """
    kc = plan["arbiter"]["cols"]
    total = len(bounds) + 1
    stop = total if not stop or stop > total else stop

    def bound(k):
        return "(" + ", ".join(f"{lit(v)}::{meta['columns'][c]['type']}" for c, v in zip(kc, bounds[k])) + ")"
    tup = f"({_key(kc)})"
    parts = []
    if skip:
        parts.append(f"(NOT ({_notnull(kc)}) OR {tup} < {bound(skip - 1)})")
    if stop < total:
        parts.append(f"({_notnull(kc)} AND {tup} >= {bound(stop - 1)})")
    return " OR ".join(parts) if parts else "FALSE"


def skipped_sql(plan, meta, bounds, skip, names, stop=None):
    """Counts the rows of the skipped batches; they are reported as `skipped` (counted as batch input, so the check holds)."""
    n = names.cnt
    pred = skipped_predicate(plan, meta, bounds, skip, stop)
    return (_HEADER + f"INSERT INTO {n} SELECT 'skipped', count(*) FROM {names.all} WHERE {pred};\n"
            f"INSERT INTO {n} SELECT 'bin|skipped', n FROM {n} WHERE k = 'skipped';\n")


# -----------------------------------------------------------------------------
# phase 3: one transaction per batch
# -----------------------------------------------------------------------------
def batch_predicate(plan, meta, bounds, i):
    """WHERE condition selecting batch `i` (0-based) of len(bounds) + 1 by key range. A key is never split across batches."""
    kc = plan["arbiter"]["cols"]
    tup = "(" + _key(kc) + ")"
    if not bounds:
        return "TRUE"

    def bound(vals):
        return "(" + ", ".join(f"{lit(v)}::{meta['columns'][c]['type']}" for c, v in zip(kc, vals)) + ")"
    nn = _notnull(kc)
    if i == 0:                                  # rows with a NULL key column never conflict: they are loaded with the first batch
        return f"(NOT ({nn}) OR {tup} < {bound(bounds[0])})"
    cond = f"{nn} AND {tup} >= {bound(bounds[i - 1])}"
    if i < len(bounds):
        cond += f" AND {tup} < {bound(bounds[i])}"
    return cond


def batch_sql(schema, table, header_cols, meta, plan, trigger_mode, names, bounds, i, total, work_mem, plain=False, order=()):
    """
    One batch: the rows of its key range -> last version per key -> alternate keys -> upsert -> counters -> COMMIT.
    plain=True: the batch rows are sorted by `order` and first inserted with INSERT ... ON CONFLICT DO NOTHING; only the rows that
    did not go in (clashes) are then probed and upserted.
    Counters / rejects are written to the committed tables inside the same transaction, so a rolled-back batch leaves none.
    """
    b = i + 1
    sfx = f"|b{b}"
    stg = names.stg
    tgt = f"{q(schema)}.{q(table)}"
    cols = meta["columns"]
    off, on = _trigger_off_on(schema, table, meta, trigger_mode)
    arb = plan["arbiter"]
    head, tail = names.create()
    s = []
    add = s.append

    def mark(text):
        add(mark_sql(f"batch {b}/{total}: {text}"))
    add(_HEADER + "BEGIN;\n" + off + f"SET LOCAL work_mem = '{work_mem}';\n" + MARK_SQL)
    add("CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
        "CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n")
    sort = (" ORDER BY " + ", ".join(q(c) for c in order)) if plain and order else ""
    add(f"{head} {stg}{tail} AS SELECT * FROM {names.all} WHERE {batch_predicate(plan, meta, bounds, i)}{sort};\n"
        f"INSERT INTO _c SELECT 'bin{sfx}', count(*) FROM {stg};\n"
        f"ANALYZE {stg};\n")
    mark("rows selected" + (" and sorted by " + ", ".join(order) if sort else ""))

    def superseded(delete_sql, detail):
        # the rows are counted; only a sample keeps its data (a delta can supersede millions of rows)
        return (f"WITH d AS ({delete_sql} RETURNING s._row_no, s AS r), n AS (SELECT _row_no, r, row_number() OVER (ORDER BY _row_no) AS rn FROM d) "
                f"INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', {lit(detail)}, "
                f"CASE WHEN rn <= {DUP_SAMPLE_PER_BATCH} THEN to_jsonb(r) - '_row_no' END FROM n;\n")

    # older versions of a key (last row wins) ...
    kc = _key(arb["cols"])
    add(superseded(f"DELETE FROM {stg} s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY {kc} "
                   f"ORDER BY _row_no DESC) AS rn FROM {stg} WHERE {_notnull(arb['cols'])}) w WHERE rn > 1) l "
                   "WHERE s._row_no = l._row_no",
                   f"key {arb['name']} ({','.join(arb['cols'])})"))
    # ... and, inside this batch, the older rows of every alternate-key value (last row wins; one key after the other, a loser
    # of an earlier key no longer takes part in the next). Rows of OTHER batches are handled by the probe against the table below.
    for key in plan["alt_keys"]:
        add(superseded(f"DELETE FROM {stg} s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "
                       f"{_key(key['cols'])} ORDER BY _row_no DESC) AS rn FROM {stg} WHERE {_notnull(key['cols'])}) w WHERE rn > 1) l "
                       "WHERE s._row_no = l._row_no",
                       f"key {key['name']} ({','.join(key['cols'])})"))
    mark("duplicates inside the file")

    # plain insert: the rows that are new go in first (a clash only skips that row); the rest continues below
    if plain:
        for stmt in plain_insert_statements(tgt, header_cols, plan["identity"], stg, sfx, arb["cols"]):
            add(stmt)
        mark("plain insert")

    # alternate keys already used by a DIFFERENT row of the table
    if plan["alt_keys"]:
        a_cols = arb["cols"]
        add(probe_guard_begin())
        for key in plan["alt_keys"]:
            join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key["cols"])
            diff = (f"({', '.join('t.' + q(c) for c in a_cols)}) IS DISTINCT FROM ({', '.join('s.' + q(c) for c in a_cols)})")
            add(plan_notice_sql(f"alternate key {key['name']} (batch {b})", f"SELECT 1 FROM {stg} s JOIN {tgt} t ON {join} WHERE {diff}"))
            add("INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', "
                f"{lit('key ' + key['name'] + ' (' + ','.join(key['cols']) + ') is used by another row')}, to_jsonb(s) - '_row_no' "
                f"FROM {stg} s JOIN {tgt} t ON {join} WHERE {diff};\n")
            mark(f"alternate key probe {key['name']}")
        add(probe_guard_end())
        add(f"DELETE FROM {stg} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no AND r.reason <> 'DUP_IN_FILE');\n")

    add(f"INSERT INTO _c SELECT 'rejected{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE';\n"
        f"INSERT INTO _c SELECT 'dup{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE';\n"
        "INSERT INTO _c SELECT 'dupkey|' || detail || '" + sfx + "', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE' GROUP BY detail;\n"
        f"INSERT INTO _c SELECT 'staged{sfx}', count(*) FROM {stg};\n")
    for stmt in upsert_statements(tgt, header_cols, cols, arb, plan["present"], plan["identity"], stg=stg, sfx=sfx,
                                  existing=names.existing, names=names):
        add(stmt)
    if plain:   # rows inserted by the plain pass count as inserted too
        add(f"UPDATE _c SET n = n + (SELECT n FROM _c WHERE k = 'plain{sfx}') WHERE k = 'inserted{sfx}';\n")
    add(f"DROP TABLE {stg};\n")
    mark("probe + upsert of the rows left" if plain else "upsert")
    add(f"INSERT INTO {names.cnt} SELECT k, n FROM _c;\n"
        f"INSERT INTO {names.rejp} SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE';\n"
        f"INSERT INTO {names.rejp} SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {DUP_SAMPLE_PER_BATCH};\n")
    add("SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c "
        "WHERE split_part(k, '|', 1) NOT IN ('lo', 'dupkey') GROUP BY 1) x;\n")
    add(on + "COMMIT;\n")
    return "".join(s)


# -----------------------------------------------------------------------------
# phase 4: row-count check, rejects, load_log, drop
# -----------------------------------------------------------------------------
def finish_sql(schema, table, uri, names, max_rejects, log_sql):
    cnt, rejp = names.cnt, names.rejp
    counts = ("SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn "
              f"FROM {cnt} WHERE split_part(k, '|', 1) NOT IN ('lo', 'dupkey') GROUP BY 1) x;\n")
    summary = ("SELECT '@@REJ_BEGIN@@';\n"
               "SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) FROM ("
               f"SELECT reason, detail, count(*) AS n FROM {rejp} WHERE reason <> 'DUP_IN_FILE' GROUP BY 1, 2 UNION ALL "
               f"SELECT 'DUP_IN_FILE', split_part(k, '|', 2), sum(n) FROM {cnt} WHERE split_part(k, '|', 1) = 'dupkey' GROUP BY 1, 2 "
               "ORDER BY 3 DESC LIMIT 200) g;\n"
               "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
               f"FROM (SELECT * FROM {rejp} WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED}) a;\n"
               "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
               f"FROM (SELECT * FROM {rejp} WHERE reason = 'DUP_IN_FILE' AND row_data IS NOT NULL ORDER BY row_no LIMIT {MAX_DUP_ROWS_PRINTED}) a;\n")
    return (_HEADER + "BEGIN;\n"
            "DO $$ DECLARE raw_n bigint; acc bigint; b_in bigint; t_all bigint; BEGIN "
            f"SELECT sum(n) INTO raw_n FROM {cnt} WHERE split_part(k, '|', 1) = 'raw'; "
            f"SELECT sum(n) INTO acc FROM {cnt} WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup', 'skipped'); "
            "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
            "(inserted + updated + unchanged + rejected + duplicates + skipped)', raw_n, acc; END IF; "
            f"SELECT coalesce(sum(n), 0) INTO b_in FROM {cnt} WHERE split_part(k, '|', 1) = 'bin'; "
            f"SELECT coalesce(sum(n), 0) INTO t_all FROM {cnt} WHERE split_part(k, '|', 1) = 'toall'; "
            "IF b_in <> t_all THEN RAISE EXCEPTION 'Batch check failed: % staged rows but % reached a batch', t_all, b_in; END IF; END $$;\n"
            + counts + summary + max_rejects_sql(max_rejects, cnt, rejp) +
            f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n"
            f"INSERT INTO {REJECT_TABLE} (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
            f"SELECT {lit(uri)}, {lit(schema)}, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM {rejp};\n"
            + cleanup_sql(names) + log_sql + "\nCOMMIT;\n")


# -----------------------------------------------------------------------------
# the orchestrator
# -----------------------------------------------------------------------------
def run_delta_load(*, uri, schema, table, header_cols, meta, plan, trigger_mode, max_rejects, log_sql, argv, chunk_rows,
                   batch_rows, options, label, log, on_chunk=None, work_mem=None, plain_insert=False, skip_batches=0, stop_after_batches=0):
    """
    Runs the four phases (see the module docstring). Returns the CompletedProcess of the step that ended the load: the finishing
    script on success (its stdout carries the counts / reject echo), otherwise the step that failed (stderr gets a note about the
    batches that were already committed). The staging tables are always dropped before returning.
    """
    work_mem = work_mem or delta_work_mem()
    names = delta_names(uri, schema, table)

    def run(script, what, notice_prefix=""):
        def attempt():
            return run_psql_script_stream(iter([script]), options=options,
                                          on_notice=lambda t: log.info(f"{label}: {notice_prefix}{t}"),
                                          stall_after=stall_seconds(), on_stall=lambda idle: log_stall(log, f"{label} {what}", idle))
        return run_load_with_retries(attempt, label=f"{label} {what}", log=log)

    def drop_staging():
        try:
            run_psql(cleanup_sql(names))
        except Exception as e:  # noqa: BLE001 - leftovers are replaced by the next run of this file
            log.warning(f"{label}: could not drop the delta staging tables ({e}); the next load of this file replaces them")

    def stop(res, note=""):
        if note:
            res.stderr = f"{(res.stderr or '').rstrip()}\n{note}"
        drop_staging()
        return res

    try:
        run_psql(cleanup_sql(names))                                    # leftovers of an earlier, interrupted load of this file
        log.info(f"{label}: delta mode - staging every valid row of the file, then loading batches of {batch_rows:,} rows "
                 f"(the last version of a key wins)")

        def stage_attempt():
            return run_psql_script_stream(
                chunked_script(phase1_prologue(header_cols, meta, names), copy_from_stdin(header_cols, names),
                               lambda ci: phase1_chunk(schema, table, header_cols, meta, plan, ci, names),
                               phase1_epilogue(max_rejects, names), argv, chunk_rows, on_chunk=on_chunk),
                options=options, on_notice=lambda t: log.info(f"{label}: {t}"),
                stall_after=stall_seconds(), on_stall=lambda idle: log_stall(log, f"{label} staging", idle))
        res = run_load_with_retries(stage_attempt, label=f"{label} staging", log=log)
        if res.returncode != 0:
            return stop(res)
        phase1_out = res.stdout

        res = run(prepare_sql(plan, names, batch_rows, work_mem), "prepare")
        if res.returncode != 0:
            res.stdout = phase1_out + (res.stdout or "")
            return stop(res)
        n_all, bounds = parse_prepare(res.stdout)
        total = len(bounds) + 1
        log.info(f"{label}: {n_all:,} rows staged; {total} batch(es)")

        order = ()
        if plain_insert:
            order = insert_order(plan, header_cols, partition_columns(schema, table))
            log.info(f"{label}: plain insert mode - every batch inserts its rows sorted by {', '.join(order)} with ON CONFLICT "
                     f"DO NOTHING; only the rows that clash are probed and upserted")
        n_skip = 0
        last = total if not stop_after_batches or stop_after_batches >= total else stop_after_batches     # last batch to load (1-based)
        if skip_batches >= last:
            what = (f"--skip-batches {skip_batches} with --stop-after-batches {stop_after_batches}" if stop_after_batches
                    else f"--skip-batches {skip_batches}")
            return stop(subprocess.CompletedProcess([], 1, "", f"{what}: the file has only {total} batch(es) (of {batch_rows:,} rows); "
                                                               f"nothing would be left to load"))
        if skip_batches or last < total:
            res = run(skipped_sql(plan, meta, bounds, skip_batches, names, last), "count skipped batches")
            if res.returncode != 0:
                return stop(res)
            n_skip = int(run_psql(f"SELECT n FROM {names.cnt} WHERE k = 'skipped'", tuples_only=True, unaligned=True) or 0)
            if skip_batches:
                log.info(f"{label}: skipping batches 1-{skip_batches} of {total}: assumed committed by an earlier run of this file, "
                         f"not loaded and not checked again")
            if last < total:
                log.warning(f"{label}: PARTIAL LOAD - only batches {skip_batches + 1}-{last} of {total} are loaded (--stop-after-batches "
                            f"{stop_after_batches}); batches {last + 1}-{total} are not loaded. The file is recorded as loaded: load "
                            f"the rest later with --skip-batches {last}")
            log.info(f"{label}: {n_skip:,} rows are in batches that this run does not load")

        modes = {"plain insert": 0, "probe + upsert": 0}
        t_batches, rows_done = time.time(), 0
        for i in range(skip_batches, last):
            res = run(batch_sql(schema, table, header_cols, meta, plan, trigger_mode, names, bounds, i, total, work_mem,
                                plain=plain_insert, order=order), f"batch {i + 1}/{total}" + (" (plain insert)" if plain_insert else ""))
            if res.returncode != 0:
                note = (f"Delta load stopped in batch {i + 1} of {total}: {i} batch(es) are already committed in {schema}.{table}; "
                        f"the file is not marked as loaded - load it again to reload it from the start (upserts are idempotent).")
                return stop(res, note)
            c = parse_output(res.stdout)[0]
            how = "probe + upsert"
            if plain_insert:
                how = (f"plain insert, {c.get('left', 0):,} rows left for probe + upsert" if c.get("left") else "plain insert")
            modes["plain insert" if how.startswith("plain") else how] += 1
            log.info(f"{label}: batch {i + 1}/{total} committed ({how}) - {c.get('bin', 0):,} rows: {c.get('inserted', 0):,} inserted, "
                     f"{c.get('updated', 0):,} updated, {c.get('unchanged', 0):,} unchanged, {c.get('rejected', 0):,} rejected, "
                     f"{c.get('dup', 0):,} superseded/duplicate")
            rows_done += c.get("bin", 0)
            log.info(f"{label}: {eta_text(i + 1 - skip_batches, last - skip_batches, time.time() - t_batches, rows_done, n_all - n_skip)}")

        res = run(finish_sql(schema, table, uri, names, max_rejects, log_sql), "finish")
        if res.returncode != 0:
            return stop(res, f"All {total} batch(es) are committed in {schema}.{table}, but the final check failed; the file is not "
                             f"marked as loaded - load it again.")
        res.batches = total
        res.batch_modes = {**{k: v for k, v in modes.items() if v}, **({"skipped": skip_batches + (total - last)} if skip_batches or last < total else {})}
        log.info(f"{label}: batches by mode - " + ", ".join(f"{k}: {v}" for k, v in res.batch_modes.items()))
        return res
    except BaseException:
        drop_staging()
        raise
