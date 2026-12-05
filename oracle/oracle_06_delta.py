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
                       split: every version of a key lands in the same batch). With alternate unique keys, a pre-pass finds
                       - over the LAST version of every key, in hash slices that fit in memory - the rows that lose an
                       alternate-key duplicate, so the outcome does not depend on which batch a row falls in.
    phase 3  batches   one transaction per batch: take the batch rows, keep the last version of every key (the older ones are
                       counted as duplicates = "superseded"), drop the alternate-key losers, probe the alternate keys against
                       the target, upsert, COMMIT. A transient failure re-runs only that batch (an upsert is idempotent).
    phase 4  finish    row-count check over all phases, rejects + load_log row, staging dropped.

The file counts as loaded only after phase 4. A failure in phase 3 leaves the batches that already committed in the target
(re-running the file reloads it from the start; the result is the same). Rows read = inserted + updated + unchanged +
rejected + duplicates, as for every other load.
"""
import hashlib
import json
import os
import re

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
# phase 2: index, batch boundaries, alternate-key pre-pass
# -----------------------------------------------------------------------------
def alt_key_columns(plan):
    cols = []
    for key in plan["alt_keys"]:
        for c in key["cols"]:
            if c not in cols:
                cols.append(c)
    return cols


def prepare_sql(plan, names, batch_rows, work_mem):
    """Index + check + batch boundaries (+ the last version of every key when there are alternate keys). Prints @@ALL@@ / @@FIN@@ / @@BND@@."""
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
    if plan["alt_keys"]:
        ak = ", ".join(q(c) for c in alt_key_columns(plan))
        nn = _notnull(kc)
        s.append(f"CREATE UNLOGGED TABLE {names.fin} AS "
                 f"SELECT DISTINCT ON ({keys}) _row_no AS row_no, {ak} FROM {names.all} WHERE {nn} ORDER BY {keys}, _row_no DESC;\n"
                 f"INSERT INTO {names.fin} SELECT _row_no, {ak} FROM {names.all} WHERE NOT ({nn});\n"
                 f"ANALYZE {names.fin};\n"
                 f"CREATE UNLOGGED TABLE {names.akd} (row_no bigint PRIMARY KEY, ak int NOT NULL);\n"
                 f"SELECT '@@FIN@@' || count(*) FROM {names.fin};\n")
    return "".join(s)


def parse_prepare(stdout):
    """(rows in the delta table, rows of last versions or None, [boundary key values])"""
    n_all, n_fin, bounds = 0, None, []
    for line in (stdout or "").splitlines():
        if line.startswith("@@ALL@@"):
            n_all = int(line[7:])
        elif line.startswith("@@FIN@@"):
            n_fin = int(line[7:])
        elif line.startswith("@@BND@@"):
            bounds.append([str(v) for v in json.loads(line[7:])])
    return n_all, n_fin, bounds


def alt_prepass_sql(plan, names, slices, work_mem):
    """
    Among the LAST versions of the keys, every row that has a later row with the same value of an alternate key loses (last row
    wins, same rule as a normal load). One statement per hash slice of the alternate-key value, so the sort stays small.
    Alternate keys are handled in order; a loser of an earlier key no longer takes part in the next one.
    """
    s = [_HEADER, f"SET work_mem = '{work_mem}';\n", MARK_SQL]
    for i, key in enumerate(plan["alt_keys"]):
        kc = ", ".join(q(c) for c in key["cols"])
        for sl in range(slices):
            s.append(
                f"INSERT INTO {names.akd} SELECT row_no, {i} FROM (SELECT f.row_no, row_number() OVER (PARTITION BY {kc} "
                f"ORDER BY f.row_no DESC) AS rn FROM {names.fin} f WHERE {_notnull(key['cols'], 'f.')} "
                f"AND (hashtextextended(ROW({kc})::text, 0) & 2147483647) % {slices} = {sl} "
                f"AND NOT EXISTS (SELECT 1 FROM {names.akd} d WHERE d.row_no = f.row_no)) w WHERE rn > 1;\n")
            s.append(mark_sql(f"alternate-key pre-pass {key['name']}: slice {sl + 1}/{slices}"))
    s.append(f"SELECT '@@AKD@@' || count(*) FROM {names.akd};\n")
    return "".join(s)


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


def batch_sql(schema, table, header_cols, meta, plan, trigger_mode, names, bounds, i, total, work_mem):
    """
    One batch: the rows of its key range -> last version per key -> alternate keys -> upsert -> counters -> COMMIT.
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
    add(f"{head} {stg}{tail} AS SELECT * FROM {names.all} WHERE {batch_predicate(plan, meta, bounds, i)};\n"
        f"INSERT INTO _c SELECT 'bin{sfx}', count(*) FROM {stg};\n"
        f"ANALYZE {stg};\n")
    mark("rows selected")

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
    # ... and the rows that lose an alternate-key duplicate (decided by the pre-pass over the whole file)
    for idx, key in enumerate(plan["alt_keys"]):
        add(superseded(f"DELETE FROM {stg} s USING {names.akd} x WHERE s._row_no = x.row_no AND x.ak = {idx}",
                       f"key {key['name']} ({','.join(key['cols'])})"))
    mark("duplicates inside the file")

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
    add(f"DROP TABLE {stg};\n")
    mark("upsert")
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
            f"SELECT sum(n) INTO acc FROM {cnt} WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); "
            "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
            "(inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; "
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
                   batch_rows, options, label, log, on_chunk=None, work_mem=None):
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
        n_all, n_fin, bounds = parse_prepare(res.stdout)
        total = len(bounds) + 1
        log.info(f"{label}: {n_all:,} rows staged; {total} batch(es)" + (f"; {n_fin:,} distinct keys" if n_fin is not None else ""))

        if plan["alt_keys"] and n_fin:
            slices = max(1, -(-n_fin // batch_rows))
            res = run(alt_prepass_sql(plan, names, slices, work_mem), "alternate-key pre-pass")
            if res.returncode != 0:
                return stop(res)
            log.info(f"{label}: alternate-key pre-pass done - {next((l[7:] for l in res.stdout.splitlines() if l.startswith('@@AKD@@')), '0')} "
                     f"row(s) lose an alternate-key duplicate")

        for i in range(total):
            res = run(batch_sql(schema, table, header_cols, meta, plan, trigger_mode, names, bounds, i, total, work_mem), f"batch {i + 1}/{total}")
            if res.returncode != 0:
                note = (f"Delta load stopped in batch {i + 1} of {total}: {i} batch(es) are already committed in {schema}.{table}; "
                        f"the file is not marked as loaded - load it again to reload it from the start (upserts are idempotent).")
                return stop(res, note)
            c = parse_output(res.stdout)[0]
            log.info(f"{label}: batch {i + 1}/{total} committed - {c.get('bin', 0):,} rows: {c.get('inserted', 0):,} inserted, "
                     f"{c.get('updated', 0):,} updated, {c.get('unchanged', 0):,} unchanged, {c.get('rejected', 0):,} rejected, "
                     f"{c.get('dup', 0):,} superseded/duplicate")

        res = run(finish_sql(schema, table, uri, names, max_rejects, log_sql), "finish")
        if res.returncode != 0:
            return stop(res, f"All {total} batch(es) are committed in {schema}.{table}, but the final check failed; the file is not "
                             f"marked as loaded - load it again.")
        res.batches = total
        return res
    except BaseException:
        drop_staging()
        raise
