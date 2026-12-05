#!/usr/bin/env python3
"""
sweep_loadpipe.py - building blocks shared by the Oracle (Step 06) and VSAM (Step 06) staged loaders.

Both tracks load a file in ONE transaction through temporary tables (raw text -> validated -> typed -> upsert),
report bad rows in sweep_ctl.load_rejects and reconcile the row counts. This module holds the parts that are
identical: the reject table, trigger handling probe, output markers, and the "update only rows that differ" upsert.
"""
import itertools
import json
import os
import subprocess
import tempfile
import threading

from sweep_common import CTL_SCHEMA, lit, q, query_db_dicts, run_psql
from sweep_platform import group_popen_kwargs, kill_process_group

REJECT_TABLE = f"{CTL_SCHEMA}.load_rejects"
MAX_REJECT_ROWS_PRINTED = 1000       # rejected rows echoed back per file (and stored when the file fails)
MAX_DUP_ROWS_PRINTED = 200
TEXT_TYPES = ("text", "character varying")                  # unbounded text needs no validation / cast

# A staged table is never auto-analysed, so the planner has no statistics for it and prefers hash / merge joins that read the
# WHOLE target (or FK parent) and spill to the instance's local pgsql_tmp. The key, alternate-key and FK probes therefore run
# inside probe_guard_begin / probe_guard_end (nested loops through the target's index, temp files capped) after one ANALYZE of
# the staged table per chunk. Same setting name as in the sweep v7 repo.
ALT_KEY_TEMP_LIMIT_GB = int(os.getenv("SWEEP_ALT_KEY_TEMP_LIMIT_GB", "100") or 0)      # 0 = no cap


def probe_guard_begin(temp_limit_gb=None):
    """
    SQL that makes the probes that follow use the target's index: hash / merge joins and sequential scans off (transaction-local; a
    partition that looks empty or small to the planner must not be scanned in full for every staged row) and a cap on
    temporary files. The cap needs a privilege some managed-service accounts lack: failures are swallowed (the DO block's
    subtransaction keeps the load's transaction alive); the cap can then be set in the parameter group instead.
    """
    gb = ALT_KEY_TEMP_LIMIT_GB if temp_limit_gb is None else int(temp_limit_gb)
    sql = "SET LOCAL enable_hashjoin = off;\nSET LOCAL enable_mergejoin = off;\nSET LOCAL enable_seqscan = off;\n"
    if gb > 0:
        sql += ("DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); "
                f"PERFORM set_config('temp_file_limit', '{gb * 1024 * 1024}', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;\n")
    return sql


def probe_guard_end(temp_limit_gb=None):
    """Restores the planner settings and the temp-file cap that probe_guard_begin changed (to the value that was in force)."""
    gb = ALT_KEY_TEMP_LIMIT_GB if temp_limit_gb is None else int(temp_limit_gb)
    sql = "SET LOCAL enable_hashjoin TO DEFAULT;\nSET LOCAL enable_mergejoin TO DEFAULT;\nSET LOCAL enable_seqscan TO DEFAULT;\n"
    if gb > 0:
        sql += ("DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); "
                "EXCEPTION WHEN OTHERS THEN NULL; END $$;\n")
    return sql


REJECT_TABLE_DDL = f"""
CREATE TABLE IF NOT EXISTS {REJECT_TABLE} (
    id            bigserial PRIMARY KEY,
    uri           text NOT NULL,
    target_schema text,
    target_table  text,
    row_no        bigint,
    reason        text NOT NULL,
    detail        text,
    row_data      jsonb,
    file_status   text DEFAULT 'LOADED',
    rejected_at   timestamptz DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_sweep_load_rejects_uri ON {REJECT_TABLE} (uri);
"""


def ensure_reject_table():
    run_psql(REJECT_TABLE_DDL)


# -----------------------------------------------------------------------------
# Where the BIG staging tables live: TEMP (instance-local disk) or UNLOGGED tables in sweep_stage (cluster volume)
# -----------------------------------------------------------------------------
# A temp table is a file on the instance's small LOCAL disk, and PostgreSQL deletes the file of a dropped or
# truncated table only at COMMIT - so inside one transaction per file the staging of ALL chunks sits on that disk at
# the same time (chunking bounds memory and sort work, not local disk). Big loads therefore stage in UNLOGGED tables
# in the schema `sweep_stage`: on Aurora they live on the auto-growing cluster volume and write no WAL. They are
# created inside the file's transaction, so a failure rolls them back and a success drops them.
STAGE_SCHEMA = "sweep_stage"
STAGING_MODES = ("auto", "cluster", "temp")
DEFAULT_STAGING_MIN_MB = 256
_TOKEN_COUNTER = itertools.count(1)
_TOKEN_LOCK = threading.Lock()


def new_stage_token():
    """Short (8 characters), unique per load: process id + a counter."""
    with _TOKEN_LOCK:
        n = next(_TOKEN_COUNTER)
    return f"{os.getpid() & 0xffff:04x}{n & 0xffff:04x}"


class StageNames:
    """
    Names (and CREATE syntax) of the big staging tables of ONE load.
      temp    : "_raw", "_stg", "_existing", "_raw3", "_s3", "_ex3"   (byte-identical SQL to the pre-5.6 code)
      cluster : "sweep_stage"."_raw_<token>" ... created as UNLOGGED tables, dropped explicitly before the COMMIT
    The small tables (_c, _rej, _route) always stay TEMP and are not handled here.
    """

    def __init__(self, mode="temp", token=None):
        if mode not in ("temp", "cluster"):
            raise ValueError(f"staging mode must be 'temp' or 'cluster', not {mode!r}")
        self.mode = mode
        self.token = token or (new_stage_token() if mode == "cluster" else "")

    @property
    def cluster(self):
        return self.mode == "cluster"

    def _n(self, base):
        return base if not self.cluster else f"{q(STAGE_SCHEMA)}.{q(f'{base}_{self.token}')}"

    raw = property(lambda self: self._n("_raw"))
    stg = property(lambda self: self._n("_stg"))
    existing = property(lambda self: self._n("_existing"))
    # delta (batched) loads only - committed tables that live across the batch transactions (cluster mode)
    all = property(lambda self: self._n("_all"))            # every valid row of the file, typed, with its record number
    cnt = property(lambda self: self._n("_cnt"))            # counters written by the committed phases / batches
    rejp = property(lambda self: self._n("_rejp"))          # rejected rows of the committed phases / batches
    fin = property(lambda self: self._n("_fin"))            # last version of every key (alternate-key pre-pass)
    akd = property(lambda self: self._n("_akd"))            # rows that lose an alternate-key duplicate (pre-pass result)

    def raw_i(self, i):
        return self._n(f"_raw{i}")

    def s_i(self, i):
        return self._n(f"_s{i}")

    def existing_i(self, i):
        return self._n(f"_ex{i}")

    def delta_names(self):
        return (self.raw, self.stg, self.existing, self.all, self.cnt, self.rejp, self.fin, self.akd)

    def create(self):
        """(head, tail): `{head} <name> (...){tail}` / `{head} <name>{tail} AS SELECT ...`."""
        if self.cluster:
            return "CREATE UNLOGGED TABLE", ""            # ON COMMIT is not allowed for non-temp tables
        return "CREATE TEMP TABLE", " ON COMMIT DROP"

    def drop_sql(self, *names):
        """
        Explicit DROP of the cluster tables at the END of the transaction (before COMMIT); nothing in temp mode.
        Without arguments: the Oracle set (raw, stg, existing); VSAM passes its per-file names.
        """
        if not self.cluster:
            return ""
        names = names or (self.raw, self.stg, self.existing)
        return f"DROP TABLE IF EXISTS {', '.join(names)};\n"


def staging_settings(flag_mode=None, flag_min_mb=None, env=None):
    """(mode, min_mb) - the command-line flag wins over SWEEP_STAGING / SWEEP_STAGING_MIN_MB, which win over the default."""
    env = os.environ if env is None else env
    mode = (flag_mode or env.get("SWEEP_STAGING") or "auto").strip().lower()
    if mode not in STAGING_MODES:
        raise ValueError(f"staging must be one of {', '.join(STAGING_MODES)} (got {mode!r})")
    raw_min = flag_min_mb if flag_min_mb is not None else (env.get("SWEEP_STAGING_MIN_MB") or DEFAULT_STAGING_MIN_MB)
    try:
        min_mb = float(raw_min)
    except (TypeError, ValueError):
        raise ValueError(f"staging minimum size must be a number of MB (got {raw_min!r})")
    return mode, min_mb


def choose_staging(mode, min_mb, size_mb):
    """('temp' | 'cluster', reason) for one load of `size_mb` (compressed MB; the SUM of the group's files for VSAM)."""
    if mode == "temp":
        return "temp", "forced by --staging temp"
    if mode == "cluster":
        return "cluster", "forced by --staging cluster"
    if size_mb >= min_mb:
        return "cluster", f"{size_mb:,.0f} MB >= {min_mb:,.0f} MB"
    return "temp", f"{size_mb:,.0f} MB < {min_mb:,.0f} MB"


def stage_schema_needed(mode, min_mb, sizes_mb):
    """True when at least one load of this run can use cluster staging."""
    return mode == "cluster" or (mode == "auto" and any(s >= min_mb for s in sizes_mb))


def ensure_stage_schema():
    """
    CREATE SCHEMA IF NOT EXISTS sweep_stage (once per run) and check that the loading role may use it. Raises
    RuntimeError with a clear message otherwise.
    """
    howto = (f"create it once as a privileged user: CREATE SCHEMA {STAGE_SCHEMA}; and give the loading role access: "
             f"GRANT USAGE, CREATE ON SCHEMA {STAGE_SCHEMA} TO <loading role>; - or load with --staging temp "
             f"(staging on the instance's local disk).")
    try:
        run_psql(f"CREATE SCHEMA IF NOT EXISTS {q(STAGE_SCHEMA)};")
    except RuntimeError as e:
        raise RuntimeError(f"Cannot create the staging schema {STAGE_SCHEMA}: {str(e).splitlines()[-1][:200]}. To fix: {howto}")
    ok = run_psql(f"SELECT has_schema_privilege(current_user, {lit(STAGE_SCHEMA)}, 'USAGE') "
                  f"AND has_schema_privilege(current_user, {lit(STAGE_SCHEMA)}, 'CREATE')", tuples_only=True, unaligned=True)
    if ok.strip().lower() not in ("t", "true"):
        raise RuntimeError(f"The loading role has no USAGE and CREATE on schema {STAGE_SCHEMA}. To fix: {howto}")


# -----------------------------------------------------------------------------
# Catalog metadata of a target table
# -----------------------------------------------------------------------------
def load_table_meta(schema, table):
    """
    Columns, unique keys, CHECK / FK constraints and enabled user triggers of schema.table (used by the staged
    path), plus ALL indexes and ALL non-internal triggers (`indexes`, `all_triggers`; for a partitioned table they
    include those of every partition) which decide whether the table is "bare" enough for --fast-bulk.
    """
    reg = f"to_regclass({lit(q(schema) + '.' + q(table))})"
    cols = query_db_dicts(
        f"SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull AS notnull, "
        f"a.atthasdef AS hasdef, a.attidentity AS identity, a.attgenerated AS generated "
        f"FROM pg_attribute a WHERE a.attrelid = {reg} AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")
    keys = query_db_dicts(
        f"SELECT c.relname AS name, i.indisprimary AS is_primary, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum) AS cols "
        f"FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        f"WHERE i.indrelid = {reg} AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL "
        f"ORDER BY i.indisprimary DESC, c.relname")
    checks = query_db_dicts(
        f"SELECT conname AS name, pg_get_expr(conbin, conrelid) AS expr, "
        f"(SELECT string_agg(a.attname, ',') FROM pg_attribute a WHERE a.attrelid = conrelid AND a.attnum = ANY(conkey)) AS cols "
        f"FROM pg_constraint WHERE conrelid = {reg} AND contype = 'c' ORDER BY conname")
    fks = query_db_dicts(
        f"SELECT conname AS name, confrelid::regclass::text AS parent, confrelid = conrelid AS self_ref, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY u.ord) FROM unnest(conkey) WITH ORDINALITY u(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = conrelid AND a.attnum = u.attnum) AS cols, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY u.ord) FROM unnest(confkey) WITH ORDINALITY u(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = confrelid AND a.attnum = u.attnum) AS parent_cols, "
        # the parent has a valid, non-partial, non-expression UNIQUE index whose key columns are exactly the referenced columns
        f"EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = confrelid AND i.indisunique AND i.indisvalid "
        f" AND i.indpred IS NULL AND i.indexprs IS NULL AND "
        f" (SELECT array_agg(k ORDER BY k) FROM unnest(i.indkey::int2[]) WITH ORDINALITY u(k, o) WHERE o <= i.indnkeyatts) "
        f"  = (SELECT array_agg(c ORDER BY c) FROM unnest(confkey) c)) AS parent_indexed "
        f"FROM pg_constraint WHERE conrelid = {reg} AND contype = 'f' ORDER BY conname")
    triggers = query_db_dicts(
        f"SELECT tgname AS name FROM pg_trigger WHERE tgrelid = {reg} AND NOT tgisinternal AND tgenabled = 'O' ORDER BY tgname")
    tree = f"SELECT {reg}::oid UNION SELECT relid FROM pg_partition_tree({reg})"     # the table + all its partitions (if any)
    indexes = query_db_dicts(
        f"SELECT ic.relname AS name, c.relname AS on_table, i.indisprimary AS pk, i.indisunique AS uniq, "
        f"i.indisvalid AS valid, i.indpred IS NOT NULL AS partial, i.indexprs IS NOT NULL AS expr, "
        f"EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid AND k.contype IN ('p', 'u')) AS by_constraint "
        f"FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_class c ON c.oid = i.indrelid "
        f"WHERE i.indrelid IN ({tree}) ORDER BY i.indisprimary DESC, i.indisunique DESC, c.relname, ic.relname")
    all_triggers = query_db_dicts(
        f"SELECT t.tgname AS name, c.relname AS on_table, t.tgenabled AS enabled FROM pg_trigger t "
        f"JOIN pg_class c ON c.oid = t.tgrelid WHERE NOT t.tgisinternal AND t.tgrelid IN ({tree}) "
        f"ORDER BY c.relname, t.tgname")
    flag = lambda v: str(v).strip().lower() in ("t", "true", "1")
    return {
        "table": table,
        "columns": {c["name"]: {"type": c["type"], "notnull": flag(c["notnull"]), "hasdef": flag(c["hasdef"]),
                                "identity": c["identity"], "generated": c["generated"]} for c in cols},
        "keys": [{"name": k["name"], "primary": flag(k["is_primary"]), "cols": k["cols"].split(",")} for k in keys if k["cols"]],
        "checks": [{"name": c["name"], "expr": c["expr"], "cols": (c["cols"] or "").split(",") if c["cols"] else []} for c in checks],
        "fks": [{"name": f["name"], "parent": f["parent"], "self_ref": flag(f["self_ref"]),
                 "cols": f["cols"].split(","), "parent_cols": f["parent_cols"].split(","),
                 "parent_indexed": flag(f["parent_indexed"])} for f in fks if f["cols"]],
        "triggers": [t["name"] for t in triggers],
        "indexes": [{"name": i["name"], "table": i["on_table"], "primary": flag(i["pk"]), "unique": flag(i["uniq"]),
                     "valid": flag(i["valid"]), "partial": flag(i["partial"]), "expr": flag(i["expr"]),
                     "constraint": flag(i["by_constraint"])} for i in indexes],
        "all_triggers": [{"name": t["name"], "table": t["on_table"], "enabled": t["enabled"] != "D"} for t in all_triggers],
    }


def probe_trigger_mode():
    """'replica' when this database user may SET session_replication_role, otherwise 'disable'."""
    try:
        run_psql("BEGIN;\nSET LOCAL session_replication_role = replica;\nROLLBACK;")
        return "replica"
    except RuntimeError:
        return "disable"


def _cmp(expr, type_name):
    """Comparison operand: types without an equality operator (json, xml) are compared as text."""
    return f"{expr}::text" if type_name in ("json", "xml") or type_name.startswith("point") else expr


def upsert_statements(tgt, header_cols, cols, arbiter, present, identity, stg="_stg", where="", sfx="", existing="_existing",
                      names=None):
    """
    SQL statements that apply the staged rows `stg` to `tgt`:
      INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)
    and record 'inserted' / 'updated' / 'unchanged' (keys suffixed with `sfx`) in the temp table _c(k, n).
    `where` restricts the staged rows (e.g. one destination schema). Columns that come FROM the file (modifieddate /
    modifiedby included) are source data and count as a change; audit values the tool sets itself are not compared.
    Inserts and updates are told apart by which staged keys existed BEFORE the statement (RETURNING xmax would not
    work on partitioned tables). `names` (StageNames) decides whether the helper table `existing` is TEMP or UNLOGGED.
    """
    out = []
    head = ", ".join(q(c) for c in header_cols)
    ins_cols = f"INSERT INTO {tgt} AS t ({head})" + (" OVERRIDING SYSTEM VALUE" if identity else "")
    select = f"SELECT {head} FROM {stg} AS s {where}"
    on_conflict = ""
    if arbiter:
        a_set = set(arbiter["cols"])
        upd = [c for c in header_cols if c not in a_set and cols[c]["identity"] != "a"]
        sets = [f"{q(c)} = EXCLUDED.{q(c)}" for c in upd]
        # triggers are off, so set the audit columns the audit trigger would have set on an update
        if "modifiedby" in cols and "modifiedby" not in present:
            sets.append('"modifiedby" = CURRENT_USER')
        if "modifieddate" in cols and "modifieddate" not in present:
            sets.append('"modifieddate" = CURRENT_TIMESTAMP')
        arb_list = ", ".join(q(c) for c in arbiter["cols"])
        if upd:
            old = ", ".join(_cmp(f"t.{q(c)}", cols[c]["type"]) for c in upd)
            new = ", ".join(_cmp(f"EXCLUDED.{q(c)}", cols[c]["type"]) for c in upd)
            on_conflict = (f" ON CONFLICT ({arb_list}) DO UPDATE SET {', '.join(sets)} "
                           f"WHERE ({old}) IS DISTINCT FROM ({new})")
        else:
            on_conflict = f" ON CONFLICT ({arb_list}) DO NOTHING"
        key_join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in arbiter["cols"])
        head_sql, tail_sql = (names or StageNames("temp")).create()
        # the semi-join against the target runs through its primary-key index (guard around this statement only; the
        # INSERT ... ON CONFLICT below is an index operation already)
        out.append(probe_guard_begin()
                   + f"{head_sql} {existing}{tail_sql} AS SELECT {', '.join('s.' + q(c) for c in arbiter['cols'])} "
                   f"FROM {stg} s {where} {'AND' if where else 'WHERE'} EXISTS (SELECT 1 FROM {tgt} t WHERE {key_join});\n"
                   + probe_guard_end())
        ret = ", ".join(q(c) for c in arbiter["cols"])
        e_join = " AND ".join(f"i.{q(c)} = e.{q(c)}" for c in arbiter["cols"])
        e_first = q(arbiter["cols"][0])
        out.append(f"WITH ins AS ({ins_cols} {select}{on_conflict} RETURNING {ret}), "
                   f"x AS (SELECT count(*) AS tot, count(e.{e_first}) AS upd FROM ins i LEFT JOIN {existing} e ON {e_join}) "
                   f"INSERT INTO _c SELECT 'inserted{sfx}', tot - upd FROM x UNION ALL SELECT 'updated{sfx}', upd FROM x;\n")
        out.append(f"DROP TABLE {existing};\n")
    else:
        out.append(f"WITH ins AS ({ins_cols} {select} RETURNING 1) "
                   f"INSERT INTO _c SELECT 'inserted{sfx}', count(*) FROM ins UNION ALL SELECT 'updated{sfx}', 0;\n")
    out.append(f"INSERT INTO _c SELECT 'unchanged{sfx}', (SELECT n FROM _c WHERE k = 'staged{sfx}') - "
               f"(SELECT sum(n) FROM _c WHERE k IN ('inserted{sfx}', 'updated{sfx}'));\n")
    return out


def parse_output(stdout):
    """
    Counts (last @@COUNTS@@ wins), reject summary and sample rows echoed by the staged script. A chunked load echoes
    after every chunk: @@REJ_BEGIN@@ starts a fresh (cumulative) summary and repeated sample rows are kept once.
    """
    counts, summary, rows, seen = {}, [], [], set()
    for line in (stdout or "").splitlines():
        if line.startswith("@@COUNTS@@"):
            counts = {k: int(v) for k, v in json.loads(line[10:]).items()}
        elif line.startswith("@@REJ_BEGIN@@"):
            summary = []
        elif line.startswith("@@REJ_SUMMARY@@"):
            summary.append(json.loads(line[15:]))
        elif line.startswith("@@REJ_ROW@@"):
            r = json.loads(line[11:])
            key = (r.get("f"), r.get("row_no"), r.get("reason"), r.get("detail"))
            if key not in seen:
                seen.add(key)
                rows.append(r)
    return counts, summary, rows


def persist_failed_file_rejects(uri, schema, table, rows):
    """When a file fails (e.g. too many rejects) its transaction rolled back; keep the reject sample for review."""
    if not rows:
        return
    values = ",\n".join(
        f"({lit(uri)}, {lit(schema)}, {lit(table)}, {int(r['row_no'])}, {lit(r['reason'])}, {lit(r.get('detail'))}, "
        f"{lit(json.dumps(r.get('row')))}::jsonb, 'FILE_FAILED')" for r in rows)
    run_psql(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n"
             f"INSERT INTO {REJECT_TABLE} (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
             f"VALUES {values};")


# -----------------------------------------------------------------------------
# Chunked loads: feed the file through the psql script in blocks of N records
# -----------------------------------------------------------------------------
def csv_chunks(stream, chunk_rows, flush_bytes=4 << 20):
    """
    Splits a CSV byte stream (header first) into chunks of `chunk_rows` records. Yields ("data", bytes) pieces and
    ("end", records) when a chunk is complete. A record may span lines (quoted newlines): a line ends a record
    only when the number of double quotes seen since the record started is even.
    """
    buf, size, rows, quotes, header_done = [], 0, 0, 0, False

    def take():
        nonlocal buf, size
        data = b"".join(buf)
        buf, size = [], 0
        return data

    for line in iter(stream.readline, b""):
        quotes += line.count(b'"')
        if header_done:
            buf.append(line)
            size += len(line)
        if quotes & 1:                                     # inside a quoted field: the record continues
            if size >= flush_bytes:
                yield "data", take()
            continue
        quotes = 0
        if not header_done:                                # the header record is not data
            header_done = True
            continue
        rows += 1
        if rows >= chunk_rows:
            yield "data", take()
            yield "end", rows
            rows = 0
        elif size >= flush_bytes:
            yield "data", take()
    if buf:
        data = take()
        yield "data", data if data.endswith(b"\n") else data + b"\n"
    if rows or buf:
        yield "end", rows


def chunked_script(prologue, copy_stdin_sql, chunk_sql, epilogue, argv, chunk_rows, on_chunk=None):
    """
    Generator of script pieces for run_psql_script_stream: prologue, then for every chunk the \\copy command, its
    rows, the end marker and the chunk's SQL, finally the epilogue. If the source stream fails, it raises (the
    transaction rolls back and nothing is committed).
    """
    yield prologue
    with tempfile.TemporaryFile() as errf:
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=errf, **group_popen_kwargs())
        try:
            chunk, open_copy = 0, False
            for kind, payload in csv_chunks(proc.stdout, chunk_rows):
                if kind == "data":
                    if not open_copy:
                        yield copy_stdin_sql
                        open_copy = True
                    yield payload
                else:
                    chunk += 1
                    yield "\\.\n"
                    open_copy = False
                    yield chunk_sql(chunk)
                    if on_chunk:
                        on_chunk(chunk, payload)
            rc = proc.wait()
            if rc != 0:
                errf.seek(0)
                raise RuntimeError(f"source stream failed (exit {rc}): {errf.read().decode('utf-8', 'replace').strip()[:500]}")
        finally:
            if proc.poll() is None:
                kill_process_group(proc)
                proc.wait()
    yield epilogue
