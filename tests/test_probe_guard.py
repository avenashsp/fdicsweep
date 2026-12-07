"""Index probes: statistics once per chunk, hash / merge joins off around the key / alternate-key / FK probes (no database)."""
import re

import pytest

import oracle.oracle_06_load_data as o6
import oracle.oracle_06_pipeline as pl
from sweep_loadpipe import StageNames, probe_guard_begin, probe_guard_end
from vsam.vsam_07_pipeline import build_unit_script

COLS = {c: {"type": t, "notnull": False, "hasdef": False, "identity": "", "generated": ""}
        for c, t in (("id", "integer"), ("code", "text"), ("ref", "integer"), ("v", "text"))}
HDR = ["id", "code", "ref", "v"]


def fk(name="fk_ref", indexed=True):
    return {"name": name, "parent": "s1.parent", "self_ref": False, "cols": ["ref"], "parent_cols": ["id"], "parent_indexed": indexed}


def meta(fks=(), alt=True, pk=True):
    keys = ([{"name": "t_pkey", "primary": True, "cols": ["id"]}] if pk else []) + ([{"name": "ak_code", "primary": False, "cols": ["code"]}] if alt else [])
    return {"table": "t", "columns": COLS, "keys": keys, "checks": [], "fks": list(fks), "triggers": [], "indexes": [], "all_triggers": []}


def chunk(m, ci=1, names=None):
    plan, problem = pl.plan_load(m, HDR)
    assert not problem
    return pl.staged_chunk("s1", "t", HDR, m, plan, 0, ci, names), plan


def guard_state(sql):
    """[(statement line, inside a guard?)] following the SET LOCAL enable_hashjoin lines."""
    state, out = False, []
    for line in sql.splitlines():
        if line.startswith("SET LOCAL enable_hashjoin = off"):
            state = True
        elif line.startswith("SET LOCAL enable_hashjoin TO DEFAULT"):
            state = False
        else:
            out.append((line, state))
    assert state is False                                                  # every guard is restored
    return out


def test_one_analyze_per_chunk_before_the_first_probe():
    sql, _ = chunk(meta([fk()]))
    assert sql.count("ANALYZE _stg;") == 1
    first_probe = min(sql.index("'FK_MISSING'"), sql.index("'ALT_KEY_CONFLICT'"))
    assert sql.index("ANALYZE _stg;") < first_probe
    assert sql.index("CREATE TEMP TABLE _stg") < sql.index("ANALYZE _stg;")           # after the typed staging table is built


def test_fk_alt_key_and_existing_probes_are_guarded_and_restored_after_each_group():
    sql, _ = chunk(meta([fk()]))
    state = guard_state(sql)
    for needle in ("'FK_MISSING'", "'ALT_KEY_CONFLICT'", "_existing"):
        stmts = [(ln, g) for ln, g in state if needle in ln and ln.startswith(("INSERT INTO _rej", "CREATE"))]
        assert stmts and all(g for _, g in stmts), needle
    # the statements around the groups run unguarded: the rejected-row DELETE and the INSERT ... ON CONFLICT itself
    assert all(not g for ln, g in state if ln.startswith("DELETE FROM") or "ON CONFLICT" in ln or ln.startswith("WITH d AS"))
    assert sql.count("SET LOCAL enable_hashjoin = off;") == sql.count("SET LOCAL enable_hashjoin TO DEFAULT;") == 3   # FK, alt key, _existing


def test_an_fk_without_a_parent_index_is_not_forced_and_is_reported():
    m = meta([fk(indexed=False)])
    sql, plan = chunk(m)
    fk_line = next((ln, g) for ln, g in guard_state(sql) if "'FK_MISSING'" in ln)
    assert fk_line[1] is False
    guarded, warnings = pl.probe_notes(m, plan)
    assert any("no unique index on the referenced columns, probe not forced" in w and "fk_ref" in w for w in warnings)
    assert not any("FK" in g for g in guarded) and "primary key" in guarded and "alt key ak_code" in guarded
    # mixed: the indexed FK is guarded, the other not
    sql2, _ = chunk(meta([fk("fk_a", True), fk("fk_b", False)]))
    states = {("fk_a" in ln): g for ln, g in guard_state(sql2) if "'FK_MISSING'" in ln}
    assert states == {True: True, False: False}


def test_diagnostic_notes_name_the_guarded_probes():
    m = meta([fk()])
    guarded, warnings = pl.probe_notes(m, pl.plan_load(m, HDR)[0])
    assert guarded == ["FK fk_ref (parent indexed)", "alt key ak_code", "primary key"] and warnings == []


def test_several_chunks_analyse_and_guard_per_chunk_and_cluster_names_work():
    m = meta([fk()])
    names = StageNames("cluster", "ab12cd34")
    script = "".join(chunk(m, ci, names)[0] for ci in (1, 2, 3))
    assert script.count('ANALYZE "sweep_stage"."_stg_ab12cd34";') == 3
    assert script.count("SET LOCAL enable_hashjoin = off;") == 9
    guard_state(script)
    assert 'CREATE UNLOGGED TABLE "sweep_stage"."_existing_ab12cd34" AS SELECT' in script


@pytest.mark.parametrize("m", [meta(alt=False, pk=False), meta(alt=False, pk=False, fks=())])
def test_a_table_without_probes_emits_no_analyze_and_no_guard(m):
    sql, plan = chunk(m)
    assert not plan["arbiter"] and not plan["fks"] and not plan["alt_keys"]
    assert "ANALYZE" not in sql and "enable_hashjoin" not in sql and "temp_file_limit" not in sql


def test_the_primary_key_only_table_analyses_and_guards_just_the_existing_probe():
    sql, _ = chunk(meta(alt=False))
    assert sql.count("ANALYZE _stg;") == 1 and sql.count("SET LOCAL enable_hashjoin = off;") == 1 and "ALT_KEY_CONFLICT" not in sql


def test_temp_file_cap_is_swallowed_on_failure_restored_and_optional():
    begin, end = probe_guard_begin(100), probe_guard_end(100)
    assert "set_config('temp_file_limit', '104857600', true)" in begin and "EXCEPTION WHEN OTHERS THEN NULL" in begin
    assert "EXCEPTION WHEN OTHERS THEN NULL" in end and "temp_file_limit" in end
    assert "temp_file_limit" not in probe_guard_begin(0) and "temp_file_limit" not in probe_guard_end(0)


def test_default_chunk_rows_is_one_million():
    assert o6.DEFAULT_CHUNK_ROWS == 1_000_000


def test_the_vsam_unit_script_guards_the_existing_probe():
    cols = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
            "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}}
    f = {"i": 1, "uri": "s3://b/f.csv", "name": "f.csv", "stream_cmd": "cat x", "raw_cols": ["id", "v"], "present": ["id", "v"],
         "route_col": None, "header": True, "delim_sql": "','", "quote_sql": "", "size_bytes": 1, "s3_meta": None, "snapshot_msg": "m",
         "worker_id": 1}
    unit = {"table": "t", "files": [f], "dests": ["bcs", "bss01104"], "cols": cols, "arbiter": ["id"], "route": [], "max_rejects": 0,
            "replica": False, "encoding": "UTF8"}
    sql = build_unit_script(unit)
    state = guard_state(sql)
    existing = [(ln, g) for ln, g in state if ln.startswith("CREATE TEMP TABLE _ex1")]
    assert len(existing) == 2 and all(g for _, g in existing)                      # one per destination schema, both guarded
    assert all(not g for ln, g in state if "ON CONFLICT" in ln)
    assert not re.search(r"enable_hashjoin = off;\s*\n(?:(?!TO DEFAULT).)*ON CONFLICT", sql, re.S)
