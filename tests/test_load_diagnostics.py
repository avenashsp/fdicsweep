"""5.8.6 load diagnostics: step timing + plan notices of chunked loads, stall watch, no sequential scans in key probes."""
import threading
import time

import pytest

import sweep_common as c
from oracle import oracle_06_load_data as o6
from oracle import oracle_06_pipeline as pl
from sweep_loadpipe import probe_guard_begin, probe_guard_end


# ---------------------------------------------------------------------------- probe guard
def test_probe_guard_turns_sequential_scans_off_and_back_on():
    assert "SET LOCAL enable_seqscan = off;" in probe_guard_begin()
    assert "SET LOCAL enable_seqscan TO DEFAULT;" in probe_guard_end()
    assert "enable_hashjoin = off" in probe_guard_begin() and "enable_mergejoin = off" in probe_guard_begin()


# ---------------------------------------------------------------------------- generated SQL
def _meta():
    cols = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
            "code": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}}
    meta = {"table": "t", "columns": cols, "keys": [{"name": "t_pkey", "primary": True, "cols": ["id"]},
                                                      {"name": "uq_code", "primary": False, "cols": ["code"]}],
            "checks": [], "fks": [], "triggers": [], "indexes": [], "all_triggers": []}
    return meta, ["id", "code"]


def test_diag_adds_timing_marks_and_the_probe_plan_and_default_adds_nothing():
    meta, hdr = _meta()
    plan, problem = pl.plan_load(meta, hdr)
    assert not problem
    plain = pl.staged_chunk("s1", "t", hdr, meta, plan, 5, 2)
    diag = pl.staged_chunk("s1", "t", hdr, meta, plan, 5, 2, diag=True)
    assert "@@SWEEP@@" not in plain and "sw_mark" not in plain                      # single pass SQL is unchanged
    for step in ("chunk 2: read, validated and staged", "chunk 2: duplicates inside the file", "chunk 2: alternate key probe uq_code",
                 "chunk 2: upsert"):
        assert step in diag
    assert "plan of %" in diag and "EXPLAIN (COSTS OFF)" in diag
    assert "sw_mark" in pl.staged_prologue("s1", "t", hdr, meta, "replica", diag=True)
    assert "sw_mark" not in pl.staged_prologue("s1", "t", hdr, meta, "replica")


# ---------------------------------------------------------------------------- notices, stall watch (real psql)
@pytest.mark.integration
def test_notices_reach_the_callback_while_psql_runs_and_leave_stderr_clean(pg_db):
    seen = []
    script = ["\\set ON_ERROR_STOP on\n", "DO $$ BEGIN RAISE NOTICE '@@SWEEP@@ first'; END $$;\n", "SELECT pg_sleep(1);\n",
              "DO $$ BEGIN RAISE NOTICE '@@SWEEP@@ second'; END $$;\n", "DO $$ BEGIN RAISE NOTICE 'plain notice'; END $$;\n"]
    stamps = []
    res = c.run_psql_script_stream(iter(script), on_notice=lambda t: (seen.append(t), stamps.append(time.time())))
    assert res.returncode == 0 and seen == ["first", "second"]
    assert stamps[1] - stamps[0] >= 0.9                                            # delivered as raised, not all at the end
    assert "@@SWEEP@@" not in res.stderr and "plain notice" in res.stderr


@pytest.mark.integration
def test_stall_callback_fires_after_the_idle_time_in_both_runners(pg_db):
    hits = []
    res = c.run_psql_script_stream(iter(["SELECT pg_sleep(3.5);\n"]), stall_after=1, on_stall=hits.append)
    assert res.returncode == 0 and len(hits) >= 2 and hits[0] >= 1
    hits2 = []
    res = c.run_psql_script("SELECT pg_sleep(3.5);\n", stall_after=1, on_stall=hits2.append)
    assert res.returncode == 0 and len(hits2) >= 2
    quick = []
    c.run_psql_script_stream(iter(["SELECT 1;\n"]), stall_after=30, on_stall=quick.append)
    assert quick == []                                                              # no report for a load that is not stuck


@pytest.mark.integration
def test_log_stall_reports_the_live_sessions(pg_db):
    t = threading.Thread(target=lambda: c.run_psql_script("SELECT pg_sleep(4);\n"), daemon=True)
    t.start()
    time.sleep(1.5)
    msgs = []
    class L:
        def warning(self, m):
            msgs.append(m)
    c.log_stall(L(), "[Worker 1] f.csv.gz", 1260)
    t.join()
    assert msgs and "no progress for 21 min" in msgs[0] and "pg_sleep" in msgs[0] and "wait" in msgs[0]


def test_stall_warning_default_is_twenty_minutes_and_zero_turns_it_off():
    assert c.stall_seconds() == (c.STALL_WARN_MIN * 60 if c.STALL_WARN_MIN > 0 else None)
    import subprocess, sys, os
    code = "import sweep_common as c; print(c.STALL_WARN_MIN, c.stall_seconds())"
    env = {k: v for k, v in os.environ.items() if k != "SWEEP_STALL_WARN_MIN"}
    assert subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True).stdout.split() == ["20.0", "1200.0"]
    env["SWEEP_STALL_WARN_MIN"] = "0"
    assert subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True).stdout.split() == ["0.0", "None"]


# ---------------------------------------------------------------------------- a real chunked load logs the steps and the plan
@pytest.mark.integration
def test_chunked_load_logs_step_timings_and_the_alt_key_plan(pg_db, gz_file, monkeypatch):
    pl.ensure_reject_table()
    c.run_psql('CREATE SCHEMA IF NOT EXISTS dg; DROP TABLE IF EXISTS dg.t CASCADE; '
               'CREATE TABLE dg.t (id int primary key, code text unique, v text);')
    p = gz_file("a.csv.gz", "id,code,v\n" + "".join(f"{i},c{i},v{i}\n" for i in range(1, 101)))
    lines = []
    monkeypatch.setattr(o6.logger, "info", lambda m, *a, **k: lines.append(str(m)))
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "dg", "target_table": "t", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1, chunk_rows=40, chunk_min_mb=0, delta_rows=0)
    assert (out.status, out.inserted) == ("SUCCESS", 100), out.error
    text = "\n".join(lines)
    for step in ("chunk 1: read, validated and staged", "chunk 3: upsert", "chunk 2: alternate key probe"):
        assert step in text, text
    assert "plan of alternate key" in text and "index scans=" in text and "seq scans=" in text


@pytest.mark.integration
def test_partitioned_target_with_alternate_key_loads_through_the_index_and_still_finds_conflicts(pg_db, gz_file, monkeypatch):
    pl.ensure_reject_table()
    c.run_psql('CREATE SCHEMA IF NOT EXISTS dg; DROP TABLE IF EXISTS dg.pt CASCADE; '
               'CREATE TABLE dg.pt (id int, acct int, d int, v text, PRIMARY KEY (id, d), UNIQUE (acct, d)) PARTITION BY RANGE (d); '
               + "".join(f"CREATE TABLE dg.pt_{i} PARTITION OF dg.pt FOR VALUES FROM ({i * 10}) TO ({i * 10 + 10}); " for i in range(10)))
    c.run_psql("INSERT INTO dg.pt VALUES (1000, 5, 15, 'old')")                       # (acct 5, d 15) already belongs to id 1000
    rows = [f"{i},{i + 100},{i % 100},v{i}" for i in range(1, 61)] + ["999,5,15,clash"]
    p = gz_file("a.csv.gz", "id,acct,d,v\n" + "\n".join(rows) + "\n")
    lines = []
    monkeypatch.setattr(o6.logger, "info", lambda m, *a, **k: lines.append(str(m)))
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "dg", "target_table": "pt", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1, chunk_rows=25, chunk_min_mb=0, delta_rows=0)
    assert out.status == "SUCCESS", out.error
    assert (out.inserted, out.rejected) == (60, 1)
    assert c.run_psql("SELECT reason FROM sweep_ctl.load_rejects WHERE target_table = 'pt'", tuples_only=True) == "ALT_KEY_CONFLICT"
    import re
    plans = [m for m in lines if "plan of alternate key" in m]
    assert plans
    for m in plans:                                                                     # only the staged table itself is read in full
        n_index, n_seq = (int(x) for x in re.search(r"index scans=(\d+), .*seq scans=(\d+)", m).groups())
        assert n_index >= 10 and n_seq <= 1, m
