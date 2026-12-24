"""`oracle|vsam reload-table`: truncate, forget the loads in sweep_ctl, load the newest snapshot (see sweep_reload.py)."""
import csv
import logging
import os
import subprocess
import sys

import pytest

import sweep_common as c
import sweep_reload as r
from oracle import oracle_06_load_data as o6
from tests.test_vsam_e2e import STEPS, repo, run_steps, write_snapshot  # noqa: F401  (repo is a fixture)

pytestmark = pytest.mark.integration


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


@pytest.fixture()
def ora(pg_db, tmp_path, monkeypatch, gz_file):
    """Two loaded tables, a file list, and a runner that does the inventory from memory and the load in this process."""
    o6.META_CACHE.clear()
    c.run_psql("CREATE SCHEMA rl; CREATE TABLE rl.acct (id int PRIMARY KEY, code text UNIQUE, v text); CREATE TABLE rl.other (id int PRIMARY KEY, v text)")
    for mod in (r, o6):
        monkeypatch.setattr(mod, "ORACLE_OUTPUTS_DIR", tmp_path)
    monkeypatch.setattr(o6, "ORACLE_REPORTS_DIR", tmp_path)
    monkeypatch.setattr(r, "running_loads", lambda *a, **k: [])

    class Env:
        files, calls, load_ok = {}, [], True

        def put(self, table, name, text):
            self.files[(table, name)] = str(gz_file(name, text))

        def runner(self, args):
            self.calls.append(args)
            if "inventory" in args[0]:
                with open(tmp_path / "oracle_02_s3_file_map.csv", "w", newline="") as f:
                    w = csv.writer(f)
                    w.writerow(["owner", "table_name", "target_schema", "target_table", "file_format", "size_bytes", "size_mb", "uri", "filename"])
                    for (t, n), uri in self.files.items():
                        w.writerow(["RL", t.upper(), "rl", t, "gzip", 100, 0.01, uri, n])
                return 0
            if not self.load_ok:
                return 1
            o6.META_CACHE.clear()
            tables = {x.upper() for x in args[args.index("--tables") + 1].split(",")}
            return 0 if o6.run_stream_load(workers=1, tables_filter=tables, plain_insert="--plain-insert" in args) else 1

        def go(self, tables="rl.acct", **kw):
            return r.reload_tables("oracle", tables, runner=self.runner, workers=1, **{"yes": True, **kw})

    e = Env()
    e.files, e.calls = {}, []
    e.put("acct", "acct_1.csv.gz", "id,code,v\n1,a,old\n2,b,old\n3,c,old\n")
    e.put("other", "other.csv.gz", "id,v\n1,keep\n")
    e.runner(["oracle.oracle_02_inventory"])
    assert o6.run_stream_load(workers=1)
    c.run_psql("INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, reason) VALUES ('x', 'rl', 'acct', 'CHECK'), ('y', 'rl', 'other', 'CHECK')")
    e.calls.clear()
    return e


def _state():
    return (_q("SELECT coalesce(string_agg(id || v, ',' ORDER BY id), '') FROM rl.acct"), _q("SELECT count(*) FROM sweep_ctl.load_log WHERE target_table = 'acct'"),
            _q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE target_table = 'acct'"))


def test_a_new_snapshot_under_a_new_name_replaces_the_table_and_other_tables_are_untouched(ora):
    del ora.files[("acct", "acct_1.csv.gz")]
    ora.put("acct", "acct_2.csv.gz", "id,code,v\n2,a,new\n9,z,new\n")           # rows 1 and 3 are gone, code 'a' moved to id 2
    assert ora.go()
    assert _state() == ("2new,9new", "1", "0")
    assert _q("SELECT uri LIKE '%acct_2%' FROM sweep_ctl.load_log WHERE target_table = 'acct'") == "t"
    assert _q("SELECT v FROM rl.other") == "keep" and _q("SELECT count(*) FROM sweep_ctl.load_log WHERE target_table = 'other'") == "1"
    assert _q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE target_table = 'other'") == "1"
    assert [a[0] for a in ora.calls] == ["oracle.oracle_02_inventory", "oracle.oracle_06_load_data"]
    assert len(ora.calls[0]) == 1 and "--plain-insert" in ora.calls[1]           # the inventory runs without a table filter
    assert _q("SELECT status || '|' || (message LIKE '%rl.acct%') FROM sweep_ctl.load_audit") == "CLEARED|true"


def test_the_same_unchanged_file_is_loaded_again(ora):
    assert ora.go("ACCT") and _state() == ("1old,2old,3old", "1", "0")           # bare name, any case


def test_without_yes_nothing_is_changed(ora, caplog):
    before = _state()
    log = logging.getLogger("preview_test")
    caplog.set_level(logging.INFO)
    assert ora.go(yes=False, log=log)
    assert _state() == before and _q("SELECT count(*) FROM sweep_ctl.load_audit") == "0"
    assert "acct_1.csv.gz" in caplog.text and "Preview only" in caplog.text and [a[0] for a in ora.calls] == ["oracle.oracle_02_inventory"]


@pytest.mark.parametrize("case, text", [
    ("no_file", "no file in S3"), ("gone", "cannot be read"), ("fk", "rl.child -> rl.acct"), ("busy", "still working"),
    ("missing", "does not exist"), ("inventory", "inventory failed")])
def test_every_check_stops_before_anything_is_deleted(ora, monkeypatch, case, text):
    before, tables, runner = _state(), "rl.acct", ora.runner
    if case == "no_file":
        del ora.files[("acct", "acct_1.csv.gz")]
    elif case == "gone":
        os.unlink(ora.files[("acct", "acct_1.csv.gz")])
    elif case == "fk":
        c.run_psql("CREATE TABLE rl.child (id int, acct_id int REFERENCES rl.acct (id))")       # empty, and still in the way
    elif case == "busy":
        monkeypatch.setattr(r, "running_loads", lambda *a, **k: ["background job oracle_06_load_data"])
    elif case == "missing":
        tables = "rl.nope"
    else:
        def runner(args):
            return 1
    with pytest.raises(r.ReloadError, match=text):
        r.reload_tables("oracle", tables, yes=True, runner=runner)
    assert _state() == before


def test_a_lock_that_is_not_granted_changes_nothing(ora):
    p = subprocess.Popen(c.psql_base_args() + ["-c", "BEGIN; LOCK TABLE rl.acct IN ACCESS SHARE MODE; SELECT pg_sleep(4); COMMIT;"],
                         env=c.psql_env(), stdout=subprocess.DEVNULL)
    try:
        for _ in range(40):
            if _q("SELECT count(*) FROM pg_locks WHERE relation = 'rl.acct'::regclass") != "0":
                break
        before = _state()
        with pytest.raises(r.ReloadError, match="lock timeout"):
            ora.go(lock_timeout="300ms")
        assert _state() == before
    finally:
        p.wait()


def test_parent_and_child_named_together_and_partitions_are_cleared(ora):
    c.run_psql("CREATE TABLE rl.child (id int, acct_id int REFERENCES rl.acct (id)) PARTITION BY RANGE (id); "
               "CREATE TABLE rl.child_p1 PARTITION OF rl.child FOR VALUES FROM (0) TO (100); INSERT INTO rl.child VALUES (1, 1)")
    with pytest.raises(r.ReloadError, match="is a partition"):
        ora.go("rl.child_p1", load=False)
    with pytest.raises(r.ReloadError, match="rl.child -> rl.acct"):
        ora.go(load=False)
    assert ora.go("rl.acct,rl.child", load=False)
    assert _state() == ("", "0", "0") and _q("SELECT count(*) FROM rl.child") == "0" and ora.calls == []      # --no-load runs no step


def test_a_failed_load_reports_failure_after_the_clear(ora):
    ora.load_ok = False
    assert ora.go() is False and _state() == ("", "0", "0")


def test_running_loads_sees_an_open_sweep_session(pg_db, monkeypatch):
    import sweep_jobs
    monkeypatch.setattr(sweep_jobs, "list_jobs", lambda: [
        {"name": "oracle_06_load_data", "pid": 1, "alive": True}, {"name": "vsam_07_load_data", "pid": 2, "alive": False},
        {"name": "oracle_reload_table", "pid": 3, "alive": True}, {"name": "oracle_02_inventory", "pid": 4, "alive": True}])
    monkeypatch.setenv("SWEEP_JOB_NAME", "oracle_reload_table")
    assert r.running_loads(polls=1) == ["background job oracle_06_load_data (PID 1)"]
    p = subprocess.Popen(c.psql_base_args() + ["-c", "SELECT pg_sleep(3)"], env=c.psql_env(), stdout=subprocess.DEVNULL)
    try:
        assert any("pg_sleep" in x for x in r.running_loads(polls=4, wait=0.5))
    finally:
        p.wait()


def test_vsam_names_have_no_schema():
    with pytest.raises(r.ReloadError, match="without its schema"):
        r.parse_tables("bss01104.stg_achfile_v", "vsam")


def test_vsam_table_is_cleared_in_all_schemas_and_loaded_from_the_new_snapshot(repo):  # noqa: F811
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 41), "x", 20)
    run_steps(repo_dir, env, STEPS)
    for f in data.glob("*20240101.csv"):
        f.unlink()
    write_snapshot(data, "20240201", "B", range(1, 11), "y", 25)
    cmd = [sys.executable, "sweep.py", "vsam", "reload-table", "--tables", "stg_achfile_v", "--workers", "2"]
    seen = "SELECT string_agg(DISTINCT status_code, ',') || count(*) FROM (SELECT status_code FROM bss01104.stg_achfile_v UNION ALL SELECT status_code FROM bss01112.stg_achfile_v) x"
    out = subprocess.run(cmd, cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert out.returncode == 0 and "Preview only" in out.stdout and _q(seen) == "A40", out.stdout[-2000:] + out.stderr[-2000:]
    out = subprocess.run(cmd + ["--yes"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert out.returncode == 0, out.stdout[-3000:] + out.stderr[-2000:]
    assert _q(seen) == "B10"                                                     # an upsert would have kept the 30 rows that are gone
    assert _q("SELECT count(*) FROM sweep_ctl.load_log WHERE target_table = 'stg_achfile_v' AND uri LIKE '%20240101%'") == "0"
    assert _q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "20"              # the other table still has its old snapshot
