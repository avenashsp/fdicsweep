"""sweep.env is the central control file: the registry, the code and sweep.env.sample must agree; `check` lists the variables."""
import ast
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

import sweep_common as sc

ROOT = Path(__file__).resolve().parent.parent
PREFIXES = ("SWEEP_", "VSAM_", "ORACLE_")


def _sample_names():
    names = set()
    for line in (ROOT / "sweep.env.sample").read_text().splitlines():
        m = re.match(r"#?\s*export\s+([A-Z][A-Z0-9_]*)=", line)
        if m:
            names.add(m.group(1))
    return names


def test_every_registered_variable_is_in_the_sample_and_vice_versa():
    registry = {r[1] for r in sc.ENV_REGISTRY}
    sample = _sample_names()
    assert registry <= sample, sorted(registry - sample)
    extra = {n for n in sample - registry if not n.startswith(("PG", "AWS_")) and n not in sc.ENV_HIDDEN_NAMES}
    assert not extra, f"in sweep.env.sample but not in ENV_REGISTRY: {sorted(extra)}"


def test_every_setting_the_code_reads_is_registered():
    known = {r[1] for r in sc.ENV_REGISTRY} | sc.ENV_INTERNAL
    found = {}
    for f in ROOT.rglob("*.py"):
        rel = f.relative_to(ROOT).as_posix()
        if rel.startswith(("tests/", ".")) or "__pycache__" in rel:
            continue
        for n in ast.walk(ast.parse(f.read_text())):
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and re.fullmatch(r"[A-Z][A-Z0-9_]+", n.value) \
                    and n.value.startswith(PREFIXES):
                found.setdefault(n.value, rel)
    missing = {k: v for k, v in found.items() if k not in known}
    assert not missing, f"read by the code but not in sweep_common.ENV_REGISTRY (add it and to sweep.env.sample): {missing}"


def test_the_registry_defaults_match_the_code():
    from oracle import oracle_06_load_data as o6
    reg = {r[1]: r[2] for r in sc.ENV_REGISTRY}
    assert str(o6.DEFAULT_CHUNK_ROWS) == reg["SWEEP_CHUNK_ROWS"] and str(int(o6.DEFAULT_CHUNK_MIN_MB)) == reg["SWEEP_CHUNK_MIN_MB"]
    assert str(o6.DEFAULT_MAX_REJECTS) == reg["SWEEP_MAX_REJECTS"] and o6.DEFAULT_TRIGGER_MODE == reg["SWEEP_TRIGGER_MODE"]
    assert (o6.DEFAULT_FAST_BULK, o6.DEFAULT_PLAIN_INSERT) == (False, False) and reg["SWEEP_FAST_BULK"] == reg["SWEEP_PLAIN_INSERT"] == "0"
    assert str(sc.DEFAULT_PSQL_TIMEOUT) == reg["SWEEP_PSQL_TIMEOUT"] and str(sc.LOAD_TIMEOUT) == reg["SWEEP_LOAD_TIMEOUT"]
    assert str(sc.CONNECT_RETRIES) == reg["SWEEP_CONNECT_RETRIES"] and f"{sc.STALL_WARN_MIN:g}" == reg["SWEEP_STALL_WARN_MIN"]
    assert str(sc.DEFAULT_WORKERS) == reg["ORACLE_WORKERS"]
    from sweep_loadpipe import DEFAULT_STAGING_MIN_MB
    from oracle import oracle_06_delta as d
    assert str(DEFAULT_STAGING_MIN_MB) == reg["SWEEP_STAGING_MIN_MB"] and d.DEFAULT_DELTA_WORK_MEM == reg["SWEEP_DELTA_WORK_MEM"]
    assert str(d.delta_batch_rows({})) == reg["SWEEP_DELTA_BATCH_ROWS"]


def _run(args, **env):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("SWEEP_", "ORACLE_", "VSAM_"))}
    e.update(env, PYTHONPATH=str(ROOT))
    return subprocess.run([sys.executable, *args], cwd=ROOT, env=e, capture_output=True, text=True)


def test_the_flag_defaults_follow_the_env_variables_and_a_bad_value_is_a_clear_error():
    out = _run(["-m", "oracle.oracle_06_load_data", "--help"], SWEEP_CHUNK_ROWS="12345", SWEEP_MAX_REJECTS="7").stdout
    assert "12,345" in out and "default 7" in out
    bad = _run(["-m", "oracle.oracle_06_load_data", "--help"], SWEEP_TRIGGER_MODE="bogus")
    assert bad.returncode != 0 and "SWEEP_TRIGGER_MODE must be one of auto, replica, disable" in (bad.stderr + bad.stdout)
    bad = _run(["-m", "oracle.oracle_06_load_data", "--help"], SWEEP_FAST_BULK="maybe")
    assert bad.returncode != 0 and "SWEEP_FAST_BULK must be 1 or 0" in (bad.stderr + bad.stdout)


def test_check_lists_every_variable_in_the_same_format_as_its_other_lines(tmp_path):
    env_file = tmp_path / "sweep.env"
    env_file.write_text("export SWEEP_STALL_WARN_MIN=5\nexport PGHOST=h\nexport MY_API_TOKEN=abc\n")
    vals = sc.env_registry_values(env_file)
    assert len(vals) == len(sc.ENV_REGISTRY)
    out = _run(["sweep.py", "check"], SWEEP_FILE_RETRIES="9").stdout
    for _sec, name, *_ in sc.ENV_REGISTRY:
        assert re.search(rf"^\[\+\] {name} -+ ", out, re.M), name
    assert re.search(r"^\[\+\] SWEEP_FILE_RETRIES -+ 9  \(shell\)", out, re.M)
    assert re.search(r"^\[\+\] SWEEP_STALL_WARN_MIN -+ 20  \(default\)", out, re.M)
    block = out.split("Environment file")[1].split("Workstation Dirs")[0]
    assert not re.search(r"\[\+\] (PG\w*|AWS_\w+|ORACLE_S3_BUCKET|VSAM_S3_BUCKET) -", block)
