import subprocess
import sys

import sweep


def test_step_builds_module_command():
    cmd = sweep.step("oracle", "oracle_06_load_data", "--workers", 4)
    assert cmd == [sys.executable, "-m", "oracle.oracle_06_load_data", "--workers", "4"]


def test_pipeline_orders_cover_every_script():
    assert len(sweep.ORACLE_STEPS) == 8 and len(sweep.VSAM_STEPS) == 8
    for m in sweep.ORACLE_STEPS + sweep.VSAM_STEPS:
        track = m.split("_")[0]
        assert (sweep.BASE_DIR / track / f"{m}.py").exists()


def test_run_pipeline_stops_at_first_failure(tmp_path, capsys):
    marker = tmp_path / "ran3"
    ok = [sys.executable, "-c", "pass"]
    bad = [sys.executable, "-c", "import sys; sys.exit(7)"]
    never = [sys.executable, "-c", f"open(r'{marker}', 'w').write('x')"]
    assert sweep.run_pipeline("T", [ok, bad, never]) == 7
    assert not marker.exists()
    assert "Aborting pipeline" in capsys.readouterr().out
    assert sweep.run_pipeline("T", [ok, ok]) == 0


def test_child_env_puts_repo_root_first(monkeypatch):
    monkeypatch.setenv("PYTHONPATH", "/somewhere")
    assert sweep.child_env()["PYTHONPATH"].split(":")[0] == str(sweep.BASE_DIR)


def test_cli_version_and_help_run():
    for args in (["--version"], ["oracle", "--help"], ["vsam", "load-data", "--help"], ["run-all", "--help"]):
        r = subprocess.run([sys.executable, "sweep.py", *args], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert r.returncode == 0, (args, r.stderr)
    assert "v5." in subprocess.run([sys.executable, "sweep.py", "--version"], cwd=sweep.BASE_DIR,
                                   capture_output=True, text=True).stdout


def test_vsam_load_flags_are_exposed():
    out = subprocess.run([sys.executable, "sweep.py", "vsam", "load-data", "--help"], cwd=sweep.BASE_DIR,
                         capture_output=True, text=True).stdout
    assert "--force-truncate" in out and "--dry-run" in out and "--force-pk" not in out


def test_dead_patch_commands_are_gone():
    out = subprocess.run([sys.executable, "sweep.py", "oracle", "--help"], cwd=sweep.BASE_DIR,
                         capture_output=True, text=True).stdout
    assert "patch" not in out


# ---------------------------------------------------------------- staging flags and cleanup-stage (5.6.0)
def _help(*args):
    return subprocess.run([sys.executable, "sweep.py", *args, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True).stdout


def test_staging_flags_are_exposed_on_both_load_commands():
    for track in ("oracle", "vsam"):
        out = _help(track, "load-data")
        assert "--staging" in out and "--staging-min-mb" in out and "sweep_stage" in out


def test_cleanup_stage_command_parses():
    out = _help("cleanup-stage")
    assert "--dry-run" in out and "--lock-timeout" in out


def test_staging_flag_beats_env_beats_default():
    from sweep_loadpipe import staging_settings
    assert staging_settings(None, None, env={}) == ("auto", 256.0)
    assert staging_settings(None, None, env={"SWEEP_STAGING": "cluster", "SWEEP_STAGING_MIN_MB": "50"}) == ("cluster", 50.0)
    assert staging_settings("temp", 10, env={"SWEEP_STAGING": "cluster", "SWEEP_STAGING_MIN_MB": "50"}) == ("temp", 10.0)


def test_auto_staging_picks_cluster_only_from_the_threshold_up():
    from sweep_loadpipe import choose_staging
    assert [choose_staging("auto", 256, s)[0] for s in (0, 255.99, 256, 4600)] == ["temp", "temp", "cluster", "cluster"]


def test_staging_flags_are_passed_through_to_the_step_modules():
    out = subprocess.run([sys.executable, "-c", (
        "import sweep, sys; sys.argv=['sweep.py','oracle','load-data','--staging','cluster','--staging-min-mb','100'];"
        "sweep.run_or_bg=lambda n,c,b: print(' '.join(c)); sweep.main()")], cwd=sweep.BASE_DIR, capture_output=True, text=True)
    assert "--staging cluster" in out.stdout and "--staging-min-mb 100.0" in out.stdout, out.stderr
    out = subprocess.run([sys.executable, "-c", (
        "import sweep, sys; sys.argv=['sweep.py','vsam','load-data','--staging','temp'];"
        "sweep.run_or_bg=lambda n,c,b: print(' '.join(c)); sweep.main()")], cwd=sweep.BASE_DIR, capture_output=True, text=True)
    assert "--staging temp" in out.stdout, out.stderr
