"""`sweep.py check` lists the env file's variables without the PostgreSQL / AWS ones."""
import sweep_common as sc

ENV = """# comment
export PGHOST=db.example
export PGPASSWORD=secret1
export AWS_REGION=us-east-2
export ORACLE_S3_BUCKET=s3://b/o/
export VSAM_S3_BUCKET=s3://b/v/
export ORACLE_WORKERS=4
export SWEEP_STAGING=auto
export MY_API_TOKEN=abc
"""


def test_env_listing_hides_database_and_aws_settings_and_masks_secrets(tmp_path, monkeypatch):
    f = tmp_path / "sweep.env"
    f.write_text(ENV)
    monkeypatch.setenv("SWEEP_STAGING", "cluster")
    path, rows = sc.env_file_settings(f)
    assert path == f
    assert [(n, now, flag) for n, _v, now, flag in rows] == [("ORACLE_WORKERS", "4", ""), ("SWEEP_STAGING", "cluster", "(shell)"),
                                                          ("MY_API_TOKEN", "****", "")]


def test_the_control_schema_script_is_one_file_in_the_root():
    assert sc.SWEEP_META_SQL == sc.BASE_DIR / "sweep_meta.sql" and sc.SWEEP_META_SQL.exists()
    assert not (sc.BASE_DIR / "oracle" / "inputs" / "sweep_meta.sql").exists()
    assert not (sc.BASE_DIR / "vsam" / "inputs" / "sweep_meta.sql").exists()
