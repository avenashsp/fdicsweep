# SWEEP: Unified Data Migration Framework (v5.94)

SWEEP migrates large financial datasets into **AWS RDS Aurora PostgreSQL** from two sources:

- **Oracle**: DDL dumps plus data files in S3
- **VSAM**: flat files described by COBOL copybooks, in S3

Data is streamed from S3 straight into PostgreSQL (`aws s3 cp - | gzip -dc | psql \copy`) with no local staging.

## Requirements

- Python 3.9+ with `pandas`, `numpy`, `openpyxl`, `boto3`, `python-dateutil` (`pip install -r requirements.txt`)
- `psql` (PostgreSQL client) and the AWS CLI on `PATH`
- PostgreSQL **16 or later** on the target (the loaders validate values with `pg_input_is_valid`)
- Network access to the Aurora cluster and the S3 buckets

## Setup

```bash
pip install -r requirements.txt   # or: pip install -e .   (adds the `sweep` command)
cp sweep.env.sample sweep.env     # then edit: PGHOST, PGPASSWORD, S3 buckets, workers
python3 sweep.py check            # pre-flight: deps, DB, AWS, S3, input files (exit 1 if unusable)
```

`sweep.env` holds credentials and is git-ignored. Never commit it. Variables already exported in your shell
override `sweep.env`. Instead of `PGPASSWORD` you can use `~/.pgpass`, `PGSERVICE`, or `SWEEP_ALLOW_NO_PASSWORD=1`.

## Usage

```bash
python3 sweep.py oracle run-all --workers 8     # full Oracle pipeline (stops at the first failing step)
python3 sweep.py vsam run-all --workers 8       # full VSAM pipeline
python3 sweep.py run-all --track all --bg       # both tracks, as one background job

python3 sweep.py status                         # background jobs (RUNNING / FINISHED / ERRORED / STOPPED)
python3 sweep.py monitor -w                     # live ingestion dashboard
python3 sweep.py logs -f                        # tail logs
python3 sweep.py stop                           # stop jobs (and their child processes)
```

Individual steps are modules, run from the repository root:

```bash
python3 sweep.py vsam load-data --workers 4
python3 -m vsam.vsam_07_load_data --workers 4      # same thing, without the CLI wrapper
```

Every step exits `0` on success and non-zero on failure.

> **Loads (both tracks):** every file is loaded in one transaction through temp staging tables; bad rows are rejected and
> reported (`sweep_ctl.load_rejects`, `Reject_Summary` / `Rejected_Rows` sheets) and never fail a file unless
> `--max-rejects N` is given. A file is loaded again only when its S3 LastModified / ETag / size changed (or with `--reload`).
> Oracle loads parent tables first. A VSAM table without a primary key is replaced by the newest snapshot; in a *partial*
> run (`--company` / `--tables` / `--limit-files`) replacing a populated table needs `--force-truncate`. `--dry-run` lists
> what would be loaded.

### Staging of big files

The staged load keeps a file's rows in staging tables while it validates them. **Temp tables live on the instance's small local disk**, and PostgreSQL deletes the file of a dropped or truncated table only at `COMMIT`. Because each file is loaded in one transaction, the staging of *all* chunks of a big file sits on that disk at the same time - `--chunk-rows` bounds memory and sort work, **not** local-disk use. That is what filled the disk on 4.6 GB part files ("could not extend file ... No space left on device").

Since 5.6.0 big loads stage in **UNLOGGED tables in the schema `sweep_stage`**, which Aurora keeps on the auto-growing cluster volume and which write no WAL. The tables are created inside the file's transaction, so a failure (or a killed connection) rolls them back and a success drops them; the one-transaction-per-file guarantee, counts, rejects and reconciliation are unchanged. The small tables (`_c`, `_rej`, `_route`) always stay temp.

| setting | values | default |
|---|---|---|
| `--staging` / env `SWEEP_STAGING` | `auto` = cluster for loads of at least `--staging-min-mb`, temp for smaller ones; `cluster` = always `sweep_stage`; `temp` = always temp tables (the pre-5.6 behaviour, the rollback path) | `auto` |
| `--staging-min-mb` / env `SWEEP_STAGING_MIN_MB` | threshold in compressed MB; for VSAM the **sum** of the files of one load (all files of a keyless table share one load) | `256` |

The flag wins over the environment, the environment over the default. `--chunk-rows` / `--chunk-min-mb` are independent. Cost note: cluster storage is slower than the local disk and is billed per I/O on standard Aurora, so only big files use it.

Step 06 creates the schema once at the start of a run (`CREATE SCHEMA IF NOT EXISTS sweep_stage`, only when cluster staging can be used) and stops with a clear message if the loading role lacks `USAGE` / `CREATE` on it (create it as a privileged user, `GRANT USAGE, CREATE ON SCHEMA sweep_stage TO <loading role>`, or use `--staging temp`). Step 05 creates it too (`sweep_meta.sql`). The schema is ignored by every catalog scan and audit, and the DDL-history event triggers skip it. Re-run Step 05 (without `--skip-meta`) on an existing database to update the event-trigger functions.

Index probes: The foreign-key, key and alternate-key checks of the staged load always probe the target's (or the parent's) index: the staged table is analysed once per chunk (it has no statistics otherwise and the planner would hash-join the WHOLE target, filling the local `pgsql_tmp`), hash and merge joins are switched off around those probes and `SWEEP_ALT_KEY_TEMP_LIMIT_GB` (default 100, `0` = no cap) caps temporary files while they run - the cap needs a privilege some managed-service accounts lack; if it cannot be set the load continues and the limit can be set in the parameter group instead. A foreign key whose parent has no unique index on the referenced columns is not forced (one warning per file). The log line `index-probe guard: ...` names the guarded probes once per file; on a partitioned table that has unique indexes only on its partitions a warning says that alternate-key conflicts cannot be pre-checked. Default chunk size: 1,000,000 rows.

Leftovers of a killed load cannot normally exist (the tables vanish with the transaction), but if any are found:

```bash
python3 sweep.py cleanup-stage --dry-run      # list the tables in sweep_stage and their sizes
python3 sweep.py cleanup-stage                # drop them (--lock-timeout 2s: a table that cannot be locked is reported and skipped)
```

Exit code 0 means nothing is left behind.

### Pipeline stages

| # | Oracle | VSAM |
|---|--------|------|
| 1 | `extract` metadata | `extract` copybooks |
| 2 | `inventory` S3 files | `inventory` S3 files |
| 3 | `gate` type check | `type-gate` |
| 4 | `gen-ddl` | `gen-ddl` |
| 5 | `apply-ddl` | `apply-ddl` |
| 6 | `load-data` (one transaction per file) | `apply-obj` (primary keys, optional: `--tables` / `--exclude`) |
| 7 | `load-obj` (PK, indexes, FK, views, triggers) | `load-data` (upsert with a key, truncate + reload without) |
| 8 | `validate` | `validate` |

## Layout

```
sweep.py                    master CLI
sweep_common.py             config/env, psql helpers (timeouts, retries), logging, Excel, type mapping
sweep_platform.py           all OS-specific code (process groups, PID checks, locks, atomic writes)
sweep_streaming.py          safe S3 -> stdout helpers (no shell interpolation)
sweep_stream.sh             S3 -> stdout streaming pipe
sweep_bg.py + sweep_jobs.py, sweep_metrics.py, sweep_dashboard.py, sweep_format.py   background jobs and monitor
oracle/                     Oracle track (steps 01-08) + inputs/
vsam/                       VSAM track (steps 01-07) + inputs/ (mapping and override workbooks)
tests/                      pytest suite (integration tests need a reachable PostgreSQL)
docs/                       overview, command and flag references, output descriptions
```

Generated `logs/`, `reports/` and `outputs/` folders are git-ignored.

## Development

```bash
pip install -r requirements-dev.txt
python3 -m pyflakes .
python3 -m pytest                     # PG* env vars (or SWEEP_ALLOW_NO_PASSWORD=1) enable the integration tests
```

## Documentation

- [Project overview](docs/project_overview.md)
- [Oracle commands](docs/commands_oracle.md)
- [VSAM commands](docs/commands_vsam.md)
- [Flag and environment reference](docs/flag_arguments.md)
- [Sample outputs](docs/sweep_outputs.md)
- [Changelog](CHANGELOG_v5.94.md)
