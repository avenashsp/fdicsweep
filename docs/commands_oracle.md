# SWEEP CLI Command Reference - Oracle Migration Track (v5.96)

Complete command reference for the **Oracle Migration Track** of the SWEEP Unified Data Migration Framework.

---

## 1. Universal Operations & Diagnostics

### Pre-Flight Diagnostics (`check`)
Validates python dependencies, RDS Aurora PostgreSQL connectivity, AWS CLI/Boto3 credentials, S3 bucket access, and required input files:

```bash
# Standard pre-flight diagnostic check
python3 sweep.py check

# Check against a custom Oracle S3 bucket URI
python3 sweep.py check --s3 s3://your-migration-bucket/oracle-migration-qa/
```
`check` also lists **every variable of `sweep.env`** (the central control file, see `sweep.env.sample`) as `NAME ---- value  (default | env file | shell)`: the value in force, and where it comes from. The database (`PG*`) and AWS (`AWS_*`, the S3 buckets) settings are not in that list (they have their own lines above it). Other variables of the file follow; a name containing `PASSWORD`, `SECRET`, `TOKEN` or `CREDENTIAL` shows `****`. It also checks that `sweep_meta.sql` (the control schema script, one file in the root folder for both tracks) exists.

### Live Process Status (`status`)
Inspects active background daemons, start timestamps, PIDs, elapsed execution times, and exit statuses:

```bash
python3 sweep.py status
```

### Real-Time Ingestion Dashboard (`monitor`)
Renders a live terminal dashboard showing active workers, streaming file progress, committed rows, throughput (rows/sec), and in-flight streams:

```bash
# Dual-track live dashboard (single snapshot render)
python3 sweep.py monitor

# Continuous live refresh (every 3 seconds; press Ctrl+C to exit)
python3 sweep.py monitor -w

# Monitor Oracle track only with custom refresh interval (e.g. 5 seconds)
python3 sweep.py monitor --track oracle --interval 5
```

### Execution Log Viewer (`logs`)
Follows live logs or inspects recent execution output:

```bash
# Tail and follow the latest active background log across all tracks
python3 sweep.py logs -f

# Follow logs filtered strictly to the Oracle migration track
python3 sweep.py logs --track oracle -f

# View the last 100 lines of the latest Oracle log
python3 sweep.py logs --track oracle -n 100

# View a specific log file in the oracle logs directory
python3 sweep.py logs --file oracle/logs/SWEEPB_oracle_06_load_data_20261108_154430.log
```

### Clean Cancellation (`stop`)
Safely terminates running background jobs *and every child process they started* (psql, aws, gzip), after verifying each PID still belongs to a SWEEP supervisor:

```bash
# Stop all running background migration processes
python3 sweep.py stop

# Stop a specific job by name
python3 sweep.py stop --name oracle_06_load_data

# Stop background processes AND end in-flight PostgreSQL sessions opened by SWEEP
# (only sessions with application_name = 'sweep'; other users' sessions are left alone)
python3 sweep.py stop --kill-db
```

### Automated Full Pipeline (`run-all`)
Executes the Oracle pipeline end-to-end (Steps 01 through 08) in sequence:

```bash
# Run Oracle pipeline end-to-end in background daemon with 4 workers
python3 sweep.py oracle run-all --workers 4 --bg

# Run in the foreground; stops at the first step that exits non-zero
python3 sweep.py oracle run-all --workers 4
```

> Every step exits **non-zero on failure** (missing inputs, failed DDL, failed file loads, failed parity audit), so a pipeline never continues past a failed step.

---

## 2. Oracle Migration Step-by-Step Command Reference

### Step 01: Extract Metadata from Oracle DDL Dump (`extract`)
Parses Oracle SQL DDL dumps to extract table structures, columns, datatypes, primary keys, and indexes:

```bash
# Standard extraction across all schemas
python3 sweep.py oracle extract

# Run extraction in background daemon
python3 sweep.py oracle extract --bg

# Filter extraction to specific Oracle schema owners
python3 sweep.py oracle extract --owners BSS01001,BSS01002

# Specify a custom Oracle DDL dump file path
python3 sweep.py oracle extract --file oracle/inputs/oracle_master_ddl.sql

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_01_extract_mtd --owners BSS01001 --bg
```

* **Inputs**: `oracle/inputs/oracle_master_ddl.sql` - or, when that name is absent, the first `*.sql` / `*.ddl` / `*.txt` file of `oracle/inputs/` - or `--file`. The folder is not part of the repository (git-ignored): add your own dump after cloning.
* **Parser notes**: a column type may be quoted and schema-qualified (`"SYS"."XMLTYPE"`); inline column constraints (`PRIMARY KEY`, `UNIQUE`, `REFERENCES`, `[CONSTRAINT n] NOT NULL`) are read like table-level ones (an inline `NOT NULL` becomes a `NOT_NULL` entry that `load-obj --stage alter` applies after the load); a column definition that cannot be read is logged as a warning, never dropped silently.
* **Outputs**: `oracle/outputs/oracle_metadata/oracle_01_metadata_{tables,constraints,indexes,partitions,table_stats,sequences,objects}.csv`
* **Report**: `oracle/reports/<db>_oracle_01_extract_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_01_extract_<timestamp>.log`

---

### Step 02: S3 Inventory & Small-to-Large Queue (`inventory`)
Scans `ORACLE_S3_BUCKET`, maps S3 CSV files to Oracle tables, matches column headers, and sorts files from smallest to largest:

```bash
# Standard inventory discovery
python3 sweep.py oracle inventory

# Run inventory in background daemon
python3 sweep.py oracle inventory --bg

# Scan a custom S3 URI prefix
python3 sweep.py oracle inventory --s3 "s3://your-migration-bucket/oracle-migration-qa/"

# Restrict scan to specific schema owners or tables
python3 sweep.py oracle inventory --owners BSS01001 --tables BROKERACCOUNTDETAIL

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_02_inventory --owners BSS01001
```

* **Inputs**: `ORACLE_S3_BUCKET`, Step 01 metadata extracts
* **Outputs**: `oracle/outputs/oracle_02_s3_file_map.csv` (file-to-table map, ordered smallest to largest; a legacy copy `s3_file_map.csv` is also written)
* **Report**: `oracle/reports/<db>_oracle_02_inventory_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_02_inventory_<timestamp>.log`

---

### Step 03: Pre-Flight Data Quality Gate (`gate`)
Samples S3 CSV data rows and compares actual values against expected PostgreSQL data types to catch anomalies prior to loading:

```bash
# Standard type gate (sample 1,000 rows per file)
python3 sweep.py oracle gate

# Sample 2,000 rows per file in background
python3 sweep.py oracle gate --rows 2000 --bg

# Test a subset of specific tables
python3 sweep.py oracle gate --tables BROKERACCOUNTDETAIL,SECURITYMASTER

# Limit testing to the first 10 tables
python3 sweep.py oracle gate --max-tables 10

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_03_type_gate --rows 1000
```

* **Inputs**: S3 CSV files, Step 01 extracts, `oracle_02_s3_file_map.csv`
* **Outputs**: `oracle/outputs/oracle_03_gate_results.csv`, `oracle_03_gate_pass_tables.txt` (tables with no BLOCK findings; unprefixed legacy copies are also written)
* **Report**: `oracle/reports/<db>_oracle_03_type_gate_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_03_type_gate_<timestamp>.log`

---

### Step 04: Generate Target DDL (`gen-ddl` / `ddl`)
Generates PostgreSQL DDL split into pre-load bare tables (with audit columns) and post-load objects (PKs, indexes, views, triggers):

```bash
# Generate DDL for all discovered tables
python3 sweep.py oracle gen-ddl

# Run DDL generation in background
python3 sweep.py oracle gen-ddl --bg

# Generate DDL for specific schema owners or tables
python3 sweep.py oracle gen-ddl --owners BSS01001 --tables BROKERACCOUNTDETAIL

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_04_generate_ddl --owners BSS01001
```

* **Inputs**: Step 01 metadata extracts (and the dump file for view/trigger translation)
* **Outputs** (one set per schema):
  - `oracle/outputs/pre_load/<schema>_tables.sql` (bare tables + partitions)
  - `oracle/outputs/post_load/<schema>_unique_and_pk.sql`, `_alter_statements.sql`, `_indexes.sql`, `_fk_not_valid.sql`, `_fk_validate.sql`, `_views.sql`, `_triggers.sql`
* **Report**: `oracle/reports/<db>_oracle_04_generate_ddl_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_04_generate_ddl_<timestamp>.log`

---

### Step 05: Apply DDL & Provision Target Tables (`apply-ddl`)
Executes pre-load DDL in PostgreSQL to create target schemas, control tables (`sweep_ctl`), and unconstrained bare tables:

```bash
# Apply DDL for all schemas
python3 sweep.py oracle apply-ddl

# Apply DDL in background daemon
python3 sweep.py oracle apply-ddl --bg

# Apply DDL for specific schemas only
python3 sweep.py oracle apply-ddl --schemas BSS01001,BSS01002

# Skip re-applying sweep_meta.sql
python3 sweep.py oracle apply-ddl --skip-meta

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_05_apply_ddl --schemas BSS01001
```

* **Inputs**: `sweep_meta.sql` (root folder), `oracle/outputs/pre_load/*_tables.sql`
* **Target DB**: Provisions `sweep_ctl.load_log`, target schemas, and bare tables
* **Exit code**: non-zero if any DDL script failed (the remaining scripts are still attempted and listed in the report)
* **Report**: `oracle/reports/<db>_oracle_05_apply_ddl_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_05_apply_ddl_<timestamp>.log`

---

### Step 06: Multi-Worker Streaming Bulk Load (`load-data` / `load`)
Streams CSV chunks directly from S3 into PostgreSQL using zero-disk Unix pipes via `sweep_stream.sh`:

```bash
# Full bulk load with 4 workers in background daemon
python3 sweep.py oracle load-data --workers 4 --bg

# Load ONLY tables that passed the pre-flight type gate
python3 sweep.py oracle load-data --gate-pass --workers 4 --bg

# Smoke test: Ingest only the first 2 small files
python3 sweep.py oracle load-data --limit-files 2

# Dry-run: Test S3 accessibility and stream pipes without writing to DB
python3 sweep.py oracle load-data --dry-run

# Load a specific table
python3 sweep.py oracle load-data --tables BROKERACCOUNTDETAIL --workers 2

# Exclude specific heavy tables from a run
python3 sweep.py oracle load-data --exclude-tables AUDITLOG,TRANSACTIONDETAIL

# Ingest a specific S3 file URI directly
python3 sweep.py oracle load-data --file "s3://your-migration-bucket/oracle-migration-qa/BSS01001.BROKERACCOUNTDETAIL_001.csv.gz"

# Re-load files even though S3 shows no change since the last load (upserts on the key, appends when there is none)
python3 sweep.py oracle load-data --reload --tables BROKERACCOUNTDETAIL

# Ingest only small reference files (<= 100 MB)
python3 sweep.py oracle load-data --max-size-mb 100 --workers 4 --bg

# Ingest only large chunk files (>= 1000 MB)
python3 sweep.py oracle load-data --min-size-mb 1000 --workers 2 --bg

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_06_load_data --workers 4 --bg
```

* **Inputs**: S3 CSV files, `oracle/outputs/oracle_02_s3_file_map.csv`, the foreign keys of `oracle/outputs/metadata/oracle_01_metadata_constraints.csv`, `sweep_stream.sh`
* **Outputs**: Data committed to Aurora PostgreSQL; audit logged in `sweep_ctl.load_log`; rejected rows in `sweep_ctl.load_rejects`
* **Load order**: parent tables first. The dependency graph comes from the foreign keys extracted in Step 01 (the target tables have none yet on Day-1) plus any live foreign keys in PostgreSQL. Tables are loaded **level by level** (level 0 = tables that reference nobody); all files of a level finish before the next level starts, with parallel workers inside a level. Self-references and cycles share one level. Foreign keys stay enabled and the `FK_MISSING` check stays; the ordering removes the false orphans. With `--fast-bulk` the files are loaded smallest to largest instead.
* **Which files**: a file counts as already loaded only when `sweep_ctl.load_log` has a `SUCCESS` row whose stored S3 `LastModified`, `ETag` and size (columns `s3_last_modified`, `s3_etag`, `s3_size`) all equal what S3 reports now. Step 02 writes them to the file map; Step 06 re-checks the object (HEAD) right before loading and stores what it saw, so a stale file map does not matter. A re-delivered file (same name and path, different metadata) is loaded again; `--reload`, `--file` and `--filename` force a load. Rows from earlier versions without metadata are treated as loaded (use `--reload` to re-verify them). `load_log` keeps one row per URI.
* **Triggers**: switched off for the load transaction (`SET LOCAL session_replication_role = replica`, or `DISABLE TRIGGER` / `ENABLE TRIGGER` inside the transaction as a fallback - `--trigger-mode`), so audit columns are set explicitly on updates.
* **Upsert**: `INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)` - only rows that actually differ are updated. A `modifieddate` / `modifiedby` that comes from the file is source data and counts as a change. Counts: `inserted`, `updated`, `unchanged` (identical rows, not touched), `rejected`, `duplicates` (in-file, last row wins); `read = inserted + updated + unchanged + rejected + duplicates` is checked before the commit.
* **Bad rows**: `NOT_NULL`, `CHECK`, `BAD_VALUE`, `FK_MISSING` and `ALT_KEY_CONFLICT` rows are rejected, not fatal; they are listed in `sweep_ctl.load_rejects` and the `Reject_Summary` / `Rejected_Rows` sheets. **By default (`--max-rejects 0`) rejected rows never fail a file**; only technical errors (a row-count mismatch, a broken stream) roll it back. `--max-rejects N` fails and rolls back a file at N rejected rows.
* **Index probes.** The foreign-key, key and alternate-key checks of the staged load always probe the target's (or the parent's) index: the staged table is analysed once per chunk (it has no statistics otherwise and the planner would hash-join the WHOLE target, filling the local `pgsql_tmp`), hash and merge joins are switched off around those probes and `SWEEP_ALT_KEY_TEMP_LIMIT_GB` (default 100, `0` = no cap) caps temporary files while they run - the cap needs a privilege some managed-service accounts lack; if it cannot be set the load continues and the limit can be set in the parameter group instead. A foreign key whose parent has no unique index on the referenced columns is not forced (one warning per file). The log line `index-probe guard: ...` names the guarded probes once per file; on a partitioned table that has unique indexes only on its partitions a warning says that alternate-key conflicts cannot be pre-checked. Default chunk size: 1,000,000 rows.
* **Chunked load**: files of at least `--chunk-min-mb` (default 256 MB compressed) are staged in chunks of `--chunk-rows` records (default 1,000,000) **inside the same single transaction**: each chunk is validated and applied before the next is read, which keeps **memory and sort work** chunk-sized. It does **not** bound local-disk use of temp tables, because the space of a dropped or truncated table is returned only at `COMMIT` - see *Staging* below. Counts, rejects and the reject limit are cumulative over all chunks and the row-count check covers the whole file. One difference from a single pass: a duplicate key that appears in two different chunks is applied as an update (last row wins) instead of being dropped as `DUP_IN_FILE`; the loaded data is the same. The report column `load_path` shows `fast bulk`, `staged` or `staged, chunked` per file.
* **Staging (`--staging auto|cluster|temp`, `--staging-min-mb 256`)**: the big staging tables (`_raw`, `_stg`, `_existing`) are TEMP tables on the instance's small local disk (`temp`) or UNLOGGED tables in the schema `sweep_stage` on the Aurora cluster volume (`cluster`). `auto` (default) uses `cluster` for files of at least 256 MB (compressed) and `temp` for smaller ones. The tables are created inside the file's transaction (a failure rolls them back, a success drops them). The log line says which was used (`staging: cluster because 4,600 MB >= 256 MB`), `File_Execution_Details` has a `staging` column and the summary counts the cluster-staged files. Leftovers: `python3 sweep.py cleanup-stage [--dry-run]`. Details: README, *Staging of big files*.
* **`--fast-bulk`**: direct `COPY` (**no temp staging**) for a **bare table**: no primary / unique key, foreign key, CHECK, **index of any kind** (unique or not, partial, expression, valid or invalid, also on the partitions of a partitioned table) and no **user trigger** (enabled or disabled), and the file must not carry a `GENERATED ALWAYS` identity column. The table **may already hold rows**, so the part files of one table (`BROKERACCOUNTDETAIL_202345.csv.gz`, `_202350`, ...) all take the fast path, also in parallel workers. NOT NULL columns, identity `BY DEFAULT` and serial defaults do not block it (COPY enforces NOT NULL itself - one NULL fails that file, which rolls back; a retry works). Any other table uses the staged load, and the log names the object that forced it (`--fast-bulk skipped for schema.table - using the staged load: table has index idx_x`). Reported rows are the rows copied by that file.
* **Atomicity**: each file is one transaction (staging, validation, upsert, `load_log` row, `COMMIT`); a failed or truncated stream leaves no rows behind. File names are shell-quoted, so keys with spaces, quotes or `;` are safe.
* **Safety**: a failed "is the table empty?" / "does it have a PK?" lookup fails the file instead of guessing. A file load has no time limit by default (optional cap: `SWEEP_LOAD_TIMEOUT`, seconds). Chunked loads write step timings and the probe plan to the log (`chunk N: <step> (+S s)`, `plan of alternate key <name> (chunk N): join=..., index scans=..., seq scans=...`) and warn after `SWEEP_STALL_WARN_MIN` minutes without progress. A load that fails on a transient network / server error (S3 stream reset, lost or terminated connection) is reloaded from the start up to `SWEEP_FILE_RETRIES` times (default 2); the failed attempt rolled back completely. PostgreSQL 16 or later is required (`pg_input_is_valid`).
* **Exit code**: non-zero if any file failed
* **Report**: `oracle/reports/<db>_oracle_06_load_data_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_06_load_data_<timestamp>.log`

---

### Step 07: Post-Load Keys, Indexes, Views & Triggers (`load-obj` / `post-load`)
Compiles primary keys, secondary indexes, foreign keys, views, and triggers across target tables:

```bash
# Build all objects across all loaded tables in background
python3 sweep.py oracle load-obj --stage all --bg

# Execute a specific object stage:
python3 sweep.py oracle load-obj --stage pk        # Primary keys / unique constraints only
python3 sweep.py oracle load-obj --stage alter     # Check constraints and ALTER statements only
python3 sweep.py oracle load-obj --stage index     # Secondary indexes only
python3 sweep.py oracle load-obj --stage fk        # Foreign keys only
python3 sweep.py oracle load-obj --stage views     # Views only
python3 sweep.py oracle load-obj --stage triggers  # Triggers only

# Restrict object build to specific schemas
python3 sweep.py oracle load-obj --stage all --schemas BSS01001 --bg

# Only build objects for tables that actually have loaded data
python3 sweep.py oracle load-obj --stage all --only-loaded

# One table only (table or schema.table, comma-separated); --exclude-tables leaves tables out
python3 sweep.py oracle load-obj --stage pk --schemas bss01001 --tables brokeraccountdetail

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_07_load_objects --stage all --bg
```

* **Inputs**: `oracle/outputs/post_load/<schema>_*.sql` (parsed by `oracle/oracle_07_parser.py`)
* **Target DB**: Builds PK constraints, indexes, foreign keys, views, triggers
* **No time limit**: every statement runs until it finishes (a primary key on a huge table can take hours). While one runs, a warning with the live state of the database sessions (wait event, blocking pid) is logged every `SWEEP_STALL_WARN_MIN` minutes (default 20), so a statement that waits on a lock or does nothing is visible. Objects that already exist are skipped, so a later run continues where an earlier one stopped.
* **Report**: `oracle/reports/<db>_oracle_07_load_objects_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_07_load_objects_<timestamp>.log`

---

### Step 08: End-to-End Oracle Dump vs PostgreSQL Parity Audit (`validate` / `verify`)
Performs complete row count, column structure, datatype, and primary key reconciliation:

```bash
# Fast validation using PostgreSQL system catalog approximations (instant execution)
python3 sweep.py oracle validate

# Full exact parity audit using live COUNT(*) queries
python3 sweep.py oracle validate --exact-counts --bg

# Validate specific schemas
python3 sweep.py oracle validate --schemas BSS01001

# Validate specific tables
python3 sweep.py oracle validate --tables BROKERACCOUNTDETAIL,SECURITYMASTER

# Specify custom master Oracle SQL dump file (auto-extracts if metadata CSVs are missing)
python3 sweep.py oracle validate --file oracle/inputs/oracle_master_ddl.sql

# Standalone module equivalent (run from the repository root):
python3 -m oracle.oracle_08_validate --exact-counts
```

* **Inputs**: Oracle metadata extracts, PostgreSQL catalog, `sweep_ctl.load_log`
* **Outputs**: Multi-tab parity audit Excel report (10 tabs, see `docs/sweep_outputs.md`)
* **Exit code**: `0` only when the audit verdict is `PASS - 100% PARITY ACHIEVED`; `1` otherwise
* **Report**: `oracle/reports/<db>_oracle_08_validate_report_<timestamp>.xlsx`
* **Log**: `oracle/logs/<db>_oracle_08_validate_<timestamp>.log`

---

## 3. Practical Operational Recipes

### Recipe 1: Recovering from Network Interruption
```bash
# 1. Inspect status
python3 sweep.py status

# 2. If needed, cancel stale sessions:
python3 sweep.py stop --kill-db

# 3. Resume ingestion:
# The loader automatically checks sweep_ctl.load_log and skips already loaded files!
python3 sweep.py oracle load-data --workers 4 --bg
```

### Recipe 2: Progressive Small-to-Large Ingestion
```bash
# Stage 1: Load all small reference files (<= 100 MB)
python3 sweep.py oracle load-data --max-size-mb 100 --workers 4

# Stage 2: Load medium files (100 MB to 1000 MB)
python3 sweep.py oracle load-data --min-size-mb 100 --max-size-mb 1000 --workers 4 --bg

# Stage 3: Load large chunk files (> 1000 MB) with lower concurrency
python3 sweep.py oracle load-data --min-size-mb 1000 --workers 2 --bg
```

### Truncate a table and load a new snapshot (`reload-table`)

```bash
# Preview: tables, control entries, files to load, anything that blocks it (no table is changed)
python3 sweep.py oracle reload-table --tables bss01001.brokeraccount

# Truncate, delete the sweep_ctl entries, load the newest snapshot
python3 sweep.py oracle reload-table --tables bss01001.brokeraccount --yes

# Only clear, load later
python3 sweep.py oracle reload-table --tables bss01001.brokeraccount --yes --no-load
```

1. **Refresh** the Step 02 file list for all tables (the load reads that list, not S3, so a new file name is unknown without it).
2. **Check** that every table has a file and that the file can be read. If not, it stops and nothing is changed.
3. **Clear** in one transaction: `TRUNCATE`, delete the table's `load_log` and `load_rejects` rows, write one `CLEARED` row to `sweep_ctl.load_audit`.
4. **Load** with the normal load step.

* **Not reversible:** once the tables are cleared, a failed load leaves them empty or partly loaded. The log then shows the command that loads them again.
* **Foreign keys:** PostgreSQL refuses to truncate a table that another table references, even an empty one. The command stops and names the child tables; name parent and children together in `--tables` to clear them all.
* **Running loads:** it refuses to clear while other SWEEP work runs in the database.
* **All files of the table are loaded.** Oracle has no "newest version only" rule: if an old snapshot is still in the S3 folder next to the new one, both load. Move the old file out first; the preview lists the files.
* The load runs with `--plain-insert`, because the table is empty.

---

### Delta mode (v5.8.8) - big files with repeated keys

Without `--fast-bulk` a load is an upsert load. A big file (compressed size >= `--chunk-min-mb`, chunked) whose table has a primary / unique key is loaded in **committed batches** instead of one transaction: every valid row is staged once in `sweep_stage._all_<token>`, the key range is cut into batches of `SWEEP_DELTA_BATCH_ROWS` rows (default 5,000,000, `0` = off), and each batch keeps the **last version of every key** (the last line wins), checks alternate keys and upserts in its own transaction. Alternate-key duplicates **inside a batch** follow last-row-wins; a row whose alternate key is already used by a different row of the table - also one committed by an earlier batch of the same file - is rejected `ALT_KEY_CONFLICT` (use `SWEEP_DELTA_BATCH_ROWS=0` for the exact single-transaction result). After each batch the log shows the progress and an estimate of the time left. The log shows `batch N/M committed - ...` lines. A failed batch leaves the earlier ones committed and the file unmarked - load it again (idempotent). `--fast-bulk` and small / keyless files are not affected. **`--plain-insert`** (5.92, clash handling since 5.93): each batch first inserts its rows, sorted by partition key and primary key, with `ON CONFLICT DO NOTHING` (no probe, no rollback); only the rows that clash (and rows with a NULL key column) are then probed + upserted in the same transaction. **`--skip-batches N`** (5.92) skips the first N batches that an earlier run already committed and **`--stop-after-batches N`** (5.95) loads only up to batch N (their rows count as `skipped`; both apply to every batched file of the run, so use them with `--filename`; together they load a range of batches). The log names how each batch loaded (`plain insert, X rows left for probe + upsert`), warns `PARTIAL LOAD` when `--stop-after-batches` ended the run early, and prints the batches by mode at the end of the file. Details: `CHANGELOG_v5.96.md`.

### Step 06 options (v5.8.8)

```bash
python3 sweep.py oracle load-data                           # default: rejected rows never fail a file (--max-rejects 0)
python3 sweep.py oracle load-data --max-rejects 10          # fail and roll back a file that reaches 10 rejected rows
python3 sweep.py oracle load-data --fast-bulk               # direct COPY (no temp staging) for bare tables (no keys / FK / CHECK / indexes / triggers), also when they already hold rows; size order
python3 sweep.py oracle load-data --chunk-rows 1000000      # chunk size for big staged files (default 1,000,000; 0 = never chunk)
python3 sweep.py oracle load-data --staging cluster         # big staging tables in UNLOGGED sweep_stage tables (cluster volume), not local temp tables
python3 sweep.py oracle load-data --staging temp            # staging on the local disk (pre-5.6 behaviour)
python3 sweep.py oracle load-data --chunk-min-mb 100        # chunk files of 100 MB (compressed) and up (default 256)
python3 sweep.py oracle load-data --trigger-mode disable    # when session_replication_role is not permitted
```

#### Loading the rejected rows again (`--rejects-only`)

`sweep_ctl.load_rejects` keeps every rejected row with its whole row (`row_data`). After the cause is fixed (the parent rows are loaded, a CHECK is relaxed, an alternate-key clash is resolved) they can be loaded again **without reading the S3 files**:

```bash
python3 sweep.py oracle load-data --rejects-only --dry-run                                  # what would be reloaded, per table and reason
python3 sweep.py oracle load-data --rejects-only --tables bss01001.child_table              # one table
python3 sweep.py oracle load-data --rejects-only --reject-reasons FK_MISSING                # only rows rejected for a missing parent
python3 sweep.py oracle load-data --rejects-only --filename BSS01001.CHILD_part1.csv.gz     # only the rows of one file
python3 sweep.py oracle load-data --rejects-only --overwrite-existing                       # upsert rows whose key is already in the table
```

* **Same checks as a file load** (type, NOT NULL, CHECK, foreign keys, duplicates, alternate keys), one transaction per chunk of `--chunk-rows` rows, tables parents first.
* **Rows that load are removed from `load_rejects`** (in the same transaction). Rows that fail again stay, with the new reason and detail. If one row was rejected for several reasons only the newest entry stays.
* **Existing keys are skipped by default:** a rejected row may be older than what a later file loaded for the same key, so a row whose key is already in the table is left alone (and stays in `load_rejects`); `--overwrite-existing` upserts it instead.
* **Several rejects of the same key:** the newest wins; the older ones are dropped as superseded.
* **Never reloaded:** `DUP_IN_FILE` rows (superseded older versions; only a sample is kept) and rows of files that were rolled back (`file_status = FILE_FAILED`, a sample only).
* A row with a column that the table no longer has loads without that column (a warning names it). The summary shows: rejected rows read, inserted, updated, unchanged, skipped (key exists), rejected again, superseded, removed from `load_rejects`; the report is `oracle/reports/<db>_oracle_06_reload_rejects_report_<ts>.xlsx` (`Reload_Summary`, `Still_In_load_rejects`). A failed chunk changes nothing.
