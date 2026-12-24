# Changelog

All notable changes to the **SWEEP Unified Data Migration Framework** (Oracle & VSAM to AWS RDS Aurora PostgreSQL) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**Maintenance rule:** every change set gets its own version heading. The **newest release is always at the top**; older releases keep their text unchanged below it. Version numbers only increase (`MAJOR.MINOR.PATCH`). The **file name carries the current version** (`CHANGELOG_v<MAJOR.MINOR>.md`); when a new release is added, rename the file to the new version (`git mv CHANGELOG_v5.1.md CHANGELOG_v5.2.md`) and update the links in `README.md` and `docs/project_overview.md`.

---

## [5.96] - 2026-12-23

### Added - `reload-table`: truncate a table and load a new snapshot (both tracks)
- `python3 sweep.py oracle|vsam reload-table --tables ... [--yes] [--no-load] [--skip-inventory] [--lock-timeout 30s] [--bg]`. Without `--yes` it only shows the tables, control entries and files, and what would block it.
- Order: refresh the Step 02 file list (all tables), check that every table has a readable file, then in one transaction `TRUNCATE`, delete the `load_log` / `load_rejects` rows and write a `CLEARED` row to `sweep_ctl.load_audit`, then the normal load step (Oracle with `--plain-insert`).
- It stops before changing anything when a file is missing, a foreign key of a table that is not named references the table, other SWEEP work is running, or the lock is not granted in time. There is no cascade.
- A VSAM table is cleared in all schemas together, because one file feeds many schemas. The load steps are unchanged.
- New: `sweep_reload.py`, `tests/test_reload_table.py`. `pyproject.toml` now also lists `sweep_loadpipe` and `sweep_s3meta`, which were missing.

### Added - `--rejects-only`: load the rows of `sweep_ctl.load_rejects` again (Oracle Step 06)
- `python3 sweep.py oracle load-data --rejects-only [--tables ...] [--exclude-tables ...] [--file ... | --filename ...] [--reject-reasons FK_MISSING,CHECK] [--overwrite-existing] [--dry-run]` rebuilds the rejected rows from their stored `row_data` and sends them through the same staged checks as a file load - **no S3 file is read**. Tables are processed parents first, in chunks of `--chunk-rows`, one transaction per chunk.
- **Rows that load are deleted from `load_rejects`** in the same transaction; rows that fail again stay with the new reason and detail (a row rejected for several reasons keeps only its newest entry). A row whose **key already exists** in the table is skipped and stays (insert-only by default: it may be older than a later load); `--overwrite-existing` upserts it. Several rejects of one key: the newest wins, older ones are dropped. `DUP_IN_FILE` rows and rows of rolled-back files are never reloaded. `--dry-run` lists the rows per table and reason.
- Summary and report (`oracle_06_reload_rejects_report_<ts>.xlsx`: `Reload_Summary`, `Still_In_load_rejects`): read, inserted, updated, unchanged, skipped, rejected again, superseded, removed from `load_rejects`; `read = inserted + updated + unchanged + rejected + duplicates + skipped` is checked before the commit. No change to `load_rejects`.
- New: `oracle/oracle_06_reject_reload.py`, `staged_chunk(..., insert_only=)`; tests `tests/test_reject_reload.py`.

## [5.95] - 2026-12-09

### Added - sweep.env as the central control file; `load-obj --tables`
- **Every setting the code reads is in `sweep.env.sample`** with its default and a description, grouped (workers & tools, timeouts / retries / stall watch, Oracle load behaviour, Oracle staging & batches, VSAM, security). New in the file: `SWEEP_LOAD_TIMEOUT`, `SWEEP_PSQL_TIMEOUT`, `SWEEP_CONNECT_RETRIES`, `SWEEP_FILE_RETRIES`, `SWEEP_FILE_RETRY_WAIT`, `SWEEP_STALL_WARN_MIN`, `SWEEP_HEAD_THREADS`, `SWEEP_DELTA_BATCH_ROWS`, `SWEEP_DELTA_WORK_MEM`, `SWEEP_VSAM_COUNT_ROWS`, `VSAM_MODE`, `VSAM_MAP_ACCEPT`, `VSAM_MAP_MIN`, `VSAM_ANALYZE_MAX_ROWS`, `VSAM_S3_ASSUME_DEFAULTS`, `VSAM_FOLDERS`, `VSAM_BASE`, `VSAM_COPYBOOK_DIR`, `VSAM_MASTER_MAPPING`, `VSAM_MASTER_OVERRIDES`, `NO_COLOR`. Removed (not read by the code): `VSAM_CHUNK_ROWS`, `VSAM_ENABLE_FINTEC`.
- **New variables for flag defaults (Oracle Step 06):** `SWEEP_MAX_REJECTS`, `SWEEP_TRIGGER_MODE`, `SWEEP_FAST_BULK`, `SWEEP_PLAIN_INSERT`, `SWEEP_CHUNK_ROWS`, `SWEEP_CHUNK_MIN_MB` (next to the existing `SWEEP_STAGING` / `SWEEP_STAGING_MIN_MB`). Priority: command-line flag > shell > `sweep.env` > built-in default. A wrong value stops with a clear message. Per-run selectors (`--tables`, `--filename`, `--skip-batches`, `--reload`, ...) stay flags only. VSAM Step 07 is unchanged.
- **`sweep.py check` lists every variable** as `[+] NAME ---- value  (default | env file | shell)`, grouped like the file; other variables of the env file follow (secret-looking names show `****`). The `PG*` and `AWS_*` settings and the S3 buckets are not listed (`check` shows them in their own lines).
- **`tests/test_env_registry.py`** keeps the registry (`ENV_REGISTRY` in `sweep_common.py`), the code and the sample file in step: a setting that the code reads but the registry lacks fails the test.
- **Oracle `load-obj --tables` / `--exclude-tables`** (`table` or `schema.table`, comma-separated), e.g. `load-obj --stage pk --schemas bss01001 --tables brokeraccountdetail`.
- **`load-obj` statements have no time limit** (the 2-hour `SWEEP_PSQL_TIMEOUT` killed a primary key build on `brokeraccountdetail`). While a statement runs, every `SWEEP_STALL_WARN_MIN` minutes (default 20) a warning logs what the database sessions are doing (wait event, blocker).
- Docs: `docs/flag_arguments.md`, `docs/commands_oracle.md`, `docs/sweep_outputs.md` (also the `skipped` counter, `rows_in_skipped_batches` and `batch_modes`).

### Added - `--stop-after-batches N` (Oracle Step 06, batched loads)
- Stops after batch N: the later batches are not loaded and their rows are counted as `skipped`, so the counts still reconcile. With `--skip-batches` it loads a range (`--skip-batches 1 --stop-after-batches 2` = batch 2 only). The log shows `PARTIAL LOAD` with the batches loaded and the `--skip-batches` value to load the rest; the file is still recorded as loaded. `--skip-batches` at or above the last batch to load fails the file before anything is loaded. The report line is now "in batches not loaded".

### Fixes (Step 01)
- **`oracle extract` crashed with `dict contains fields not in fieldnames: 'check_condition'`** when the dump had a `CREATE TABLE` with inline keys before the first `ALTER TABLE ... ADD CONSTRAINT`: the CSV writers took their columns from the first row. They now use the fixed header of each file (missing values blank), and the inline-constraint rows carry `check_condition`.
- **A leftover `sweep_meta.sql` in `oracle/inputs/` was read as the Oracle dump.** Steps 01, 04 and 08 now use one finder (`find_oracle_dump`): `--file`, else `oracle_master_ddl.sql`, else the first `*.sql` / `*.ddl` / `*.txt` in `oracle/inputs/`.

## [5.94] - 2026-12-07

### Added / Changed
- **`sweep.py check` lists the env file's variables.** A new block shows every variable of `sweep.env` (or `sweep_env.sh`, `qa.env`, `.env`) with the value in force; `(shell)` marks a value your shell overrides. The database (`PG*`) and AWS settings (`AWS_*`, `ORACLE_S3_BUCKET`, `VSAM_S3_BUCKET`) are left out; a name containing `PASSWORD`, `SECRET`, `TOKEN` or `CREDENTIAL` shows `****`.
- **One `sweep_meta.sql`, in the root folder.** The two identical copies in `oracle/inputs/` and `vsam/inputs/` are replaced by `sweep_meta.sql` next to `sweep.py`; both tracks' Step 05 and `check` use it. The old "skip sweep_meta.sql" name filter of Steps 01 / 04 is gone.
- **VSAM keys come from the `pkey` column of `copybook_mapping`** (`vsam_master_mapping.xlsx`): the key fields of the copybook, separated by comma, semicolon or `+`. A blank `pkey` means no copybook or no key in it: the table is keyless. The `korg_overrides` sheet still wins when it has a key. Removed: the copybook KEY/KEM group as a key source, the `KORG_SHEET` key fallback, and the unique-column candidate discovery of Steps 02 / 03 (`candidate key (not applied)`, `KEY_CANDIDATE_NOT_APPLIED`, `candidate_key_columns`, the `--rows` flag of `vsam inventory`). If the sheet has no `pkey` column, a warning is logged and no table gets a copybook key. `vsam_master_mapping.xlsx` in the repo now has an empty `pkey` column.
- **Oracle DDL parser (Step 01):**
  - a column type that is quoted and schema-qualified (`"SYS"."XMLTYPE"`, `SYS.XMLTYPE`) is read (the column used to be dropped, or typed `SYS`);
  - inline `PRIMARY KEY`, `UNIQUE` and `REFERENCES` on a column become constraints (a primary key column is `NOT NULL`, `is_pk = Y`);
  - inline `NOT NULL` (also `CONSTRAINT name NOT NULL`) becomes a `NOT_NULL` entry, applied as `SET NOT NULL` by `load-obj --stage alter` after the load (not for identity or primary key columns);
  - a column definition the parser cannot read is now logged as a warning instead of being dropped silently.
- Tests: `tests/test_ddl_parser_inline.py`, `tests/test_check_env.py`; the VSAM tests set `pkey` in the copy of the workbook.

### Inputs are not in the repository
- `oracle/inputs/` and `vsam/inputs/` are no longer part of the repository (both are in `.gitignore`); add your own files after cloning: `oracle/inputs/oracle_master_ddl.sql`, `vsam/inputs/vsam_master_mapping.xlsx`, `vsam/inputs/vsam_master_overrides.xlsx`, `vsam/inputs/copybooks/`.
- The Oracle dump moved from `oracle/inputs/oracle_dump/` to `oracle/inputs/` (`ORACLE_DUMP_DIR` is now `ORACLE_INPUTS_DIR`; Steps 01, 04, 08 and the docs follow). Step 01 no longer needs the `sweep_meta.sql` name filter.
- Test copies of the two VSAM workbooks live in `tests/data/`.

### Packaging
- The hand-over package leaves out the `inputs/` folders.

## [5.93] - 2026-12-07

### Changed - `--plain-insert`: a clash no longer rolls the batch back
- The plain insert is now `INSERT ... ON CONFLICT DO NOTHING` (no conflict target) of the batch rows, sorted by partition key + primary key. A row that clashes with the table on the primary key or an alternate key is skipped and the insert goes on - **no rollback, no re-run of the batch**. The rows that went in are removed from the batch staging table; the few rows that are left (clashes, and rows with a NULL key column) run through the normal alternate-key probe + upsert **in the same transaction**: existing key -> updated / unchanged, alternate key used by another row -> `ALT_KEY_CONFLICT`. Counts and rejects are the same as the upsert path.
- Log line per batch: `batch i/N committed (plain insert, X rows left for probe + upsert)`; `batch_modes` counts `plain insert` (the "fallback" mode of 5.92 is gone). A batch of only new rows costs the same as before; a batch with a few clashes probes only those rows.

## [5.92] - 2026-12-07

### Added - `--plain-insert` and `--skip-batches N` (Oracle Step 06, batched loads of big keyed files)
- **`--plain-insert`** (simple on / off flag; combine with `--tables`): every batch first tries a **plain `INSERT`** of its rows - no alternate-key probe, no `ON CONFLICT`, no per-row comparison. The batch rows are created sorted by the **partition key, then the primary key** (read from the catalog), so the insert fills one partition at a time and adjacent index pages; the log shows `rows selected and sorted by ...`. The unique indexes still protect the table: if a row clashes with an existing row (primary key or alternate key) the database raises a unique violation, **that batch rolls back completely** and runs again through the normal alternate-key probe + upsert path (the log names the constraint); the **next batch tries the plain insert again**. Result, counts and rejects are exactly those of the upsert path; only the speed differs. In-batch last-row-wins still runs first. Files that are not batched ignore the flag (a warning says so).
- **`--skip-batches N`**: the first N batches are not loaded - they are known to be committed by an earlier run of the same file (same file, same `SWEEP_DELTA_BATCH_ROWS`, hence the same batches). The file is still read and staged; the rows of the skipped batches are counted as `skipped` (extra summary line and report columns `rows_in_skipped_batches`), so `read = inserted + updated + unchanged + rejected + duplicates + skipped` still reconciles. N at or above the number of batches fails the file before anything is loaded. It applies to every batched file of the run: use it with `--filename`.
- Every committed-batch line names how the batch was loaded (`plain insert`, `fallback to probe + upsert`, `probe + upsert`) and the end of the file prints the batches by mode; the report column `batch_modes` has the same.

### Internal
- `oracle_06_delta`: `plain_insert_statements`, `partition_columns`, `insert_order`, `skipped_sql`, `batch_sql(plain=..., order=...)`; `LoadOutcome` gained `skipped` and `batch_modes`. Tests: plain insert equals the upsert path and sorts, fallback of only the clashing batch (primary key and alternate key), partitioned target, skip batches (plain and upsert) with reconciled counts, skip beyond the last batch, flags exposed.

## [5.91] - 2026-12-07

### Changed - delta mode (Oracle Step 06): the alternate-key pre-pass is gone
A real run (296 million rows, 60 batches) showed the pre-pass costing about 3 h 15 min (60 slices of about 3 min 20 s) and finding nothing, after a prepare step of about 30 min that existed only to feed it. Both are removed: no `_fin` / `_akd` tables, no `distinct keys` count, no `alternate-key pre-pass` log lines. The prepare step is now only the index, the staging check and the batch boundaries.
- **Inside a batch** the last row of every alternate-key value wins (older rows are counted as duplicates / "superseded", one alternate key after the other, as in a normal load).
- **Between batches:** a row whose alternate key is used by a DIFFERENT row that is already in the table - including a row an earlier batch of the same file committed - is rejected `ALT_KEY_CONFLICT` by the alternate-key probe that every batch already ran. A single transaction would let the later row win; this only differs when the same alternate-key value appears under different primary keys in different batches of one file, and it is a counted, visible reject. `SWEEP_DELTA_BATCH_ROWS=0` gives the exact single-transaction result.

### Added
- After every batch the log shows `progress N/M batches, X of Y rows (P%); elapsed ..., average ... per batch, about ... left`.

### Internal
- `StageNames` lost `fin` / `akd`; `parse_prepare` returns `(rows, boundaries)`. Tests: in-batch alternate-key last-row-wins equals the single-transaction result, a clash between two batches is rejected `ALT_KEY_CONFLICT`, two alternate keys inside a batch, progress text.

## [5.90] - 2026-12-07

### Added - VSAM Step 06 `apply-obj`: primary keys are a separate, optional step
The VSAM pipeline now has 8 steps: 01 extract, 02 inventory, 03 type-gate, 04 gen-ddl, 05 apply-ddl, **06 apply-obj (new)**, **07 load-data (was 06)**, **08 validate (was 07)**. Modules: `vsam_06_apply_obj`, `vsam_07_load_data`, `vsam_07_pipeline`, `vsam_08_validate`; log / report / load-log file names follow (`vsam_07_load_data_report_*.xlsx`, `vsam_07_load_log_*.csv`, `vsam_08_validate_report_*.xlsx`).
- `sweep.py vsam apply-obj` (alias `apply-pk`) creates the planned primary keys: the override sheet (`korg_overrides`) key wins, else the copybook KEY group; a table with neither stays keyless. `--tables a,b` keys only those tables, `--exclude x,y` leaves tables keyless (applied after `--tables`), `--schema s`, `--dry-run`. Names may be `table` or `schema.table`.
- **Skip the step and every table stays keyless** (`vsam run-all --skip-apply-obj`, or run `load-data` right after `apply-ddl`); key chosen tables later by running `apply-obj` for them.
- A key that the data cannot take (duplicates / NULLs in the key columns) is not created: the table stays keyless, the log says how many NULL-key rows and duplicated key values, the other tables continue, exit code 1. A table that already has the planned key is left alone; a different existing key is reported, never changed; a key column that is not a table column is reported. Report sheet `PrimaryKeys`; summary counts planned / selected / excluded / created / already in place / failed (by reason).
- Steps 04 / 05: Step 04 only **plans** the keys (`gen_ddl/all_pk.sql`, new `gen_ddl/pk_plan.csv`); Step 05 creates tables only, no key.

### Changed - Step 07 load-data decides per table by the key the table has
- **Table with a primary key:** only valid rows load and are upserted. NULL / blank key rows are rejected (`PK_BLANK`, `PK_SENTINEL`), all-empty rows (`ALL_NULL`), of a repeated key the last row loads and older copies are rejected (`DUP_IN_FILE`, counted as duplicate keys); a key column missing from the file fails the file.
- **Table without a key:** truncated and loaded again on every run; all rows load (duplicates and blank keys too) except records that are entirely empty / 0 / 9 (`ALL_NULL`, now also checked on keyless tables).
- Step 03 only verifies keys (informational); Step 08 reports a planned key that was not applied as `KEYLESS (key not applied)` (not a failure) and fails only when a table's key differs from the planned one.

### Removed
- `--force-pk` (all VSAM steps, `vsam run-all`, `run-all`) and `VSAM_FORCE_PK` (setting it is an error that names Step 06). The legacy VSAM aliases `load-obj` / `load-objects` / `post-load` are gone (they were aliases of load-data).

### Internal
- Step 02 keeps a copybook key whose column is not in the file instead of dropping the whole key, so Step 03 / 04 report it. Golden SQL file updated (ALL_NULL rule on keyless units). Tests: existing VSAM end-to-end tests run through Step 06; new ones cover keyless runs (reload every run, duplicates / blank keys load, empty rows rejected), keys then upsert (DUP_IN_FILE / PK_BLANK), `--tables` / `--exclude` / `--dry-run` / `--schema` / re-run, a key blocked by duplicates and NULLs, a file without the key column, Step 08 key audit, the removed `VSAM_FORCE_PK`.

## [5.89] - 2026-12-06

> `--force-pk` described below was replaced in 5.90 by the separate Step 06 `apply-obj`.

Version numbers run 5.89, 5.90, 5.91, 5.92 ... (two digits after the dot, so they sort correctly).

### Changed - VSAM tables are keyless by default (primary keys only with `--force-pk`)
- **Default run (no flag):** no VSAM table gets a primary key (Steps 03, 04, 05 and 07 ignore every key; Step 04 writes an empty `all_pk.sql`, Step 05 applies none). Step 06 **truncates every table and loads it again on EVERY run** - also when the file did not change (a keyless table can no longer be skipped as "unchanged"). Rows are not de-duplicated and nothing is rejected for a blank key. A table that already has a primary key in the database (created by an earlier `--force-pk` run) is still upserted, never truncated.
- **`--force-pk`** (all VSAM steps and `vsam run-all` / `run-all`; or `VSAM_FORCE_PK=1`): every table gets its primary key and Step 06 upserts on it.
  - Key source, in this order: the **override sheet** (`korg_overrides` of `vsam_master_overrides.xlsx`, overrides everything) -> the **copybook** KEY group -> mapping-sheet key. A table is keyless only when neither the override sheet nor the copybook names a key; a table that has a key is **never loaded keyless**.
  - A key column that is **missing from the file** (or cannot be mapped to a file column) fails that file in Step 06 (`PK_ERROR`, reported by Step 03; nothing is loaded, the table is not touched). The other tables still load. Step 04 reports the key column that is not a table column and creates no key for it.
  - **Blank / NULL key rows** are rejected (`load_rejects`, reason `PK_BLANK` / `PK_SENTINEL`). **Duplicate keys** inside a file: the last row loads, older copies are rejected as `DUP_IN_FILE` and counted as "duplicate keys". Duplicates no longer fail Step 03.
  - Step 07 audits keys only in this mode (`MISSING_PK` / `MISMATCH` fail the validation); keyless tables are reported as `OK (NO_PK, keyless)`.

### Added - clearer numbers in the logs, the summaries and the reports
- Step 06 logs, per table: `Started: ... (upsert on K (key: OVERRIDE) | truncate + reload, no key; N row(s) in the table now ...)` and `table: before -> after row(s) (N removed by truncate)`; the end-of-step SUMMARY shows `primary keys` mode, unchanged rows, duplicate keys, blank/NULL key rows, tables upserted vs. truncated + reloaded, rows removed by truncate, files failed on the primary key, and a **`rows reconcile`** line (`read = inserted + updated + unchanged + duplicates + rejected` -> `OK` / `MISMATCH`).
- `LoadSummary` report columns: `PK source`, `load strategy`, `table rows before`, `rows removed by truncate`, `table rows after`, `blank/NULL key rows rejected`, `duplicate key rows rejected (older copies)`, `PK failure` (`n/a` where a number does not apply).
- Steps 03 / 04 / 05 / 07 summaries: primary-key mode, files / tables with and without a key, key sources (override / copybook / candidate), blank/NULL and duplicate key rows, key errors.
- `SWEEP_VSAM_COUNT_ROWS=0` skips the exact `count(*)` of a table before its load (the before / removed numbers then show `n/a`); the default counts, which can take a while on a very large table.

### Fixed
- Step 02: a copybook key column that is not in the file no longer silently drops the whole key (the table used to load keyless); the key is kept so Step 03 reports it.

### Internal
- `force_pk_enabled()` in `vsam/common_config.py`; `sweep.py` forwards `--force-pk` to Steps 03-07 and to `vsam run-all` / `run-all` (including `--bg`).
- Tests: the existing VSAM end-to-end tests run with `VSAM_FORCE_PK=1`; new ones cover the keyless default (no key, reload on every run, duplicates and blank keys kept), an existing key still upserting without the flag, a missing key column, NULL and duplicate keys, Step 07 key audit, and the CLI flag.

## [5.8.8] - 2026-12-05

### Added - delta mode: big keyed files load in committed batches (Oracle Step 06)
A big file that repeats keys (a delta: several versions of the same row, the **last line wins**) used to be one transaction that staged, probed and sorted tens of millions of rows at once and piled up dead row versions that every probe had to walk. There is no new flag: a file that takes the chunked staged path (compressed size >= `--chunk-min-mb`, default 256 MB, `--chunk-rows` > 0) **and** has a primary / unique key to upsert on is now loaded in four phases. `--fast-bulk` (fresh loads into bare tables) is unchanged, and so are small files and keyless tables.
1. **Stage** - the file is streamed in chunks and checked exactly like before (type, `NOT NULL`, `CHECK`, foreign keys; rejects are recorded). Every valid row goes into ONE committed UNLOGGED table `sweep_stage._all_<token>` with its record number. The target is not touched. `--max-rejects` is enforced here, before any batch.
2. **Prepare** - an index on key + record number; the key range is cut into batches of about `SWEEP_DELTA_BATCH_ROWS` rows (default **5,000,000**) so that every version of a key falls into the same batch. With alternate unique keys a **pre-pass** works over the last version of every key in hash slices that fit in memory and marks the rows that lose an alternate-key duplicate (last row wins, as in a normal load), so the result does not depend on where a batch ends.
3. **Batches** - one transaction per batch: take the batch rows, keep the last version of every key (older versions are counted as duplicates, "superseded"), drop the alternate-key losers, probe the alternate keys against the target, upsert, `COMMIT`; counters and rejects are committed with the batch. A transient error (S3 / connection) re-runs only that batch (an upsert is idempotent).
4. **Finish** - row-count check over all phases (`read = inserted + updated + unchanged + rejected + duplicates`, and every staged row reached exactly one batch), rejects and the `load_log` row, staging dropped.
- The log shows every phase and batch (`batch 3/8 committed - 5,000,000 rows: ... inserted, ... updated, ... unchanged, ... rejected, ... superseded/duplicate`) plus the step timings and the alternate-key plan of each batch.
- `SWEEP_DELTA_BATCH_ROWS=0` turns it off (the old single transaction, chunked). `SWEEP_DELTA_WORK_MEM` (default `1GB`) is the `work_mem` of a batch and of the prepare steps.

### Changed - behaviour of a big keyed file
- **No longer all-or-nothing:** a failure in phase 3 leaves the batches that already committed in the target; the file is not marked as loaded and the error says how many batches are committed. Load it again to reload it from the start - the result is the same. A failure in phase 1 or 2 changes nothing in the target.
- Needs the `sweep_stage` schema (created automatically when the loading role may; see `--staging`) whatever `--staging` says. Delta staging tables have a name derived from the file, so the leftovers of a crashed run are replaced by the next load of that file; a failed load drops them.
- Only a sample (200 rows per batch) of the superseded rows keeps its data in `sweep_ctl.load_rejects`; all of them are counted in the summary and the counters.

### Internal
- `staged_chunk` was split (`staged_validate`, `counts_echo`, `rejects_echo`, `max_rejects_sql`); the SQL text is unchanged (golden files untouched). New module `oracle/oracle_06_delta.py`; `StageNames` gained the delta tables.
- Tests (`tests/test_delta_load.py`, 21): same result and counts as one transaction (repeated keys inside / across batches and chunks, composite text key, partitioned target, NULL in a unique key), alternate-key losers decided over the whole file, alternate keys held by rows already in the table, two alternate keys, rejects (type / NOT NULL / CHECK / FK) reconcile, reject limit stops before the table is touched, failure in batch 2 keeps batch 1 and a rerun completes, only the failed batch re-runs after a transient error, truncated stream, leftover staging of a crashed run, keyless / small / `0` stay on the old paths, settings and batch predicates. The older chunked-path tests now pass `delta_rows=0`.

---

## [5.8.6] - 2026-12-04

Load diagnostics and a safer key probe, after two big loads of a 759-partition table stalled for 10-16 hours inside the alternate-key probe (`ALT_KEY_CONFLICT`) while the sessions were busy on the CPU with no wait event.

### Changed - key probes never scan sequentially
- `probe_guard_begin` / `probe_guard_end` (primary-key `_existing`, foreign-key and alternate-key probes; Oracle and VSAM) now also switch `enable_seqscan` off (transaction-local) next to hash / merge joins. A partition that looks empty or small to the planner, or has no statistics, can no longer be read in full for every staged row. The staged table itself is still read normally (it has no index).

### Added - step timing, plan log and stall watch (chunked Oracle loads)
- Every step of every chunk is logged with its duration: `chunk 7: read, validated and staged (+141.0 s)`, `... duplicates inside the file`, `... foreign key probes`, `... alternate key probe <key>`, `... upsert`. The messages are `RAISE NOTICE '@@SWEEP@@ ...'` lines of the load script, delivered to the log the moment psql prints them (stderr is read line by line; the tagged lines are removed from the error text).
- Before each alternate-key probe the load runs `EXPLAIN (COSTS OFF)` **inside its own transaction** and logs a summary: `plan of alternate key <name> (chunk N): join=Nested Loop, index scans=759, bitmap scans=0, seq scans=1` - the plan that is really used, which no other session can see.
- **Stall watch (all loads, Oracle and VSAM):** when nothing has been fed, printed or finished for `SWEEP_STALL_WARN_MIN` minutes (default **20**, `0` = off) a warning lists every active SWEEP session with its wait event (or "running on the CPU"), transaction / statement age, blocking pid and the start of the running statement; it repeats every N minutes.
- The single-pass SQL of non-chunked loads is unchanged apart from the probe guard line above (golden files regenerated: only the two `enable_seqscan` lines differ).
- Tests: guard SQL, timing / plan SQL only with `diag`, notices delivered while psql runs and kept out of stderr, stall callback (stream and single script, none for a quick load), `log_stall` content, defaults of `SWEEP_STALL_WARN_MIN`, a real chunked load logging steps and plan, and a partitioned target with an alternate key (conflict found, probed through the partition indexes).

---

## [5.8.5] - 2026-12-03

### Added - automatic file retry (Oracle and VSAM Step 06)
- A file load that fails on a **transient network / server error** is now reloaded from the start, up to `SWEEP_FILE_RETRIES` more times (default **2**; `0` = never) with a growing pause (`SWEEP_FILE_RETRY_WAIT`, default 30 s, then 60 s). Transient means: S3 stream reset / `download failed` / `data feed failed` / gzip `unexpected end of file`, and a lost or terminated connection (`connection to server was lost`, `SSL connection has been closed unexpectedly`, `terminating connection due to administrator command`, server shutting down). A file load is one transaction, so the failed attempt has rolled back completely and a retry is safe; every attempt gets a fresh S3 stream.
- Never retried: data errors (rejects over `--max-rejects`, row-count check, constraint / type errors) and `SWEEP_LOAD_TIMEOUT` expiry. Only stderr is examined (stdout carries row data). `sweep.py stop` ends the whole job process group, so a stopped job does not retry.
- Each retry is logged as a warning (`attempt 1 failed with a transient error, reloading the file from the start (attempt 2 of 3) in 30s - <reason>`); the file is FAILED only after the last attempt.
- Tests: error classification, retry loop (success on retry, give-up with growing waits, data errors / `0` never retried, stdout ignored, defaults + env), and three real loads whose S3 stream breaks once (chunked, single pass) or always.

---

## [5.8.4] - 2026-12-03

### Changed - no time cap on a single file load
- `SWEEP_LOAD_TIMEOUT` now defaults to `0` = **no limit** (was 6 h): a single file load, Oracle or VSAM, takes as long as it needs. Set `SWEEP_LOAD_TIMEOUT=<seconds>` to bring a cap back; on expiry psql and its S3/gzip pipeline are still killed together. `statement_timeout` / `lock_timeout` were already 0 for loads; `SWEEP_PSQL_TIMEOUT` (2 h, ordinary psql calls) is unchanged.
- A hung load (stalled S3 stream, lock wait) no longer ends by itself; stop the job with the job-control `stop` command.
- Test: the default is no limit and the env var still sets a cap.

---

## [5.8.3] - 2026-12-03

### Changed - integer COMP-3 and signed DISPLAY fields are varchar too
- **Every integer field without `V` that is COMP-3 or DISPLAY becomes `varchar(n)`, signed or not** (`PIC S9(07) COMP-3`, `PIC S9(5)`, `PIC 9(7)`). Fields such as `STMTDT` / `STARTDT` that carry values like `2024_01_15` or `2024-01-15` therefore load unchanged instead of being rejected as `BAD_VALUE` by a `numeric(7,0)` column. No field names are involved; Step 03 widens the column to the longest value in the file (`varchar(10)` for `2024-01-15`).
- Fields **with decimals** (`S9(7)V99 COMP-3`) stay `numeric(p+s, s)`; COMP / COMP-4 / COMP-5 / BINARY stay `smallint` / `integer` / `bigint`; COMP-1 / COMP-2 unchanged.
- Upgrade note: tables created under 5.8.2 with `numeric(n,0)` columns of this kind must be dropped and recreated (Step 04 + Step 05).
- Tests: type mapping (COMP-3 / DISPLAY integer, `S9(07) COMP-3`, decimals and COMP unchanged), copybook parser expectations.

---

## [5.8.2] - 2026-12-02

### Changed - VSAM types simplified: no date conversion, text for X(n) and unsigned 9(n), exact widening
- **All date / timestamp conversion is removed** (`vsam/common_dates.py`, the Step 03 date detection and `date_formats` profile key, the SQL helpers `sw_dsent` / `sw_iso` / `sw_ts_ok` and the date branches of Step 06). Date fields load exactly as their copybook type says; sentinels such as `0000000` are no longer turned into NULL by a date rule.
- **`PIC X(n)`, `PIC A(n)` and unsigned display `PIC 9(n)` -> `varchar(n)`.** Leading zeros are never removed; only trailing whitespace is trimmed on load. Signed / decimal zoned fields (`S9(p)`, `9(p)V9(s)`) and COMP / COMP-3 / COMP-1 / COMP-2 keep the standard mapping (`numeric`, `smallint`, `integer`, `bigint`, `real`, `double precision`).
- **Step 03 widens varchar columns to the exact longest value** (`varchar(longest)`, trailing spaces ignored; the old `longest + 4` and the `char(n)` inference are gone). A later file with a longer value is rejected as `BAD_VALUE`.
- Keys that are unsigned `PIC 9(n)` (for example the korg) are now `varchar` keys; the schema routing already works on the text value.
- Existing tables created with the old numeric / `timestamp` / `char` types must be dropped and recreated (Step 04 + Step 05).
- Tests: type mapping, exact widening, no date conversion (types, copybook parser, end-to-end with leading zeros and text dates); date tests removed; golden VSAM SQL regenerated.

---

## [5.8.0] - 2026-12-02

### Fixed - index probes of the staged load (Oracle Step 06; VSAM `_existing` too)
- The alternate-key (`ALT_KEY_CONFLICT`), FK (`FK_MISSING`) and `_existing` (primary-key semi-join) probes were planned as hash joins that read the WHOLE target / parent (a staged table has no statistics), filling Aurora's local `pgsql_tmp` on a 5.5-billion-row partitioned target (`No space left on device`). Now: one `ANALYZE` of the staged table per chunk (only when the plan has a probe), and the probes run inside `probe_guard_begin/end` (hash / merge joins off, `SWEEP_ALT_KEY_TEMP_LIMIT_GB` temp-file cap, default 100, `0` = none; a missing privilege for the cap is swallowed). FK probes are forced only when the parent has a valid unique index on the referenced columns (`parent_indexed`, new in `load_table_meta`), otherwise one warning per file. Log line `index-probe guard: ...` once per file; warning when a partitioned table has unique indexes only on its partitions. Default `--chunk-rows` is now **1,000,000** (was 2,000,000). Ported from sweep 7.3.3.

### Changed - VSAM tables in every active schema
- **Step 04 generates every table of the mapping workbook in every active schema** (the korg value of any row can route it to any of them): tables x active schemas of `schema_mapping`, `bcs` included - e.g. 59 tables x 10 schemas = 590. Inactive schemas get none (their rows go to `bcs`). Step 05 applies them and the primary keys, so Step 4's and Step 5's counts show the full set.
- Before, only sources with an S3 file (Step 02 status READY) got tables. A mapping entry **without an S3 file** is now built from its copybook (copybook column names, standard types, key from the KEY group / `korg_overrides`) and logged as `no S3 file mapped`; if a file with different headers arrives later, drop that table and re-run Steps 04-05. An entry whose copybook has no extracted columns is skipped with a warning; a table written `schema.table` in the sheet goes to that schema only.
- Test: tables of the mapping exist in all 10 active schemas (none in the inactive ones), with columns and the key in each.

---

## [5.7.0] - 2026-12-01

VSAM data types, dates, Agiletic and step summaries. The Oracle track is unchanged.

### Changed - column types (Step 01 mapping, Step 03 profile, Step 04 DDL, Step 06 load)
- **Standard COBOL -> PostgreSQL mapping** (`common_copybook.sql_type`): `PIC X(n)`/`A(n)` -> `varchar(n)`; COMP-3 and zoned DISPLAY `S9(p)V9(s)` -> `numeric(p+s, s)` (so zoned integers are now `numeric(p,0)`, not `integer`/`bigint`; keys included); COMP / COMP-4 / COMP-5 / BINARY `S9(1-4)` -> `smallint`, `S9(5-9)` -> `integer`, `S9(10-18)` -> `bigint` (an unsigned 9-digit one -> `bigint`); COMP-1 -> `real`; COMP-2 -> `double precision`. `merge_type` keeps `numeric(p,0)`, picks the wider integer type and merges char / varchar.
- **The data only decides:** date columns (below); `char(n)` vs `varchar(n)` for `PIC X(n)` (`char(n)` when every non-empty value has exactly n characters, otherwise `varchar(n)`); and widening - a value longer than n makes the column `varchar(longest + 4)`. **Removed:** the `YYYY-MM-DD` -> `date` / `YYYY_MM_DD` -> `varchar(10)` regex detection in any column and the "wrong type -> text" fallback (`TYPE_FALLBACK_TEXT`). A value of the wrong type is rejected as `BAD_VALUE` when loading and the column is counted under "columns with type issues". `bytea` is never inferred.
- **Date columns -> `timestamp without time zone` (no `date` type anywhere).** A column is a date column when its table column or copybook field name has a `DATE` or `DT` word (`AUDIT_DT`, `ACCT_DATE_OPEN`, `TRANS_DATE`; word boundaries only). Step 03 checks ALL values (sentinels ignored) against `CYYMMDD` (C=0 -> 19YY, C=1 -> 20YY), `YYYYDDD`, `YYYYMMDD`, `YYMMDD` (00-49 -> 20YY, 50-99 -> 19YY), `YYYY_MM_DD`, `YYYY-MM-DD`, `YYYY/MM/DD`, `MM/DD/YYYY` and ISO timestamps (`YYYY-MM-DD HH:MM:SS[.ffffff]`, also with `T`); the one format that fits every usable value (`CYYMMDD` first when both 7-digit formats fit) is saved in the profile (`date_formats`) and Step 06 converts with it in SQL (`pg_temp.sw_iso`, `sw_ts_ok`, `sw_dsent` - kept in step with the Python rules by a test). Sentinels (all 0s or all 9s without separators: `000000`, `9999999`, `0000-00-00`, ...) load as NULL; `9999-12-31` stays a real date; any other invalid value is rejected (`BAD_VALUE`). A date-named column whose values do not fit one format (or have no usable value) keeps its standard copybook type and is listed as a type issue. New module `vsam/common_dates.py`.
- **Agiletic = every other company:** all inference branches (Steps 03 and 04) and `infer_columns_from_df` are gone; types and keys come from copybooks. A file without a copybook gets text columns from its headers, no key (candidates are still only reported).
- **`--rows N|all` (default all)** on `vsam inventory` (key-candidate sample, was a hard-coded 5,000) and `vsam type-gate` (was env `VSAM_ANALYZE_MAX_ROWS`).

### Changed - primary keys
- **Step 05 applies the primary keys** (`all_pk.sql`, idempotent; a key that cannot be applied is an error, exit code 1) and **Step 06 only loads data**: a table that lacks its key is an error ("run Step 05"). A table Step 06 has to create itself still gets its key.

### Changed - step summaries (accurate, exactly these fields)
- Every VSAM step 1-6 ends its log with the requested block: Step 1 copybooks / fields (real, filler) / keys (single, composite) / without keys; Step 2 files in S3 (all versions) / total size / mapped / not mapped / tables to be loaded per schema (every listed schema, also with 0); Step 3 files profiled / files with pk (candidate, copybook) / PK passed / PK failed / korg column / columns with type issues; Step 4 schemas / tables / pk generated; Step 5 schemas / tables / pk applied; Step 6 files (loaded, failed, skipped) and rows (inserted, updated, skipped = unchanged + duplicates, rejected) plus the cluster-staged count. Counts are taken from the actual results (Step 5 counts only this run's tables; Step 3's "korg column" no longer counts files without one; "PK failed" means a copybook key that failed, not "has no key"). A test runs steps 1-6 and checks the numbers.

---

## [5.6.0] - 2026-11-30

### Changed - staging of big files (both Step 06 loaders)
- **Big staging tables moved from TEMP tables to UNLOGGED tables in the new schema `sweep_stage`.** Observed on a Day-2 load of two 4.6 GB part files (db.r6g.2xlarge): `could not extend file "base/<db>/t36_<n>" with FileFallocate(): No space left on device`. A `t<backend>_<n>` file is a temp table, which lives on the instance's small LOCAL disk. **Correction of the 5.4.1 text:** chunking does *not* bound local-disk use - PostgreSQL deletes the file of a dropped or truncated table only at COMMIT, so inside one transaction per file the staging of all chunks is on disk at the same time (chunking still bounds memory and sort work; the comments, `--chunk-rows` help and docs say so now). UNLOGGED tables live on Aurora's auto-growing cluster volume and write no WAL.
- The one-transaction-per-file guarantee, counters, rejects, row-count check, `load_log` / `load_rejects` rows and all results are unchanged. Tables are created inside the file's transaction (a failure or killed connection rolls them back, a success drops them explicitly before the COMMIT). Moved: Oracle `_raw`, `_stg`; shared `_existing`; VSAM `_raw<i>`, `_s<i>`, `_ex<i>`. `_c`, `_rej`, `_route` stay TEMP. Fast bulk (no staging) is untouched. Names come from one helper (`sweep_loadpipe.StageNames`: temp mode = byte-identical SQL to 5.5.0, checked against golden files; cluster mode = `"sweep_stage"."_raw_<token>"`, token = 8 characters, unique per load).
- **Switch:** `--staging auto|cluster|temp` and `--staging-min-mb N` on `sweep.py oracle load-data` / `vsam load-data`, env `SWEEP_STAGING` / `SWEEP_STAGING_MIN_MB` (flag > env > default `auto` / `256`). `auto`: a load of at least 256 MB (compressed) uses cluster staging, smaller ones keep TEMP tables (faster, no catalog churn); for VSAM the sizes of all files of one load (a keyless table's group) are added. `temp` = the 5.5.0 behaviour. Cost note: cluster storage is slower and billed per I/O on standard Aurora.
- **Schema:** `CREATE SCHEMA IF NOT EXISTS sweep_stage` in both `sweep_meta.sql` files and, once at the start of a Step 06 run (only when cluster staging can be used), by the loaders; a role without `USAGE` / `CREATE` gets a clear message (how to create/grant it, or use `--staging temp`). Every catalog scan ignores it (Steps 02, 05, 07, 08 and the VSAM Step 05); the DDL-history event-trigger functions skip `sweep_stage` objects so the immutable `sweep_ctl.ddl_history` is not filled by staging tables (re-run Step 05 without `--skip-meta` on an existing database to update the functions).
- **New command `python3 sweep.py cleanup-stage [--dry-run] [--lock-timeout 2s]`:** lists the tables in `sweep_stage` with sizes, drops them (a table that cannot be locked is reported and skipped) and prints the space freed; exit code 0 when nothing is left behind. Tables are created inside the load's transaction, so any visible table is a committed leftover.
- Logging: the "Started stream" line names the staging (`staging: cluster because 4,600 MB >= 256 MB`); the Step 06 summaries count the files staged on the cluster volume; Oracle `File_Execution_Details` has a `staging` column.

---

## [5.5.0] - 2026-11-30

### Changed
- **`--fast-bulk` (Oracle Step 06) now works for tables loaded from several part files.** Part files of one table (`BROKERACCOUNTDETAIL_202345.csv.gz`, `_202350`, ...) used to take the fast path only for the first file; the "table is not empty" rule sent every later file to the slower staged load. That rule is gone: a table that already holds rows can take the direct COPY.
- **Only a BARE table qualifies.** The staged load is used when the table has ANY of: a primary key or unique constraint, a foreign key, a CHECK constraint, ANY index (unique or not, partial, expression, valid or invalid - including indexes on the child partitions of a partitioned table), ANY user trigger (not internal ones, enabled or disabled), or when the file carries a `GENERATED ALWAYS` identity column. NOT NULL columns (COPY enforces them; a NULL fails the file, which rolls back and can be retried), identity `BY DEFAULT` and serial defaults do not block.
- **The warning names the object** that forced the staged path, e.g. `--fast-bulk skipped for bss01001.t - using the staged load: table has index idx_x`, `... table has trigger trg_t (disabled)`, `... table has index idx_child on t1 (partition)`. A non-empty bare table no longer produces the old "table is not empty" warning.
- Reported rows of a fast-bulk file are the rows copied by that file (`COPY n`), never a table count. Parallel workers can copy into the same table at the same time. The staged path is unchanged.
- `load_table_meta` also returns `indexes` (all indexes, partitions included) and `all_triggers` (all non-internal triggers, with enabled state) and `table`; the existing `keys`, `checks`, `fks` and `triggers` fields are unchanged. `fast_bulk_blockers(meta, header_cols)` lost its `table_is_empty` argument.
- Not added: the dry run does not report the load path per file (it makes no database calls by design).

---

## [5.4.2] - 2026-11-25

### Fixed
- **"Row count check failed: N rows read but N+k accounted for" (Oracle and VSAM Step 06).** `rejected` (and `dup`) were counted as rows of the temp reject table, which holds one entry per *reason*. A source row that broke several rules at once (two empty NOT NULL columns, NOT NULL + CHECK, two missing foreign-key parents, ...) was therefore counted more than once and the file rolled back. They now count **distinct rows**; every reason is still listed in `sweep_ctl.load_rejects` and the Rejected_Rows sheet. The Excel `rows_rejected` / `skipped recs` figures count rows as well. Tests added for one-pass and chunked loads (Oracle) and VSAM.

---

## [5.4.1] - 2026-11-24

Fix for "could not extend file ... No space left on device" when loading a 4.5 GB Oracle file (the staged path kept the whole file in local temp tables).

### Changed
- **Chunked staged load (Oracle Step 06):** files of at least `--chunk-min-mb` (default 256 MB compressed) are staged in chunks of `--chunk-rows` records (default 2,000,000) inside the **same single transaction**. The rows are fed through the psql script (`\copy ... FROM STDIN`), each chunk is validated and applied and its temp tables are emptied, so temp storage holds one chunk instead of the whole file. Record boundaries are quote-aware (multi-line quoted fields are never split). Counters, rejects, `--max-rejects` and the row-count check are cumulative over all chunks; a broken source stream or any error rolls the whole file back. A duplicate key that appears in two different chunks is applied as an update (last row wins) instead of being dropped as `DUP_IN_FILE`. `--chunk-rows 0` turns it off. Report column `load_path` shows how each file loaded.
- **`--fast-bulk` now also accepts tables with NOT NULL and identity columns** (it was silently skipped for them - e.g. every table with an identity id - so the staged path filled the temp storage). `COPY` enforces NOT NULL itself (one NULL fails the file); identity columns are `GENERATED BY DEFAULT`. Primary / unique keys, CHECK, foreign keys, a non-empty table or a `GENERATED ALWAYS` identity column in the file still use the staged path.
- **When `--fast-bulk` is not used, the log says why** (`--fast-bulk skipped for schema.table - using the staged load: table has a primary / unique key (...)`).
- Staging code split into prologue / chunk / epilogue pieces (`staged_prologue`, `staged_chunk`, `staged_epilogue`); `run_psql_script_stream` and `chunked_script` added; `parse_output` handles repeated echoes.

### Not changed
- VSAM Step 06 still stages whole files (VSAM files are much smaller); chunking can be added the same way if needed.

---

## [5.4.0] - 2026-11-19

Oracle Step 06 refinements, a VSAM Step 06 rewrite on the same workflow, and housekeeping.

### Removed
- **VSAM `--mode {default,data}`**: only the former `default` behaviour remains (primary keys are always applied before loading). The `DIRECT_INSERT` branch of the load strategy is gone.
- **`--latest-only` / `--latest-version-only`** (VSAM Steps 02, 03, 06, `sweep.py`, report field `latest_only_mode`): "newest version per (company, source file)" is now **always on** - VSAM files are full snapshots.
- **`VSAM_VERSION_MODE`, the load-policy code and the `loadpolicy_overrides` sheet** of `vsam_master_overrides.xlsx` (`version_mode_for`, `load_policy`, `load_policy.csv`).

### Changed - Oracle Step 06
- **`--max-rejects` now defaults to `0`**: valid rows always load; rejected rows never fail a file. Only technical errors (a row-count mismatch, a broken stream) roll a file back. `--max-rejects N` still fails a file that reaches N rejects.
- **Only rows that differ are updated:** `ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)`. A `modifieddate` / `modifiedby` that comes from the file counts as a change; values the tool sets itself are not compared. `unchanged` = identical rows (not touched); the row-count check still balances. Inserts and updates are now told apart by the keys that existed before the statement, so the counts are also correct on **partitioned tables** (`RETURNING xmax` failed there with "cannot retrieve a system column in this context").
- **Parent tables first** (`oracle/oracle_06_order.py`): the load order comes from the foreign keys extracted in Step 01 (plus live FKs in PostgreSQL) and runs **level by level** - all files of a level finish before the next level starts, parallel workers inside a level; self-references and cycles share a level. Foreign keys stay on and the `FK_MISSING` check stays. `--fast-bulk` loads smallest to largest instead. New `load_level` column in `File_Execution_Details`.
- **New / re-delivered S3 files are detected by S3 metadata, not just by URI:** Step 02 writes `s3_last_modified`, `s3_etag`, `s3_size` to the file map; `sweep_ctl.load_log` gets the same three columns (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` in both `sweep_meta.sql` files and the VSAM control DDL); a file is already loaded only if its status is `SUCCESS` and all three values equal what S3 reports now. Step 06 checks the object (HEAD) right before loading and stores what it saw; Step 08 uses the same comparison (`s3_files_current / changed / pending`, parity status `S3_CHANGED_NOT_RELOADED`). `--reload`, `--file`, `--filename` still force a load. `load_log` stays one row per URI. Rows loaded by earlier versions (no metadata) are treated as loaded; use `--reload` to re-verify them.

### Changed - VSAM Step 06 (rewrite, same workflow as Oracle)
- **Staged, set-based, one transaction per file** (`vsam/vsam_06_pipeline.py`): bulk `\copy` into a raw temp table (columns via the Step 02 column map), validation and routing in SQL, upsert, row-count check (`read = inserted + updated + unchanged + rejected + duplicates`), `load_log` rows, `COMMIT`. No more 10,000-row `INSERT ... VALUES` batches; a failed file leaves no partial data.
- **Schema routing in SQL:** `korg` last 3 digits -> active schema; unmatched, sentinel or inactive values -> `bcs`; files without copybook and korg go entirely to `bcs`.
- **Keys:** only the copybook KEY-group key (every key column ACCEPTED) or a `korg_overrides` key is applied - never a guessed one. A key that cannot be applied (duplicates, key columns missing from the file) is an **error**: Step 03 reports `PK_ERROR` (the key stays visible instead of silently becoming "no PK"), Step 06 does not load the source. A file without a copybook is loaded keyless. Step 03's uniqueness check ignores blank / placeholder keys (they are rejected at load).
- **Keyless tables (snapshot replace):** all files of one keyless table are loaded in a **single transaction on one connection** (several `\copy` into temp tables, `TRUNCATE` + `INSERT`, `load_log` rows, `COMMIT`); if any file fails, the table keeps its old data. The persistent `<table>__sweep_stg` table is gone. An older snapshot never overwrites a newer one; partial runs still need `--force-truncate`.
- **Bad values are rejected, not NULLed:** `BAD_VALUE` (detail = column and value) goes to `sweep_ctl.load_rejects`. Dates such as `9999-12-31` are valid and kept.
- **Blank / placeholder key rows are reported:** every skipped row is written to `load_rejects` with `PK_BLANK`, `PK_SENTINEL` or `ALL_NULL` and the row as JSON. New sheets `Reject_Summary` and `Rejected_Rows`; `LoadSummary` gains `inserted`, `updated`, `unchanged`, `rejected by reason`, `duplicates dropped`.
- **`--max-rejects` (default 0)** and **`--reload`** are available for VSAM. Unchanged files (S3 LastModified + ETag + size) are skipped; a keyless shared table reloads **all** of its files when **any** of them changed, keyed tables load only the changed ones. Keyed tables never delete rows that are missing from a newer snapshot (intentional).
- Shared building blocks moved to `sweep_loadpipe.py` (reject table, upsert SQL, table metadata, output markers) and `sweep_s3meta.py` (S3 metadata).

### Added
- **PostgreSQL 16+ start-up check** (`check_postgres_version`) in both Step 06 loaders and `sweep.py check`, with a clear message (`pg_input_is_valid` is required).
- **Cleaner end-of-step summary:** every step now ends with one compact, aligned summary block (a single log record with dotted leaders, grouped sections for Steps 06) instead of a box of separate log lines.
- Tests: parent-first ordering, `IS DISTINCT FROM` counts (incl. partitioned tables), S3-metadata change detection, VSAM staged load (one transaction, no partial data), `BAD_VALUE` / `PK_*` / `ALL_NULL` rejects, keyless shared-table replace, SQL ports of the Python PK / routing rules, version check, summary format.

### Fixed
- User-facing messages and help texts say `python3` (Amazon Linux), e.g. `python3 sweep.py oracle gate`.
- `python3 sweep.py oracle gate` hint in Step 06 pointed to a non-existent `gate` top-level command.

---

## [5.3.0] - 2026-11-19

Oracle Step 06 robust load release. The VSAM track is unchanged apart from the shared control-schema DDL.

### Added
- **Triggers are off while code loads data.** Each file load runs `SET LOCAL session_replication_role = replica` (transaction-scoped, no table lock), so user triggers do not fire and are back on automatically at commit/rollback. When the role may not set it (non-superuser), the load falls back to `ALTER TABLE ... DISABLE TRIGGER <name>` / `ENABLE TRIGGER` inside the same transaction (locks the table until commit; needs ownership). `--trigger-mode auto|replica|disable` (default `auto`, probed once per run). `modifiedby` / `modifieddate` are set explicitly on updates because the audit trigger no longer runs.
- **Alternate / composite unique keys** are part of dedup and conflict handling: duplicates inside a file are collapsed on the conflict key (last row wins); a row whose alternate key already belongs to a *different* existing row is rejected (`ALT_KEY_CONFLICT`) rather than updating the wrong row.
- **Relaxed staging + validation of staged rows.** The stage table has no NOT NULL / CHECK / defaults; rows are validated before touching the target for `NOT_NULL`, `CHECK`, `BAD_VALUE` (`pg_input_is_valid`, PostgreSQL 16+), `FK_MISSING`.
- **Bad rows are reported, not fatal.** Rejected rows are stored in `sweep_ctl.load_rejects` (reason, detail, row number, row as JSON) and shown in new Excel sheets `Reject_Summary` and `Rejected_Rows`; the file still loads in **ONE transaction** (data + `load_log` commit together). A file **fails and rolls back completely when 10 rows are rejected** (`--max-rejects N`, default 10, `0` = never fail); in-file duplicates are not failures. Files with rejects below the limit stay `SUCCESS` and the exit code is unchanged.
- **Row-count reconciliation** per file: `read = inserted + updated + unchanged + rejected + duplicates`; a mismatch aborts and rolls back the file. New columns in `File_Execution_Details`: `rows_read`, `rows_inserted`, `rows_updated`, `rows_unchanged`, `rows_rejected`, `duplicates_dropped`; new Summary metrics.
- **One pipeline for every load** (always staged, new module `oracle/oracle_06_pipeline.py`). `--fast-bulk` opts in to the old direct `COPY` for empty tables without constraints (fastest initial load; one bad row fails the file).
- `sweep_ctl.load_rejects` added to both `sweep_meta.sql` files; new tests `tests/test_oracle_load_pipeline.py`.

### Changed
- `oracle_06_load_data.load_single_file` returns a `LoadOutcome` (status, rows, seconds, error + counts).
- Staging temp tables live on instance-local storage, so size ~ file size; use `--fast-bulk` for very large initial loads.
- Version 5.3.0; changelog renamed `CHANGELOG_v5.8.0.md`.

---

## [5.2.1] - 2026-11-19

### Changed
- **VSAM `LoadSummary` sheet:** `records loaded in mapped schema` and `records loaded in unmapped schema` now list the count per schema instead of one total, e.g. `bss01104 = 20, bss01112 = 34` (sorted by schema, blank when nothing was loaded). The `bcs` column, `load %` and the `SchemaBreakdown` sheet are unchanged.
- **Error messages in the Excel reports are no longer cut at 100-300 characters.** They are kept whole up to **1,000 characters** per cell (`sweep_common.clip_error`; longer text ends with `...[+N chars]`). Fixed in: Oracle Step 06 (was 300 and only the *last line* of psql's output - now the full ERROR/DETAIL/CONTEXT text), Oracle Step 07 (200 / 250), Oracle Step 05, VSAM Step 06 (300 / 200), VSAM Step 03 (200), VSAM Step 01 (100). The VSAM `skipped/failed reason` summary is clipped the same way; the "first 5 skipped rows" sample is unchanged.
- Version 5.2.1; changelog renamed `CHANGELOG_v5.2.1.md`.

---

## [5.2.0] - 2026-11-18

VSAM column handling and loading release. The Oracle track is unchanged.

### Added
- **Header-to-copybook column mapping in VSAM Step 02** (`vsam/common_colmap.py`). VSAM files always have a header row whose names and order differ from the copybook, so every S3 header is matched to a copybook column:
  - precedence: `column_overrides` sheet (new, in `vsam_master_overrides.xlsx`) -> previous run ("sticky", so new file versions cannot re-shuffle columns) -> exact name -> similarity score + **Kuhn-Munkres / Hungarian optimal one-to-one assignment** over what is left (numpy solver, 500x500 in ~0.2 s; verified optimal against brute force);
  - adapted from the supplied column-mapper prototype: mainframe abbreviation lexicon, name segmentation, acronym and `PREV`/`TODAY`/`FEE`/`DIV`/`STM` guards, occurrence-index checks; **stricter acronym rule** (the whole name must be the acronym, so `FIRST_NAME` no longer matches `FN-ADDR` at 0.98), optional single-letter prefixes on both sides (`b_korg` = `KORG`), cached canonical forms and an exact-match pass before the global assignment;
  - result per header: score, confidence (`EXACT`/`HIGH`/`MEDIUM`), status `ACCEPTED` (>= 0.70) / `REVIEW` (0.35-0.70) / `UNMAPPED`, plus `COPYBOOK_ONLY` rows for copybook columns that are not in the file (thresholds `VSAM_MAP_ACCEPT` / `VSAM_MAP_MIN`);
  - **new `ColumnMapping` sheet** in the Step 02 Excel report and `vsam/outputs/vsam_02_column_map.csv`; `FileInventory` gains `key source`, `candidate key (not applied)`, `mapped / review / unmapped columns`.
- **`--tbl-col {headers,copybook}`** (`sweep.py vsam inventory`, `vsam run-all`, `run-all`, `VSAM_TBL_COL`): table columns are named after the **S3 headers** (default) or after the mapped **copybook columns**; the datatype always comes from the mapped copybook column (unmapped headers become `text`, refined by data profiling). The choice is stored in the column map, which Steps 03, 04, 06 and 07 read, so they cannot disagree.
- **Snapshot replace for VSAM tables without a primary key.** VSAM files are full snapshots, so a keyless table is replaced by the newest snapshot automatically: all files of the table load into a staging table (`<table>__sweep_stg`) and one transaction truncates, copies and writes the `load_log` rows when every file succeeded; if any file fails the table keeps its old data. A file older than a snapshot already loaded is `SKIPPED`. Tables with a primary key still upsert (rows missing from a newer snapshot are not deleted).
- Shared tables: when several sources feed one table, columns matched to the same copybook column are named alike and Step 04 creates the union of their columns.
- `vsam/common_cobol.py`, tests for the four reported copybook layouts (`tests/data/copybooks/`), the mapping (Hungarian optimality, precedence, keys, overrides), snapshot replace (unit + PostgreSQL) and an end-to-end Steps 01-07 run on a throw-away copy of the repository (headers differing from the copybook, `--tbl-col copybook`, snapshot replacement). 214 tests (223 as of 5.2.1).

### Fixed
- **Copybooks that Step 01 could not parse** (0 fields or a crash): fixed-format sequence areas in columns 1-6 and 73-80 (`00040001`, change tags such as `106618`), sequence numbers glued to the closing period (`VALUE SPACE.00050001`), `*` comment lines with change tags (`154130****`), `====` banners, `COPY ... REPLACING` names such as `:USA090:-KORG` / `:NEXT-MODEL:-KEY`, multi-line `VALUE LOW-VALUES.`, fields that start with digits, quoted literals containing periods. The two duplicate parsers now share one reader.
- **Headers that did not match the copybook were loaded as NULL** (rows were keyed by header name, columns came from the copybook, and `row.get()` found nothing). Rows are now keyed through the column map.
- **Values that do not fit a numeric/date copybook type were silently turned into NULL at load time.** Step 03 now loads such columns as `text` and reports `TYPE_FALLBACK_TEXT`.
- **File names with other timestamp formats were rejected as `UNPARSEABLE_FILENAME`.** `FDICSWP_<CO>_<SOURCE>_FLAT_<timestamp>` now accepts `MMDDYYYY`, `YYYYMMDD`, `YYMMDD`, `YYYYMMDDHHMMSS`, `YYYYMMDD_HHMMSS` and ISO dates; `parse_filename` previously read every 8-digit stamp as `MMDDYYYY` and returned no date for `YYYYMMDD`.
- **Auto-discovered keys were applied as primary keys.** A guessed key can be wrong or unstable (a too-narrow key makes upserts merge different records). Positional discovery now only reports a *candidate* (`KEY_CANDIDATE_NOT_APPLIED`); keys come from the copybook (every key column must be an ACCEPTED match) or from `korg_overrides`. Without a copybook the mapping-sheet `korg` column is no longer used as a key either (it is a schema discriminator).
- `VSAM_COPYBOOK_DIR` is now honoured by Step 01 (it was documented but ignored).

### Changed
- **`--force-truncate` semantics:** keyless tables are replaced automatically in a full run. The flag is now only needed to replace a populated table in a **partial** run (`--company`, `--tables`, `--limit-files`), where other source files of a shared table might be missing. (In 5.1 it was required for every keyless table that already held rows.)
- Docs (`docs/`, README) updated for all of the above; version 5.2.0; changelog renamed to `CHANGELOG_v5.2.md`.

### Known limitations
- Changing `--tbl-col` later means re-running Steps 02-05 on fresh tables; existing tables are not renamed.
- VSAM loads into keyed tables are still batched `INSERT`s (not one transaction per file).
- The mapping lexicon is domain-specific; unknown abbreviations score as `REVIEW`/`UNMAPPED` and are corrected through the `column_overrides` sheet.
- AGILETIC sources keep their v5.0 behaviour (columns and types inferred from the data, no copybook mapping).

---

## [5.1.0] - 2026-11-18

Reliability, safety and maintainability release. No change to the migration rules (schema routing, `bcs` / KORG
behaviour, report layouts); the pipelines now fail loudly instead of continuing after errors, cannot silently lose data,
and no longer build shell commands from file names.

### Fixed - data loss / silent wrong results
- **Failed steps no longer exit 0.** Every step script now returns a real exit status (`sys.exit(0 if ok else 1)`); previously 10 of 15 steps never set an exit status (only an uncaught crash returned non-zero), so `run-all` carried on after a failed DDL or load step.
  - Oracle 05 (apply DDL) now fails when *any* DDL script failed; Oracle 08 and VSAM 07 exit `1` when the parity audit does not pass; VSAM 01 exits `1` when a copybook fails to parse; `sweep.py check` exits `1` when the connection or `psql` is unusable.
- **VSAM load could wipe earlier files' data.** Truncation state was per file, so when several source files mapped to the same table (e.g. different companies routed to `bcs`) every later file truncated what the earlier files had loaded - and all reported `SUCCESS`. Truncation is now tracked per run: a table is claimed by the first file that touches it, later files append.
- **VSAM `TRUNCATE` is now opt-in** (`--force-truncate`) and a failed `TRUNCATE` fails the file instead of being logged at debug level and ignored (which duplicated data).
- **VSAM `load_log` writes are no longer swallowed.** The old code always tried `ON CONFLICT (uri, target_schema)` (no such constraint), fell back to a second statement and ignored any error. It now writes the `<uri>#<schema>` row directly and a failed write fails the file.
- **Oracle loader no longer guesses on lookup errors.** A failed "is the table empty?" query was treated as "empty" (bulk-appending into a populated table) and a failed primary-key lookup was treated and cached as "no PK" (turning an upsert into a blind append). Both now fail the file.
- **VSAM Step 07 crashed** with `KeyError: 'len_display'` for tables whose columns were inferred from data (no copybook). It now audits them.
- **VSAM Step 07 reported files routed to the fallback `bcs` schema as `NOT_LOADED`**; a `bcs` load-log row now counts as loaded.

### Security
- **Shell command injection removed.** S3 keys / file names were interpolated into shell strings (`subprocess.run(..., shell=True)`, unquoted `\copy ... FROM PROGRAM '<cmd>'`). A key such as `x; $(touch PWNED).csv.gz` executed commands and broke the load. Callers now pass argument lists; the single unavoidable command string is built with `shlex.quote`; URIs with control characters are rejected. Keys with spaces, quotes, `;`, backticks or `$()` now load correctly.
- **`stop` can no longer kill unrelated processes.** It trusted PIDs from a registry file (PID re-use), signalled only the supervisor (children such as psql/aws kept running) and `--kill-db` terminated *every* session whose query began with `copy` (other users' too). It now verifies the PID's command line, terminates the whole process group, and `--kill-db` only ends sessions with `application_name = 'sweep'`.
- Every SWEEP `psql` session now sets `standard_conforming_strings=on`; `lit()` strips NUL characters.

### Added
- **Timeouts and retries.** Every `psql` / `aws` / `ps` call has a timeout (`SWEEP_PSQL_TIMEOUT` default 7200 s, `SWEEP_LOAD_TIMEOUT` default 21600 s for file loads). Connection-establishment failures - where the statement provably never ran - are retried with backoff (`SWEEP_CONNECT_RETRIES`, default 3). A timed-out load kills `psql` and its S3/gzip pipeline together (own process group).
- **Credentials without a password:** `~/.pgpass`, `PGPASSFILE`, `PGSERVICE` and `SWEEP_ALLOW_NO_PASSWORD=1` are accepted; `PGPASSWORD` is no longer mandatory (`has_db_auth()`).
- **VSAM load flags:** `--force-truncate` and `--dry-run` (also `sweep.py vsam load-data`, `vsam run-all --force-truncate`, `run-all --force-truncate`).
- **Pipeline stops on failure** in the foreground (`run-all` exits with the failing step's code) and as a background job (job ends `ERRORED`).
- **Locked, atomic job registry** (`registry_transaction`, `atomic_write_json`) shared by the CLI, the monitor and the supervisors.
- **Test suite** (`tests/`, 128 tests): unit tests for helpers, process/lock/atomic-write behaviour, shell-quoting round-trips, truncate-once logic, job control, exit codes, module/facade imports, and PostgreSQL integration tests (hostile file names, atomic load of a truncated gzip, `--kill-db` isolation, timeouts, load-log keys). Integration tests skip automatically when no PostgreSQL is reachable.
- **CI** (`.github/workflows/ci.yml`): compile + pyflakes + pytest on Python 3.9 and 3.12 against PostgreSQL 16.
- **Packaging:** `pyproject.toml` (`pip install -e .`, `sweep` console script), `requirements.txt`, `requirements-dev.txt`.
- `README.md` and `.gitignore` (secrets, logs, reports, outputs, caches, `.sweep_bg_jobs.json`).

### Changed
- **Steps run as modules from the repository root** (`python3 -m oracle.oracle_06_load_data`); `sweep.py` does this for you (cwd + `PYTHONPATH` set). The per-file `sys.path` patching and import-time path hacks were removed; `from vsam_common import ...` became `from vsam.vsam_common import ...`. Running `python3 oracle/oracle_06_load_data.py` directly is no longer supported.
- **`sweep.py run-all` no longer writes `run_all_tracks.py` / `run_oracle_all.py` / `run_vsam_all.py`** into the repository and executes them; pipelines run in-process (foreground) or as `sweep.py ... run-all` (background).
- **Environment file precedence:** variables already exported in the real environment now win over `sweep.env` (previously the file always overwrote them). The duplicated env-loading / `PG*` setup in `sweep_common.py` was merged.
- **`COPY ... TO STDOUT` for `query_db_dicts`** instead of `\copy` on one joined line: multi-line queries, trailing `--` comments and embedded newlines in values are preserved (CSV parsed with `io.StringIO`).
- **Exception handling:** ~94 blanket `except Exception` handlers narrowed to specific groups (`DB_ERRORS`, `FILE_READ_ERRORS`, `AWS_ERRORS`, `PARSE_ERRORS` in `sweep_common`); formerly silent handlers now log. Remaining broad handlers are worker/diagnostic boundaries and are annotated.
- **Oracle step 03 / `extract_file_header` / VSAM `S3Text`** read S3 through `sweep_streaming` (argument lists, exit-status and stderr checks). The `PYTHONPATH=/usr/local/lib/python3.9/...` workaround in `oracle_03_type_gate.py` went away with the shell pipeline; the one in `sweep_stream.sh` is unchanged.
- **Windows-only code** (`msvcrt`, `ctypes`, `taskkill`, `tasklist`, ANSI enabling, process detachment, shared-read file access) moved into `sweep_platform.py`.
- **Large files split** (public names unchanged):
  - `vsam_common.py` (1,877 lines) -> `vsam/common_config.py`, `common_mapping.py`, `common_records.py`, `common_copybook.py`, `common_schema.py`, `common_files.py` behind a re-exporting facade.
  - `sweep_bg.py` (1,409 lines) -> `sweep_jobs.py`, `sweep_metrics.py`, `sweep_dashboard.py`, `sweep_format.py` (+ facade and `_runner` entry point).
  - `oracle_08_validate.py` (1,439 lines; one 870-line function) -> `oracle_08_catalog.py` (one function per catalog), `oracle_08_audit.py` (one function per comparison level) and a 190-line orchestrator. Output verified identical to v5.0 on a sample dump.
  - `oracle_07_load_objects.py` -> `oracle_07_parser.py` (SQL block parser).
  - VSAM Step 06: duplicated row-routing loops merged, report building moved into `build_load_summary` / `build_schema_breakdown`, dead code (`_load_via_pipe`, `_load_filtered`, `_is_schema_match`) removed.
- **Formatting:** `oracle_02_inventory.py` and `oracle_06_load_data.py` had a blank line after every line (1,267 -> 636 and 1,083 -> 531 lines, AST unchanged); module docstrings now come first in every script.
- Version bumped to 5.1; changelog file renamed `CHANGELOG_v5.0.md` -> `CHANGELOG_v5.1.md` (the file name carries the current version).
- **Documentation (`docs/`, README) rewritten against the real code:** correct commands (`stop --name`, `monitor --track/--interval`, `logs --track/--file`), real output file names and report sheets, real `sweep_ctl.load_log` definition, VSAM truncation semantics, new flags and environment variables, module layout, exit codes and the run-as-module convention.

### Removed
- `sweep.py oracle patch-identity | patch-audit | patch-fk` (and their parsers): the scripts they launched (`oracle_patch_*.py`) do not exist in the repository.
- `sweep_latest.log` (a runtime symlink that had been committed) - now git-ignored.

### Known limitations (unchanged by this release)
- VSAM Step 06 still loads with batched `INSERT ... VALUES` (not one transaction per file and not `\copy`); a file that fails part-way can be partially loaded. Re-run with the PK upsert or `--force-truncate`.
- Oracle-to-PostgreSQL type mapping rules (`oracle_to_pg`) are unchanged and have not been re-reviewed.
- `sweep_stream.sh` still prepends hard-coded Python 3.9 site-packages paths to `PYTHONPATH`.
- A few very long functions that are one big loop remain (for example the per-folder loop in `vsam_02_inventory.main`, the stage loop in `oracle_07.apply_post_load`).

---

## [5.0.0] - 2026-11-17

### Added
- **Direct `bcs` Loading Rule (No Copybook & No KORG)**:
  - For any file where there is no copybook mapping and no `korg` mapping in `vsam_master_mapping.xlsx` (and no `korg` column detected in the file header), records stream 100% directly into the fallback `bcs` schema (`bcs.<table_name>`).
  - Target table DDL is generated in the `bcs` schema.
- **KORG Segregation Rule (No Copybook BUT KORG Present)**:
  - When a file has no copybook but a `korg` column is present (either specified in `copybook_mapping` or present in the file header e.g. `b_korg` or ending in `_korg`):
    - Columns and datatypes are inferred directly from the file data.
    - Key columns are auto-discovered sequentially in positional order.
    - Records are segregated by `korg` values: matching trailing 3 digits to active schemas (e.g. `104` -> `bss01104`, `112` -> `bss01112`), with unmatched or sentinel values routed directly into `bcs`.
- **Standardized `NO_COPYBOOK` and `NO_KORG` Reporting**:
  - Whenever copybook mapping or `korg` mapping is blank, null, or empty in the mapping sheet, Excel reports explicitly display `NO_COPYBOOK` and `NO_KORG`:
    - **Step 02 Inventory Report**: `copybook map` shows `NO_COPYBOOK`, and `korg mapping` shows `NO_KORG`.
    - **Step 03 Type Gate Report**: Primary `TypeGateSummary` 11-column sheet displays `copybook = NO_COPYBOOK` and `schema_col = NO_KORG` (with `has schema_col? = NO`).
    - **Step 04 DDL Report**: `copybook = NO_COPYBOOK`, `schema_col = NO_KORG`, with details annotated.
    - **Step 06 Load Data Report**: Explicit `copybook` and `korg` columns display `NO_COPYBOOK` and `NO_KORG`.
- **VSAM Data Load Excel Report Enhancements (`vsam_06_load_data`)**:
  - **`LoadSummary` Sheet (Standardized 17-Column Layout)**:
    - `s3 filename`, `tablename`, `copybook`, `korg column`, `total recs`, `loaded recs`, `skipped recs`
    - `records loaded in mapped schema`: Sum of records loaded into target mapped schemas.
    - `records loaded in unmapped schema`: Sum of records routed into other active schemas via cross-routing.
    - `records loaded in bcs schema`: Sum of records routed into fallback `bcs` schema.
    - `load %`: Percentage of records loaded in mapped schema relative to total file records (e.g. `75%`).
    - `has PK?`, `PK columns`, `skipped/failed reason`, `duration`, `status`, `full s3 uri`
  - **`SchemaBreakdown` Sheet (Intersection Pivot Matrix)**:
    - Rows list `s3 filename` and `tablename`.
    - Columns list each destination schema name (`bss01104`, `bss01105`, ..., `bcs`) and `Total`.
    - Cells display loaded record count at the intersection of file/table and destination schema.
    - Includes summary grand `TOTAL` row across all tables.
- **Merged Single Step 06 Load Data (`python3 sweep.py vsam load-data`) with `--mode` Support**:
  - Merged former Step 06 (`load-obj`) and Step 07 (`load-data`) into unified Step 06.
  - `--mode default` (default):
    - Fresh table: applies PK constraints before loading, validates every record against PK requirements, and inserts valid records.
    - Existing table with PK constraint: dynamically upserts incoming records via `ON CONFLICT (pk_cols) DO UPDATE SET ...`.
    - Existing table without PK constraint: truncates destination schema and loads data.
  - `--mode data`:
    - Fresh table: does not apply PK constraints; loads bare data directly.
    - Existing table with PK constraint: dynamic upsert using active PKs.
    - Existing table without PK constraint: truncates destination schema and loads data.
- **Consolidated DDL Generation**:
  - Removed legacy `pre_load` and `post_load` folders.
  - All SQL files, table DDLs, and PK constraint scripts are generated consolidated inside `vsam/outputs/gen_ddl/`.
- **AGILETIC Source Company Handling**:
  - For `AGILETIC` source company, directly infers column names and SQL datatypes from S3 CSV headers and data.
  - Extracts key columns from mapped copybook, or auto-detects composite PK in sequential positional order up to 8 columns if no copybook exists.

### Changed
- Refactored `vsam_common.py` with `load_master_copybook_info()` and dynamic korg discriminator mappings.
- Cleaned up all unused imports across all 25 repository scripts in root, `vsam/`, and `oracle/` (0 pyflakes warnings repo-wide).
- Renamed legacy forwarders and updated documentation in `docs/` and package files.
