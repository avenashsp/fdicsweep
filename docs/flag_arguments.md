# SWEEP Migration Framework - Complete CLI Flags Reference (v5.96)

Complete flags reference for all CLI commands and python scripts in the **SWEEP Unified Data Migration Framework** across both **Oracle** and **VSAM** tracks.

Steps can be invoked in two ways:
1. **Via Master CLI**: `python3 sweep.py <track> <command> [flags]` *(Recommended: includes `--bg` daemon management, logging, and unified environment configuration)*
2. **As standalone modules** from the repository root: `python3 -m <track>.<script> [flags]` (for example `python3 -m oracle.oracle_06_load_data --workers 4`). The `--bg` flag is only honoured by `sweep.py`. Running the file path directly (`python3 oracle/oracle_06_load_data.py`) is not supported because the steps use package imports; alternatively run `pip install -e .` once.

Every step exits with **status 0 on success and non-zero on failure**, so shell scripts, CI and `run-all` can rely on the exit code.

---

## 1. Quick Flag Reference Matrix

### Oracle Migration Track (8 Steps)

| Step | Script / Command | Available Flags |
| :---: | :--- | :--- |
| **01** | `oracle.oracle_01_extract_mtd`<br>`python3 sweep.py oracle extract` | `'--file FILE'`, `'--owners OWNERS'`, `'--bg'`, `'-h, --help'` |
| **02** | `oracle.oracle_02_inventory`<br>`python3 sweep.py oracle inventory` | `'--s3 S3'`, `'--owners OWNERS'`, `'--tables TABLES'`, `'--bg'`, `'-h, --help'` |
| **03** | `oracle.oracle_03_type_gate`<br>`python3 sweep.py oracle gate` | `'--rows ROWS'`, `'--tables TABLES'`, `'--max-tables MAX_TABLES'`, `'--bg'`, `'-h, --help'` |
| **04** | `oracle.oracle_04_generate_ddl`<br>`python3 sweep.py oracle gen-ddl` | `'--owners OWNERS'`, `'--tables TABLES'`, `'--bg'`, `'-h, --help'` |
| **05** | `oracle.oracle_05_apply_ddl`<br>`python3 sweep.py oracle apply-ddl` | `'--schemas SCHEMAS'`, `'--skip-meta'`, `'--bg'`, `'-h, --help'` |
| **06** | `oracle.oracle_06_load_data`<br>`python3 sweep.py oracle load-data` | `'--workers WORKERS'`, `'--tables TABLES'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--gate-pass'`, `'--limit-files LIMIT_FILES'`, `'--max-size-mb MAX_SIZE_MB'`, `'--min-size-mb MIN_SIZE_MB'`, `'--dry-run'`, `'--reload'`, `'--max-rejects MAX_REJECTS'`, `'--fast-bulk'`, `'--chunk-rows CHUNK_ROWS'`, `'--chunk-min-mb CHUNK_MIN_MB'`, `'--staging {auto,cluster,temp}'`, `'--staging-min-mb STAGING_MIN_MB'`, `'--trigger-mode TRIGGER_MODE'`, `'--plain-insert'`, `'--skip-batches N'`, `'--stop-after-batches N'`, `'--rejects-only'`, `'--reject-reasons R1,R2'`, `'--overwrite-existing'`, `'--bg'`, `'-h, --help'` |
| **07** | `oracle.oracle_07_load_objects`<br>`python3 sweep.py oracle load-obj` | `'--stage {all,pk,alter,index,fk,validate,views,triggers}'`, `'--schemas SCHEMAS'`, `'--only-loaded'`, `'--tables TABLES'`, `'--exclude-tables TABLES'`, `'--bg'`, `'-h, --help'` |
| **08** | `oracle.oracle_08_validate`<br>`python3 sweep.py oracle validate` | `'--exact-counts'`, `'--tables TABLES'`, `'--schemas SCHEMAS'`, `'--file FILE'`, `'--bg'`, `'-h, --help'` |
| **-** | `sweep_reload`<br>`python3 sweep.py oracle reload-table` | `'--tables TABLES'`, `'--yes'`, `'--no-load'`, `'--skip-inventory'`, `'--s3 S3'`, `'--workers WORKERS'`, `'--lock-timeout LOCK_TIMEOUT'`, `'--bg'`, `'-h, --help'` |
| **All** | `python3 sweep.py oracle run-all` | `'--workers WORKERS'`, `'--bg'`, `'-h, --help'` |

---

### VSAM Migration Track (8 Steps)

| Step | Script / Command | Available Flags |
| :---: | :--- | :--- |
| **01** | `vsam.vsam_01_extract_copybooks`<br>`python3 sweep.py vsam extract` | `'--bg'`, `'-h, --help'` |
| **02** | `vsam.vsam_02_inventory`<br>`python3 sweep.py vsam inventory` | `'--s3 S3'`, `'--company COMPANY'`, `'--tbl-col {headers,copybook}'`, `'--bg'`, `'-h, --help'` |
| **03** | `vsam.vsam_03_type_gate`<br>`python3 sweep.py vsam type-gate` | `'--workers WORKERS'`, `'--company COMPANY'`, `'--rows N|all'`, `'--bg'`, `'-h, --help'` |
| **04** | `vsam.vsam_04_generate_ddl`<br>`python3 sweep.py vsam gen-ddl` | `'--company COMPANY'`, `'--execute'`, `'--bg'`, `'-h, --help'` |
| **05** | `vsam.vsam_05_apply_ddl`<br>`python3 sweep.py vsam apply-ddl` | `'--skip-meta'`, `'--bg'`, `'-h, --help'` |
| **06** | `vsam.vsam_06_apply_obj`<br>`python3 sweep.py vsam apply-obj` | `'--tables TABLES'`, `'--exclude EXCLUDE'`, `'--schema SCHEMA'`, `'--dry-run'`, `'--bg'`, `'-h, --help'` |
| **07** | `vsam.vsam_07_load_data`<br>`python3 sweep.py vsam load-data` | `'--workers WORKERS'`, `'--company COMPANY'`, `'--tables TABLES'`, `'--limit-files LIMIT_FILES'`, `'--force-truncate'`, `'--reload'`, `'--max-rejects MAX_REJECTS'`, `'--staging {auto,cluster,temp}'`, `'--staging-min-mb STAGING_MIN_MB'`, `'--dry-run'`, `'--bg'`, `'-h, --help'` |
| **08** | `vsam.vsam_08_validate`<br>`python3 sweep.py vsam validate` | `'--exact-counts'`, `'--tables TABLES'`, `'--schema SCHEMA'`, `'--bg'`, `'-h, --help'` |
| **-** | `sweep_reload`<br>`python3 sweep.py vsam reload-table` | `'--tables TABLES'`, `'--yes'`, `'--no-load'`, `'--skip-inventory'`, `'--s3 S3'`, `'--workers WORKERS'`, `'--lock-timeout LOCK_TIMEOUT'`, `'--tbl-col {headers,copybook}'`, `'--bg'`, `'-h, --help'` |
| **All** | `python3 sweep.py vsam run-all` | `'--workers WORKERS'`, `'--force-truncate'`, `'--skip-apply-obj'`, `'--tbl-col {headers,copybook}'`, `'--bg'`, `'-h, --help'` |

---

### Universal Framework Operations

| Command | Available Flags |
| :--- | :--- |
| `python3 sweep.py --version` | `'-v, --version'` |
| `python3 sweep.py check` | `'--s3 S3'`, `'-h, --help'` |
| `python3 sweep.py status` | `'-h, --help'` |
| `python3 sweep.py monitor` | `'-w, --watch'`, `'--interval INTERVAL'`, `'--track {all,oracle,vsam}'`, `'--no-color'`, `'-h, --help'` |
| `python3 sweep.py logs` | `'-f, --follow'`, `'-n, --lines LINES'`, `'--track {oracle,vsam}'`, `'--file FILE'`, `'-h, --help'` |
| `python3 sweep.py stop` | `'--name NAME'`, `'--kill-db'`, `'-h, --help'` |
| `python3 sweep.py cleanup-stage` | `'--dry-run'`, `'--lock-timeout LOCK_TIMEOUT'`, `'-h, --help'` |
| `python3 sweep.py run-all` | `'--track {oracle,vsam,all}'`, `'--workers WORKERS'`, `'--force-truncate'`, `'--skip-apply-obj'`, `'--tbl-col {headers,copybook}'`, `'--bg'`, `'-h, --help'` |

---

## 2. Oracle Track Detailed Flag Specifications

### Step 01: Extract Metadata
* **Script:** `oracle/oracle_01_extract_mtd.py`
* **CLI:** `python3 sweep.py oracle extract`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle extract -h` |
| `--file FILE` | string | `oracle/inputs/oracle_master_ddl.sql` (else the first `*.sql` / `*.ddl` / `*.txt` there) | Specific master Oracle SQL dump file path | `--file oracle/inputs/master_dump.sql` |
| `--owners OWNERS`| string | all owners | Comma-separated Oracle schema owners to filter | `--owners BSS01001,BSS01104` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle extract --bg` |

---

### Step 02: S3 Inventory & Ordering
* **Script:** `oracle/oracle_02_inventory.py`
* **CLI:** `python3 sweep.py oracle inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle inventory -h` |
| `--s3 S3` | string | `ORACLE_S3_BUCKET` | S3 URI prefix to scan | `--s3 s3://my-bucket/prefix/` |
| `--owners OWNERS`| string | all owners | Comma-separated schema owners to filter | `--owners BSS01001` |
| `--tables TABLES`| string | all tables | Comma-separated table names to filter | `--tables BROKERACCOUNTDETAIL,SECURITY` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle inventory --bg` |

---

### Step 03: Pre-Flight Data Quality Gate
* **Script:** `oracle/oracle_03_type_gate.py`
* **CLI:** `python3 sweep.py oracle gate`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle gate -h` |
| `--rows ROWS` | integer | `1000` | Number of uncompressed rows to sample per file | `--rows 2000` |
| `--tables TABLES`| string | all tables | Comma-separated table names to validate | `--tables BROKERACCOUNTDETAIL` |
| `--max-tables N` | integer | none | Limit total number of tables sampled | `--max-tables 10` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle gate --bg` |

---

### Step 04: Generate Target DDL
* **Script:** `oracle/oracle_04_generate_ddl.py`
* **CLI:** `python3 sweep.py oracle gen-ddl` *(alias: `ddl`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle gen-ddl -h` |
| `--owners OWNERS`| string | all owners | Comma-separated owners to generate DDL for | `--owners BSS01001` |
| `--tables TABLES`| string | all tables | Comma-separated tables to generate DDL for | `--tables BROKERACCOUNTDETAIL` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle gen-ddl --bg` |

---

### Step 05: Apply DDL & Provision Target Tables
* **Script:** `oracle/oracle_05_apply_ddl.py`
* **CLI:** `python3 sweep.py oracle apply-ddl`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle apply-ddl -h` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated target schemas to apply | `--schemas bss01001,bss01104` |
| `--skip-meta` | flag | false | Skip re-executing `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle apply-ddl --bg` |

---

### Step 06: Multi-Worker Streaming Bulk Load
* **Script:** `oracle/oracle_06_load_data.py`
* **CLI:** `python3 sweep.py oracle load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle load-data -h` |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--tables TABLES`| string | all tables | Comma-separated tables to load | `--tables BROKERACCOUNTDETAIL` |
| `--exclude-tables`| string | none | Comma-separated tables to exclude | `--exclude-tables AUDITLOG` |
| `--file S3_URI` | string | none | Ingest a single specific S3 file URI | `--file "s3://.../file.csv.gz"` |
| `--filename NAME`| string | none | Ingest a specific file by filename | `--filename "file.csv.gz"` |
| `--gate-pass` | flag | false | Load ONLY tables that passed Step 03 Gate | `--gate-pass` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--max-size-mb MB`| float | none | Only load files with size <= MB | `--max-size-mb 100` |
| `--min-size-mb MB`| float | none | Only load files with size >= MB | `--min-size-mb 1000` |
| `--dry-run` | flag | false | List the files that would load without inserting to DB | `--dry-run` |
| `--reload` | flag | false | Load files again even when their S3 LastModified / ETag / size are unchanged since the last load (upsert on the key, append when there is none) | `--reload` |
| `--max-rejects` | int | 0 | Oracle Step 06: fail and roll back a file when this many rows are rejected (NOT NULL / CHECK / bad value / FK / alternate-key conflict). `0` (default) = rejected rows never fail a file | `--max-rejects 50` |
| `--fast-bulk` | flag | false | Oracle Step 06: direct COPY (no temp staging, no bad-row isolation: one bad row fails the file) for a **bare** table - no primary / unique key, foreign key, CHECK, index of any kind (also on partitions) and no user trigger; NOT NULL, identity BY DEFAULT and serial defaults are fine. The table may already hold rows (part files of one table). Any other table uses the staged load and the log names the object that forced it. Also loads smallest to largest instead of parent tables first | `--fast-bulk` |
| `--plain-insert` | flag | false | Oracle Step 06, batched (delta) loads of big keyed files only: every batch first inserts its rows, sorted by partition key + primary key, with `INSERT ... ON CONFLICT DO NOTHING` (no alternate-key probe). The rows that clash with the table (primary or alternate key) are skipped by `ON CONFLICT DO NOTHING` without rolling anything back, and only those rows are then probed + upserted in the same transaction. Result and counts are the same as the upsert path. Use with `--tables` for the big table(s); other files ignore it | `--tables BSS01001.BROKERACCOUNTDETAIL --plain-insert` |
| `--skip-batches N` | int | 0 | Oracle Step 06, batched loads: do not load the first N batches - they are known to be committed by an earlier run of this file (same file and `SWEEP_DELTA_BATCH_ROWS`, so the batches are the same). Their rows are counted as `skipped`. N must be below the number of batches. Applies to every batched file of the run: use with `--filename` | `--filename BSS01001.BROKERACCOUNTDETAIL_part2.csv.gz --skip-batches 7` |
| `--stop-after-batches N` | int | 0 | Oracle Step 06, batched loads: stop after batch N; the later batches are not loaded (their rows are counted as `skipped`). With `--skip-batches` it loads a range of batches. The file is recorded as loaded, so load the rest later with `--skip-batches N`. Applies to every batched file of the run: use with `--filename` | `--filename BSS01001.BROKERACCOUNTDETAIL_part1.csv.gz --plain-insert --stop-after-batches 7` |
| `--rejects-only` | flag | false | Oracle Step 06: load again only the rows of `sweep_ctl.load_rejects` - no S3 file is read. The rows go through the same checks as a file load (type, NOT NULL, CHECK, foreign keys, alternate keys); rows that load are **removed from `load_rejects`**, rows that fail again stay with the new reason / detail. A row whose key is already in the table is skipped (it may be older than what a later file loaded). `DUP_IN_FILE` rows and rows of rolled-back files are never reloaded. Filters: `--tables`, `--exclude-tables`, `--file`, `--filename`, `--reject-reasons`; `--dry-run` only lists what would be reloaded. Tables are processed parents first, in chunks of `--chunk-rows` | `--rejects-only --tables bss01001.child_table` |
| `--reject-reasons R1,R2` | string | all | With `--rejects-only`: only these reasons (`BAD_VALUE`, `NOT_NULL`, `CHECK`, `FK_MISSING`, `ALT_KEY_CONFLICT`) | `--rejects-only --reject-reasons FK_MISSING` |
| `--overwrite-existing` | flag | false | With `--rejects-only`: upsert a row whose key is already in the table instead of skipping it | `--rejects-only --overwrite-existing` |
| `--chunk-rows` | int | 1000000 | Oracle Step 06: rows per chunk when a big file is staged (one transaction, temp tables emptied after each chunk); `0` = never chunk | `--chunk-rows 1000000` |
| `--chunk-min-mb` | float | 256 | Oracle Step 06: only files at least this big (compressed size) are loaded in chunks | `--chunk-min-mb 100` |
| `--staging` | choice | auto | Step 06 (both tracks): where the big staging tables live - `cluster` = UNLOGGED tables in schema `sweep_stage` (Aurora cluster volume, no WAL), `temp` = TEMP tables on the local disk (pre-5.6), `auto` = cluster for loads of at least `--staging-min-mb`. Env `SWEEP_STAGING`; the flag wins | `--staging cluster` |
| `--staging-min-mb` | float | 256 | Step 06 (both tracks): `auto` staging threshold in compressed MB (VSAM: the sum of the files of one load). Env `SWEEP_STAGING_MIN_MB` | `--staging-min-mb 100` |
| `--trigger-mode` | choice | auto | Oracle Step 06: how triggers are switched off while loading: `replica` (session_replication_role, no lock), `disable` (ALTER TABLE DISABLE TRIGGER), `auto` | `--trigger-mode disable` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-data --bg` |

---

### Step 07: Post-Load Keys, Indexes, Views & Triggers
* **Script:** `oracle/oracle_07_load_objects.py`
* **CLI:** `python3 sweep.py oracle load-obj` *(alias: `post-load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle load-obj -h` |
| `--stage STAGE` | choice | `all` | Specific stage: `all`, `pk`, `alter`, `index`, `fk`, `validate`, `views`, `triggers` | `--stage pk` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to build objects for | `--schemas bss01001` |
| `--only-loaded` | flag | false | Only build objects for tables that have loaded data | `--only-loaded` |
| `--tables TABLES` | string | all tables | Comma-separated tables to build objects for: `table` or `schema.table`. Objects without a table (views) match by their own name | `--stage pk --schemas bss01001 --tables brokeraccountdetail` |
| `--exclude-tables TABLES` | string | none | Comma-separated tables to leave out (`table` or `schema.table`) | `--exclude-tables brokeraccountdetail` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-obj --bg` |

Every object statement of `load-obj` runs **without a time limit** (a primary key or index on a multi-billion-row table can take hours). While one runs, a warning with what the database sessions are doing (wait event, blocker) is logged every `SWEEP_STALL_WARN_MIN` minutes.

---

### Step 08: End-to-End Parity Audit
* **Script:** `oracle/oracle_08_validate.py`
* **CLI:** `python3 sweep.py oracle validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle validate -h` |
| `--exact-counts` | flag | false | Execute live `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables BROKERACCOUNTDETAIL` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to validate | `--schemas bss01001,bss01104` |
| `--file FILE` | string | `oracle/inputs/oracle_master_ddl.sql` (else the first `*.sql` / `*.ddl` / `*.txt` there) | Master Oracle SQL dump file | `--file oracle/inputs/master_dump.sql` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle validate --bg` |

---

## 3. VSAM Track Detailed Flag Specifications

### Step 01: Extract Copybook Metadata
* **Script:** `vsam/vsam_01_extract_copybooks.py`
* **CLI:** `python3 sweep.py vsam extract` *(alias: `extract-copybooks`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam extract -h` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py vsam extract --bg` |

---

### Step 02: S3 Discovery & Inventory Mapping
* **Script:** `vsam/vsam_02_inventory.py`
* **CLI:** `python3 sweep.py vsam inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam inventory -h` |
| `--s3 S3` | string | `VSAM_S3_BUCKET`| S3 prefix to discover flat files | `--s3 s3://my-bucket/vsam/` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--tbl-col MODE` | choice: `headers`, `copybook` | `headers` (or `VSAM_TBL_COL`) | Table column names: the S3 file headers, or the mapped copybook column names. Datatypes always come from the mapped copybook column. Stored in `vsam_02_column_map.csv` for Steps 03-07 | `--tbl-col copybook` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam inventory --bg` |

---

### Step 03: Type Gate, PK Verification & Schema Column Detection
* **Script:** `vsam/vsam_03_type_gate.py`
* **CLI:** `python3 sweep.py vsam type-gate` *(alias: `gate`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam type-gate -h` |
| `--workers WORKERS`| integer | `4` | Parallel profiling worker threads | `--workers 8` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--rows N|all` | string | `all` | Rows of each file profiled: key uniqueness, date formats, char / varchar. Default all rows (env `VSAM_ANALYZE_MAX_ROWS` no longer needed) | `--rows 100000` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam type-gate --bg` |

---

### Step 04: Generate Target DDL (Tables + PK in gen_ddl)
* **Script:** `vsam/vsam_04_generate_ddl.py`
* **CLI:** `python3 sweep.py vsam gen-ddl` *(alias: `ddl`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam gen-ddl -h` |
| `--company COMPANY`| string | all companies | Comma-separated company filter | `--company FDIC` |
| `--execute` | flag | false | Apply table DDL immediately to PostgreSQL | `--execute` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam gen-ddl --bg` |

---

### Step 05: Apply Table DDL & Provision Target Tables
* **Script:** `vsam/vsam_05_apply_ddl.py`
* **CLI:** `python3 sweep.py vsam apply-ddl`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam apply-ddl -h` |
| `--skip-meta` | flag | false | Skip re-deploying `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam apply-ddl --bg` |

---

### Step 06: Apply Primary Keys (optional)
* **Script:** `vsam/vsam_06_apply_obj.py`
* **CLI:** `python3 sweep.py vsam apply-obj` *(alias: `apply-pk`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam apply-obj -h` |
| `--tables TABLES` | string | every table with a planned key | Comma-separated tables to key (`table` or `schema.table`) | `--tables stg_achfile_v` |
| `--exclude EXCLUDE` | string | none | Comma-separated tables that stay keyless (applied after `--tables`) | `--exclude stg_ftxref_v` |
| `--schema SCHEMA` | string | all schemas | Only tables of this schema | `--schema bss01104` |
| `--dry-run` | flag | false | Check and list what would be applied; nothing is created | `--dry-run` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam apply-obj --bg` |

Keys come from the Step 04 plan (override sheet key, else copybook key). Skip the step and every table stays keyless. `--force-pk` / `VSAM_FORCE_PK` were removed in 5.90 (the env var is an error).

---

### Step 07: Schema-Segregated Streaming Ingestion & Dynamic Upsert (Merged Step)
* **Script:** `vsam/vsam_07_load_data.py`
* **CLI:** `python3 sweep.py vsam load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam load-data -h` |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--company COMPANY`| string | all companies | Comma-separated company filter | `--company FDIC` |
| `--tables TABLES`| string | all tables | Comma-separated target tables to load | `--tables vsamkorg` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--force-truncate` | flag | false | Tables without a PK (no Step 06 key) are replaced by the newest snapshot automatically in a full run. In a PARTIAL run (`--company`, `--tables`, `--limit-files`) replacing a table that already has rows needs this flag, because other source files of the table may be missing | `--force-truncate` |
| `--staging` / `--staging-min-mb` | choice / float | auto / 256 | VSAM Step 06: same as the Oracle flags - big staging tables in UNLOGGED `sweep_stage` tables when the files of one load total at least the threshold | `--staging cluster` |
| `--reload` | flag | false | VSAM Step 06: load files again even when their S3 LastModified / ETag / size are unchanged | `--reload` |
| `--max-rejects` | int | 0 | VSAM Step 06: fail and roll back a file when this many rows are rejected (`BAD_VALUE`, `NOT_NULL`, `PK_BLANK`, `PK_SENTINEL`, `ALL_NULL`). `0` (default) = rejected rows never fail a file | `--max-rejects 25` |
| `--dry-run` | flag | false | List the files that would be loaded; no database changes | `--dry-run` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam load-data --bg` |

---

### Step 08: End-to-End Validation & Parity Audit
* **Script:** `vsam/vsam_08_validate.py`
* **CLI:** `python3 sweep.py vsam validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam validate -h` |
| `--exact-counts` | flag | false | Perform exact `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables vsamkorg` |
| `--schema SCHEMA` | string | all schemas | Validate only this schema | `--schema bss01001` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam validate --bg` |

---

## 4. Universal Framework Operations: Detailed Flag Specifications

### `python3 sweep.py check`
Pre-flight host environment, AWS S3, and RDS Aurora diagnostic check. Exits non-zero when `psql` is missing, credentials are absent, the database connection fails, or `sweep_meta.sql` is missing from the root folder. It also lists **every variable of `sweep.env`** (see section 5) as `NAME ---- value  (default | env file | shell)`, grouped like the sample file; the `PG*` / `AWS_*` settings and the S3 buckets are shown in their own lines and not in that list.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py check -h` |
| `--s3 S3` | string | `ORACLE_S3_BUCKET`| Custom S3 bucket URI to test connectivity against | `python3 sweep.py check --s3 s3://my-bucket/` |

---

### `python3 sweep.py monitor`
Live operational throughput and streaming ingestion dashboard.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py monitor -h` |
| `-w, --watch` | flag | false | Continuously refresh dashboard (Ctrl+C to exit) | `python3 sweep.py monitor -w` |
| `--interval SEC` | integer | `3` | Refresh interval in seconds when `--watch` is used | `python3 sweep.py monitor -w --interval 5` |
| `--track TRACK` | choice | `all` | Filter monitor to `all`, `oracle`, or `vsam` | `python3 sweep.py monitor --track vsam -w` |
| `--no-color` | flag | false | Disable ANSI colors in dashboard | `python3 sweep.py monitor --no-color` |

---

### `python3 sweep.py logs` *(alias: `log`)*
View or stream execution logs.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py logs -h` |
| `-f, --follow` | flag | false | Stream and follow live output | `python3 sweep.py logs -f` |
| `-n, --lines N` | integer | `40` | Number of lines to tail | `python3 sweep.py logs -n 100` |
| `--track TRACK` | choice | all | Filter logs to specific track (`oracle` or `vsam`) | `python3 sweep.py logs --track oracle -f` |
| `--file FILE` | string | latest active | Specific log file path to view | `python3 sweep.py logs --file oracle/logs/job.log -f` |

---

### `python3 sweep.py oracle reload-table` / `python3 sweep.py vsam reload-table`
Truncates tables, deletes their `sweep_ctl.load_log` and `sweep_ctl.load_rejects` rows and loads the newest snapshot. Script: `sweep_reload.py`.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--tables TABLES` | string | required | Oracle: `schema.table`, or `table` = in every schema that has it. VSAM: the table name without a schema; it is always cleared in all schemas | `--tables bss01001.brokeraccount` |
| `--yes` | flag | false | Do it. Without it the command only shows what it would clear and load | `--yes` |
| `--no-load` | flag | false | Only clear the tables and their control entries | `--yes --no-load` |
| `--skip-inventory` | flag | false | Use the existing Step 02 file list instead of refreshing it; a file with a new name is then not found | `--skip-inventory` |
| `--s3 S3` | string | S3 bucket variable of the track | Prefix passed to the inventory | `--s3 s3://my-bucket/prefix/` |
| `--tbl-col MODE` | choice | `VSAM_TBL_COL` | VSAM only, passed to the inventory: `headers` or `copybook` | `--tbl-col copybook` |
| `--workers WORKERS` | integer | `ORACLE_WORKERS` | Parallel workers of the load | `--workers 8` |
| `--lock-timeout` | string | `30s` | Give up, changing nothing, when the tables cannot be locked in this time | `--lock-timeout 2min` |
| `--bg` | flag | false | Run as detached background daemon | `--yes --bg` |

---

### `python3 sweep.py cleanup-stage`
Drops the leftover staging tables in schema `sweep_stage` (normally empty: the tables are created inside each load's transaction and vanish with it).

| Flag | Type | Default | Description | Example |
|---|---|---|---|---|
| `--dry-run` | flag | false | List the tables and their sizes without dropping them (exit code 1 when any are found) | `python3 sweep.py cleanup-stage --dry-run` |
| `--lock-timeout T` | string | `2s` | Give up on a table that cannot be locked within this time (`500ms`, `2s`, `1min`); it is reported and skipped (exit code 1) | `--lock-timeout 10s` |

### `python3 sweep.py stop`
Terminate running background migration jobs cleanly: each registered PID is verified to be a SWEEP supervisor (a stale/re-used PID is never signalled), then the supervisor's whole process group (psql, aws, gzip children included) is terminated.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py stop -h` |
| `--name NAME` | string | all jobs | Specific background job name to terminate | `python3 sweep.py stop --name vsam_07_load_data` |
| `--kill-db` | flag | false | Also terminate in-flight PostgreSQL sessions opened by SWEEP (`application_name = 'sweep'`); other users' sessions are never touched | `python3 sweep.py stop --kill-db` |

---

### `python3 sweep.py run-all`
Automated end-to-end execution across tracks.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py run-all -h` |
| `--track TRACK` | choice | `all` | Track to execute: `oracle`, `vsam`, or `all` | `python3 sweep.py run-all --track oracle` |
| `--workers WORKERS`| integer | `4` | Parallel workers for ingestion steps | `python3 sweep.py run-all --workers 8` |
| `--skip-apply-obj` | flag | false | VSAM: skip Step 06 (primary keys): every table stays keyless | `python3 sweep.py run-all --skip-apply-obj` |
| `--force-truncate` | flag | false | Forwarded to the VSAM load step (see Step 06) | `python3 sweep.py run-all --force-truncate` |
| `--tbl-col MODE` | choice | `headers` | Forwarded to VSAM Step 02 | `python3 sweep.py run-all --tbl-col copybook` |
| `--bg` | flag | false | Run full pipeline as one detached background job (stops at the first failing step) | `python3 sweep.py run-all --track all --bg` |

---

## 5. Environment Variables (`sweep.env`)

All parameters can be pre-configured via `sweep.env` located in the root repository folder (copy `sweep.env.sample`).
**Variables already exported in your shell win over `sweep.env`**, so `VAR=value python3 sweep.py ...` always works. Priority: a flag on the command line > the shell > `sweep.env` > the built-in default.

`sweep.env` is the central control file: **every setting the code reads is in `sweep.env.sample` with its default and a one-line description** (grouped: workers & tools, timeouts / retries / stall watch, Oracle load behaviour, Oracle staging & batches, VSAM, security). `python3 sweep.py check` lists the value in force of every variable as `NAME ---- value  (default | env file | shell)`; the database (`PG*`) and AWS settings (`AWS_*`, the S3 buckets) are not listed there because `check` shows them in their own lines. A test keeps the code, the registry (`ENV_REGISTRY` in `sweep_common.py`) and the sample file in step: a new setting must be added to both. A wrong value (`SWEEP_TRIGGER_MODE=bogus`) stops with a clear message.
`sweep.env` is git-ignored; never commit it.

| Variable | Description | Example / Default |
| :--- | :--- | :--- |
| `PGHOST` | Target Aurora PostgreSQL host address | `aurora-cluster.xyz.us-east-2.rds.amazonaws.com` |
| `PGPORT` | Target PostgreSQL port | `5432` |
| `PGDATABASE` | Target database name | `sweep` |
| `PGUSER` | Target database master user | `postgres` |
| `PGPASSWORD` | Target database password. Optional if `~/.pgpass`, `PGPASSFILE` or `PGSERVICE` is configured | `secret_password` |
| `PGSSLMODE` | PostgreSQL SSL connection mode | `prefer` (or `require`) |
| `SWEEP_ALLOW_NO_PASSWORD` | Set to `1` for trust / peer authentication (no password, no `.pgpass`) | unset |
| `SWEEP_PSQL_TIMEOUT` | Timeout in seconds for every `psql` call (queries, DDL files); `0` = no limit. Oracle `load-obj` statements have no limit | `7200` |
| `SWEEP_LOAD_TIMEOUT` | Optional cap in seconds for one file load (`\copy` pipeline); `0` = no limit, a file takes as long as it needs. On expiry the load and its S3/gzip children are killed | `0` |
| `SWEEP_HEAD_THREADS` | Parallel S3 `HEAD` requests used to compare LastModified / ETag / size of already-loaded files before a load | `16` |
| `SWEEP_STAGING` | Default for `--staging`: `auto`, `cluster` or `temp` | `auto` |
| `SWEEP_STAGING_MIN_MB` | Default for `--staging-min-mb` (compressed MB) | `256` |
| `SWEEP_ALT_KEY_TEMP_LIMIT_GB` | Oracle Step 06: cap (GB) on temporary files while the FK / key / alternate-key probes run (`0` = no cap); a missing privilege is ignored - set `temp_file_limit` in the parameter group then | `100` |
| `SWEEP_STALL_WARN_MIN` | Minutes without progress (no data fed, no step finished) of a file load - or a running `load-obj` statement - before SWEEP logs a warning with the live state of its database sessions (wait event, ages, blocking pid, running statement); repeated every N minutes; `0` = off | `20` |
| `SWEEP_FILE_RETRIES` | Extra attempts of a **file load** that fails on a transient network / server error (S3 stream reset, lost or terminated connection, gzip cut short). The file is one transaction, so it is reloaded from the start; `0` = never retry. Data errors (rejects over the limit, count mismatch, constraint errors) and timeouts are never retried | `2` |
| `SWEEP_VSAM_COUNT_ROWS` | VSAM Step 07 counts the rows of each table before its load (exact `count(*)`) for the before / removed / after numbers; `0` skips it (numbers show `n/a`) | `1` |
| `SWEEP_DELTA_BATCH_ROWS` | Oracle Step 06 **delta mode**: a big file (chunked path) with a primary / unique key is loaded in committed batches of about this many rows (all versions of a key in one batch, last line wins); `0` = off, one transaction per file as before. A failed batch leaves the earlier batches committed; the file is then not marked as loaded | `5000000` |
| `SWEEP_DELTA_WORK_MEM` | `work_mem` of one delta batch and of the prepare steps (e.g. `1GB`, `512MB`) | `1GB` |
| `SWEEP_MAX_REJECTS` | Oracle Step 06: default of `--max-rejects` (fail a file at this many rejected rows; `0` = never fail on rejects) | `0` |
| `SWEEP_TRIGGER_MODE` | Oracle Step 06: default of `--trigger-mode` (`auto`, `replica`, `disable`) | `auto` |
| `SWEEP_FAST_BULK` | Oracle Step 06: `1` = default of `--fast-bulk` on (there is no flag to turn it off for one run: set the variable to `0`) | `0` |
| `SWEEP_PLAIN_INSERT` | Oracle Step 06: `1` = default of `--plain-insert` on | `0` |
| `SWEEP_CHUNK_ROWS` | Oracle Step 06: default of `--chunk-rows` (rows per chunk of a big file; `0` = never chunk) | `1000000` |
| `SWEEP_CHUNK_MIN_MB` | Oracle Step 06: default of `--chunk-min-mb` (compressed MB from which a file is chunked) | `256` |
| `VSAM_MODE` | Run mode of the VSAM steps: `quality` (keys, upserts) or `data` (raw: no keys, truncate + load) | `quality` |
| `VSAM_ANALYZE_MAX_ROWS` | Rows of each file profiled by VSAM Step 03; `0` = all rows | `0` |
| `VSAM_S3_ASSUME_DEFAULTS` | `1` = assume the delimiter / header defaults for S3 files instead of reading them | `0` |
| `PSQL` | psql binary used for every database call | `psql` |
| `NO_COLOR` | Set to any value to turn the dashboard colours off | unset |
| `SWEEP_FILE_RETRY_WAIT` | Seconds before a file retry (multiplied by the attempt number: 30 s, then 60 s) | `30` |
| `SWEEP_CONNECT_RETRIES` | Retries (exponential backoff) for connection-establishment failures only; statements that actually ran are never retried | `3` |
| `AWS_DEFAULT_REGION` | AWS Region for S3 buckets | `us-east-2` |
| `ORACLE_S3_BUCKET` | S3 URI for Oracle track flat files | `s3://your-migration-bucket/oracle-migration-qa/` |
| `VSAM_S3_BUCKET` | S3 URI for VSAM track flat files | `s3://your-migration-bucket/vsam-migration-qa/` |
| `ORACLE_WORKERS` / `SWEEP_WORKERS` / `VSAM_WORKERS` | Default worker threads (first one set wins, in that order) | `4` |
| `VSAM_DELIM` / `VSAM_QUOTE` / `VSAM_ENCODING` | Delimiter / quoting / encoding handling for VSAM files | `auto` |
| `VSAM_TBL_COL` | Default for `--tbl-col`: `headers` (S3 file headers) or `copybook` (copybook column names) | `headers` |
| `VSAM_MAP_ACCEPT` / `VSAM_MAP_MIN` | Column-mapping thresholds: scores >= ACCEPT are ACCEPTED, >= MIN are REVIEW, below MIN UNMAPPED | `0.70` / `0.35` |
| `VSAM_COMMON_SCHEMA_CASE` | Case of the shared fallback schema name | `lower` |
| `VSAM_FOLDERS` | Comma-separated S3/local folders to scan (overrides discovery) | unset |
| `VSAM_BASE` | Local directory scanned for VSAM files when not using S3 | repository root |
| `VSAM_COPYBOOK_DIR` | Directory holding the COBOL copybooks | `vsam/inputs/copybooks` |
| `VSAM_MASTER_MAPPING` / `VSAM_MASTER_OVERRIDES` | Paths of the mapping / override workbooks | `vsam/inputs/vsam_master_mapping.xlsx` / `vsam_master_overrides.xlsx` |
| `VSAM_ANALYZE_MAX_ROWS` | Cap on rows read per file when profiling (`0` = all) | `0` |
| `PSQL` | `psql` executable to use | `psql` |
| `NO_COLOR` | Disable ANSI colours in the dashboard | unset |

> `sweep.env.sample` also lists `VSAM_CHUNK_ROWS` and `VSAM_ENABLE_FINTEC`; the current code does not read them, so they have no effect.
