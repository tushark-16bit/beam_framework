# Operations Manual — Beam Pipeline Framework

For the people who **configure, run and support** the automation. It says what the framework does, what you
must give it, what is optional, which paths depend on conditions, how to check a run, and how to read an
error. For how the code works inside, see `CLAUDE.md` and `WALKTHROUGH.md`. The rules for dates are in
`DATE_SCHEDULING_RULES.md` and for Balance & Control in `BNC_RULES.md`.

> **Status:** first edition, written from the code. Anything not yet built is marked **(planned)**.
> When config keys or error messages change, update this file in the same change (see §12).

---

## 1. What the automation does

```
 Airflow ──► Flex Template ──► main() ──► reads config rows from BigQuery (parameter_store)
                                  │
        ┌─────────────────────────┼───────────────────────────────┐
        ▼                         ▼                               ▼
 DATA_SOURCE_DOWNLOAD        REPORT_PROCESSING                  PIPELINE
 load one source into        run SQL steps on loaded data,      load every source a report
 DaRec, validate, mark       export files to GCS, email,        needs (one Dataflow job),
 DaRefer COMPLETED           mark RptRefer COMPLETED            then run the report
```

Three tables carry the state of a run:

| Table | One row per | Tells you |
|---|---|---|
| `parameter_store` | config item | what to run (data source, report, calendar) |
| `DaRefer` | data source run | status of a load (`LOADING` → `COMPLETED` / `FAILED_BNC` / `FAILED_TRANSFORM` / `FAILED`) |
| `DaRec` | page of ≤250 loaded rows | the loaded data (JSON), keyed by `da_id` |
| `RptRefer` | report run | status of a report (`LOADING` → `COMPLETED` / `FAILED`) |

Everything is configured in BigQuery. There is no JDBC and no code change for a new source or report.

**Important behaviour:** `main()` submits the job and **returns immediately**. The Airflow task ending
successfully means *submitted*, not *finished*. Loading, validation, the report and its email run on the
Dataflow workers afterwards. Check results in `DaRefer` / `RptRefer` and the Dataflow console (§9).

---

## 2. Choosing the process type

`--processType` is **mandatory** on every run.

| Process type | Use it to | Extra mandatory inputs | Blocks? |
|---|---|---|---|
| `DATA_SOURCE_DOWNLOAD` | load **one** data source | `--datasourceName` | no, submits and returns |
| `REPORT_PROCESSING` | run **one** report in the driver (no Dataflow job), assuming its sources are already `COMPLETED` | `--reportName` | runs to completion in the driver |
| `PIPELINE` | load **all** sources the report declares that are not yet `COMPLETED`, then run the report | `--reportName` | no, submits and returns |
| `STATUS_CHECK` | one-off check of a source's status (diagnostic) | `--datasourceName`, `--subprocessName`, `--periodId` | no |

`PIPELINE` is the normal choice for a report with several sources. It reads the **same** report config as
`REPORT_PROCESSING`; there is no separate pipeline config.

`STATUS_CHECK` exit codes: `0` = `COMPLETED`, `75` = still loading (not an error), any other non-zero =
terminal failure.

---

## 3. Command-line inputs

### 3.1 Mandatory / conditional

| Flag | Needed when | Notes |
|---|---|---|
| `--processType` | always | one of the four above |
| `--datasourceName` | `DATA_SOURCE_DOWNLOAD`, `STATUS_CHECK` | matches `parameter_name` of the source's config row |
| `--reportName` | `REPORT_PROCESSING`, `PIPELINE` | matches `parameter_name` of the report's config row |
| `--parentId` | whenever a config row is read | part of the lookup key (`parameter_group_name`); no default |
| `--subprocessName` / `--reportSubprocess` | optional | default `default`; part of the lookup key (`parameter_data_source`) |
| `--project` / `--paramBqProject` | always (project that holds config) | `--paramBqProject` defaults to `--project` |

### 3.2 Optional

| Flag | Default | Effect |
|---|---|---|
| `--runDate` | today in `--businessTimeZone` | the **Business Date** the run is for (§5). Use it to run for a past date |
| `--businessTimeZone` | `UTC` | zone used to decide "today" |
| `--manualOverrun` | `false` | rerun even if already `COMPLETED`; **does not** change eligibility or dates (§5.3) |
| `--jobRunId` | generated UUID | the one id for this run: logs, Dataflow label, BigQuery job label `job_run_id`, failure emails |
| `--customParamsJson` | empty | JSON object of extra query tokens; wins over a config's own `query_params` |
| `--paramBqDataset` | `dw` | dataset of `parameter_store` |
| `--paramStoreTable` | `parameter_store` | config table name |
| `--checkpointBqProject` / `--checkpointBqDataset` | `--project` / `pipeline_metadata` | where `DaRefer`, `DaRec`, `RptRefer`… live |
| `--daReferTable`, `--daRecTable`, `--rptReferTable`, `--rptDaMapTable`, `--rptStageDaTable`, `--rptOutputTable` | `DaRefer`, `DaRec`, `RptRefer`, `RptDaMap`, `RptStageDa`, `RptOutput` | table names |
| `--opsFailureEmail`, `--opsFailureFromAddress` | empty | who gets a failure email (§9.4). Empty = failures are only logged |

### 3.3 Inputs you should **not** pass

`--periodId`, `--periodStart`, `--periodEnd` are **ignored** for any item with a schedule. The period is
calculated from the Business Date (§5). Only `STATUS_CHECK` reads `--periodId`.

---

## 4. Data source config (`parameter_store`)

One row per source. Lookup key: `parameter_group_name` = `--parentId`, `parameter_data_source` =
`--subprocessName`, `parameter_name` = `--datasourceName`. The row's `parameters_val_json` holds the config.

### 4.1 Always required

| Key | Rule |
|---|---|
| `source_type` | `BQ`, `FILE` or `API` (case-insensitive). Anything else fails the load |
| `run_details_json` | the run schedule (§5). **Without it the source is not processed** and a failure notification is sent |

The row's `schema_of_json` (if used) can declare further top-level keys as required; missing ones fail the
load with the list of missing keys.

### 4.2 By source type (conditional)

| `source_type` | Populate | Leave empty (`{}` or absent) | Required inside |
|---|---|---|---|
| `BQ` | `query_details` | `file_details` | `query` |
| `FILE` | `file_details` | `query_details` | `type` (`CSV`/`EXCEL`), `location`, `prefix`/`suffix` |
| `API` | flat `api_*` keys (`api_endpoint`, `api_auth_type`, `api_auth_secret_id`, `api_headers_json`, `api_query_params_json`, `api_pagination_*`, `api_page_size`, `api_next_page_field`, `api_data_array_field`) | both | — (see `docs/modules/beam-io.md`) |

A populated block for the **wrong** type fails the load.

### 4.3 `query_details` (BQ)

| Key | Required | Notes |
|---|---|---|
| `query` | yes | multiline allowed (§4.6). Tokens are resolved (§6) |
| `table` | no | only used to fetch the schema. **Leave blank** if the query reads several tables. Bare name uses `bq_settings.fetch_options` project/dataset |
| `schema` | no, **recommended** | `[{"name":"c","type":"INT64"}]`. Types: `STRING INT64 FLOAT64 BOOLEAN BYTES DATE DATETIME TIME TIMESTAMP NUMERIC BIGNUMERIC`. When present: no metadata call, strict value check |
| `query_params` | no | `{"token":"value"}` custom tokens |

Without `schema`: the framework uses `table` metadata if `table` is set; otherwise it runs a one-row preview
of the query and treats every column as text.

### 4.4 `file_details` (FILE)

| Key | Required | Default | Notes |
|---|---|---|---|
| `type` | yes | | `CSV` or `EXCEL` |
| `location` | yes | | `gs://bucket/dir/` |
| `prefix`, `suffix` | yes (together they name the file) | | placeholders `{date}` `yyyy-MM-dd`, `{dateCompact}` `yyyyMMdd`, `{periodId}`, `{fileDate}`. Include the extension in `suffix` |
| `has_header` | no | `false` | `true`: the row at `first_row` is the header |
| `first_row` | no | `1` | 1-based start row |
| `delimiter` | no | | CSV |
| `sheet_index` | no | `0` | EXCEL |
| `last_column` | no | auto | Excel-style letter fixing the width |
| `date_pattern` | no | | enables `{fileDate}` (e.g. `yyyyMM`) |

Stored rows use column **letters** (`A`, `B`, …). Header names are kept once per page, not in each row.
Reports read FILE data by letter (`'$.A'`); BQ data by real column name.

### 4.5 Other optional blocks

| Key | Purpose | Notes |
|---|---|---|
| `bq_settings.fetch_options` | `project_id`, `dataset`, `location` for **reading** the source | `location` is the BigQuery job location |
| `bq_settings.storage_options` | `page_size` rows per `DaRec` page | whole number 1–1000, default 250 |
| `bnc` | Balance & Control check | §7.3 |
| `min_row_count`, `max_row_count` | bounds on loaded rows | text numbers |
| `data_transform_query` (+ `data_transform_min_row_count`, `data_transform_max_row_count`) | reshape the stored rows before `COMPLETED` | `FROM data`, fields via `JSON_VALUE(row_json,'$.f')` |
| `date_params` | extra date tokens | §6 |
| `failure_email_*` | email on a failed load | see `docs/modules/beam-core.md` |

### 4.6 Writing the JSON

A raw line break or tab inside a string value is accepted (so a multiline SQL can be pasted). Double quotes
inside the SQL must be escaped `\"`; prefer single quotes in SQL. Everything else must be valid JSON.

### 4.7 Old flat keys

`bq_table`, `bq_query`, `file_type`, `file_location`, … are still read as a fallback per field. If both the
new block and the flat key exist, the new block wins.

---

## 5. Scheduling: when does an item run, and for which period

Every data source **and** every report must have a schedule and an existing calendar. Nothing falls back
to the command line. Details and rules: `DATE_SCHEDULING_RULES.md`.

### 5.1 `run_details` fields

| Field | Required | Meaning |
|---|---|---|
| `frequency` | yes | `DAILY`, `MONTHLY`, `QUARTERLY`, `ANNUALLY` (not `WEEKLY`) |
| `calendarKey` | yes | row `FINACOE_Calendars` / `<calendarKey>` in `parameter_store` with weekend and holiday days |
| `freqRunDay` (report: `freqDtl`) | non-DAILY | start of the run window, `WD+n` / `WD-n` |
| `maxFreqRunDay` | no | end of the window, inclusive. Empty = no upper bound |
| `dayLag` | no | `WD-n` / `CAL-n` for DAILY; for others a `WD-`/`CAL-` prefix means *current* period, anything else the *previous* period |
| `dateType` | no | data source `MONTHLY` only: `lastBusDayMonth` or `lastDayMonth` |

Source: `run_details_json` (a JSON object as text). Report: nested `run_details` object, run-window key is
`freqDtl`.

### 5.2 Outcome of the schedule check

| Outcome | Meaning | What happens | What to do |
|---|---|---|---|
| `ELIGIBLE` | may run today | runs | — |
| `NON_BUSINESS_DAY` | Business Date is a weekend/holiday in the calendar | skipped, no checkpoint row, not an error | rerun on a business day |
| `NOT_YET_ELIGIBLE` | before `freqRunDay` | skipped, rechecked next run | wait, or pass an eligible `--runDate` |
| `EXPIRED` | after `maxFreqRunDay` | skipped | pass an eligible `--runDate` |
| `NOT_EVALUABLE` | schedule is missing/invalid | **not processed + failure notification** (other sources continue) | fix the config (§10.2) |

### 5.3 The period id

Calculated, never typed: DAILY `yyyyMMdd`, MONTHLY `yyyyMM`, QUARTERLY `yyyyMMddqq` (first date of the
quarter + 2-digit quarter), ANNUALLY `yyyy`. This is the `per_id` in `DaRefer` and `RptRefer`.

`--manualOverrun` **never** changes eligibility or dates. To rerun a past period, pass the `--runDate` that
is eligible for it *and* `--manualOverrun=true`.

---

## 6. Query tokens

Resolved in this order, in source queries, BnC queries and report SQL:

1. **Alias tokens** (reports only): `{raw_trades}` → that data source's staged rows, or a prior step's table.
2. **Standard tokens**: `{periodStart}`, `{periodEnd}` (`yyyy-MM-dd`), `{periodId}`, `{runDate}`. The
   `%periodStart%` style is identical, for queries where `{}` clashes.
3. **`date_params`** (configured): `[{"token":"{label}","source":"PERIOD_END","format":"MMM-yy","case":"UPPER"}]`.
   `source`: `PERIOD_ID PERIOD_START PERIOD_END RUN_DATE`; `case`: `UPPER LOWER AS_IS`; optional `apply_to`
   (a report `step_name`, `bq_query`, or `bnc_query`).
4. **Custom tokens**: `query_params` plus `--customParamsJson` (the CLI value wins).

An unknown `{name}` is left unchanged and a WARN lists it in the driver log. Substituted values are plain
text, so quote them in SQL (`'{label}'`).

---

## 7. What a data source run does (conditional flow)

```
config loaded ─► schedule check ─► already COMPLETED? ─► create DaRefer row (LOADING)
                  (§5.2)            (skip unless --manualOverrun)
                                                          │
                  read source ─► optional transform chain ─► store pages in DaRec
                                                          │
                       finalize on the worker:
                       1 row-count check (always)        → FAILED_BNC on mismatch
                       2 min/max bounds (if configured)  → FAILED_BNC
                       3 Balance & Control (if `bnc`)    → FAILED_BNC
                       4 data_transform_query (if set)   → FAILED_TRANSFORM
                       5 write status                    → COMPLETED
```

### 7.1 Skips (no error, no row)
Nothing eligible and pending → no job is submitted at all. This is the normal outcome on most days.

### 7.2 Finalize statuses

| `sta_cd` | Cause |
|---|---|
| `COMPLETED` | all checks passed |
| `FAILED_BNC` | row-count mismatch, bounds, or a Balance & Control mismatch / unevaluable check. The transform is skipped. Reports that need this source stay blocked |
| `FAILED_TRANSFORM` | `data_transform_query` failed or its output row count is outside its bounds. **Original rows are left untouched** |
| `FAILED` | any other error in finalize |
| `LOADING` | still running, or the job died before finalize (see §10.4) |

Finalize problems are **recorded and emailed, not thrown**: the Dataflow job can show *Succeeded* while
`DaRefer` says `FAILED_BNC`. Only a read/sink error fails the job itself.

### 7.3 Balance & Control (`bnc`)

| `type` | Compares | Extra keys |
|---|---|---|
| `SOURCE_QUERY` | count and amount from your query (first two columns of the **last** row) vs the stored rows | `source_query`, `dest_column` |
| `EXCEL_SHEET` | cells A2 (count) and B2 (amount) of the sheet after the data sheet | `dest_column` |
| `COUNT_ONLY` | rows read by the pipeline vs rows stored | — |
| `SQL_STATUS` | a query returning `bncstatus` (must contain `SUCCESS`) and `bnctext`; every `?` becomes the `da_id` | `source_query` |
| `NONE` / absent | no check | — |

`variance_allowed` is an absolute tolerance on the amount (default 0; query sources get +0.001).
`error_on_failure` (blank = `true`) controls **only** whether the failure email is sent; the status is
`FAILED_BNC` either way. A present-but-incomplete `bnc` fails the check. The result text is in
`DaRefer.bal_and_cntl_smry_tx`.

### 7.4 `--manualOverrun` on a source
Always creates a **new** `DaRefer` row. Once the new run is `COMPLETED`, the previous run's `DaRec` pages are
deleted. The old `DaRefer` row is never changed.

---

## 8. Report config (`parameter_store`)

Row key: `parameter_name` = `--reportName`, `parameter_data_source` = `--reportSubprocess`,
`parameter_group_name` = `--parentId`.

| Block | Required | Notes |
|---|---|---|
| `datasources[]` | yes (for a report that reads data) | `datasource_name`, `datasource_subprocess`, `transform_alias`, `is_required` |
| `transforms[]` | no | SQL steps (below) |
| `outputs[]` | no | exports (below) |
| `email` | no | no `email` = no email |
| `run_details` | **yes** | report schedule (§5). Missing = not processed |
| `preprocessing[]` | no | BigQuery steps run **before** data is staged; cannot use data-source aliases |
| `date_params`, `output_bq_table`, `output_bq_input_alias` | no | |

### 8.1 Data sources of a report

| Setting | Effect |
|---|---|
| `is_required: true` | the report fails (or, in PIPELINE, aborts) unless that source is `COMPLETED` for the period |
| `is_required: false` | a missing source does not stop the report |
| `lookback_from` / `lookback_to` | both or neither, both ≤ 0, `from ≥ to`. Every period from the report's own back to `lookback_to` must be `COMPLETED` |
| source finer than the report (daily source, monthly report) | **every** source period inside the report period must be `COMPLETED`; all their rows are staged |
| source coarser than the report | the report fails (not supported) |

### 8.2 Transform step
`step_order`, `step_name`, `input_alias`, `output_alias`, `query_template`, `output_bq_table`
(materialised result), optional `query_params_json`. Steps run in `step_order`. Reading data-source rows:
`JSON_VALUE(stage_ds_json_tx, '$.field')` (BQ sources: real column names; FILE sources: letters).
A step can use several aliases to join sources.

### 8.3 Outputs (conditional by `sink_type`)

| `sink_type` | Required | Result |
|---|---|---|
| `GCS` (default) | `input_alias`, `output_format` (`CSV`/`JSON`), `gcs_path`; optional `file_prefix`, `file_suffix`, `include_header` | file `gcs_path` + `file_prefix` + `{reportName}_{periodId}_{runDate}` + `file_suffix` + `.csv/.json`; attachable to the email |
| `BQ` | `bq_sink_table` | copy of the result to that table |
| `API` | `api_endpoint` | **not implemented yet**: a warning is logged and nothing is sent |

### 8.4 Email
`to_list` must be non-empty (an empty list means no email is sent); optional `cc_list`, `subject_template`, `body_template`, `from_address`, `encrypted`.
Tokens: `{reportName}` `{reportSubprocess}` `{periodId}` `{periodStart}` `{periodEnd}` `{runDate}`.
GCS outputs are attached. The attachment is found by the name stem `reportName_periodId` in the output
folder, newest match wins, so an extra prefix on the stored file name is tolerated.
**If no `EmailSendUtility` implementation is configured the email is skipped with a warning; the report is
not failed.**

### 8.5 Report run flow
```
schedule ─► already COMPLETED? (skip unless --manualOverrun) ─► RptRefer LOADING
 ─► preprocessing ─► required sources COMPLETED? ─► stage rows ─► transform steps
 ─► exports ─► RptOutput rows, staging cleared ─► email ─► RptRefer COMPLETED  (or FAILED)
```
Failure reasons (`ReportProcessingException.reason`): `CONFIG_NOT_FOUND`, `PREPROCESSING_FAILURE`,
`DATASOURCE_UNAVAILABLE`, `STAGING_FAILURE`, `TRANSFORM_FAILURE`, `OUTPUT_FAILURE`, `EMAIL_FAILURE`, `UNKNOWN`.

### 8.6 Report validations and conditional email templates — **(planned)**
Optional checks on report results (greater/less than expected) that pick a different email. Not built yet;
design pending.

---

## 9. Checking a run

### 9.1 In order
1. **Airflow / launcher log:** did submit succeed? A failure here is a driver error (§10).
2. **`DaRefer` / `RptRefer`:** status of this period.
3. **Dataflow console:** job state and step errors (read/sink failures).
4. **BigQuery job history by label** `job_run_id` (§9.3) — works without worker logs.

### 9.2 Status queries (replace dataset/table names if changed)
```sql
-- Latest runs of a source
SELECT da_id, srce_nm, vsn_no, per_id, sta_cd, bal_and_cntl_smry_tx, lst_updt_ts
FROM `PROJECT.pipeline_metadata.DaRefer`
WHERE srce_nm = 'trades' ORDER BY da_id DESC LIMIT 10;

-- Latest runs of a report
SELECT rpt_id, rpt_nm, per_id, sta_cd, lst_updt_ts
FROM `PROJECT.pipeline_metadata.RptRefer`
WHERE rpt_nm = 'daily_trades_report' ORDER BY rpt_id DESC LIMIT 10;

-- Rows loaded for one run
SELECT COUNT(*) AS pages FROM `PROJECT.pipeline_metadata.DaRec` WHERE da_id = 123;
```

### 9.3 Everything one run did in BigQuery
Every BigQuery query/export job the framework creates carries the label `job_run_id` = the run's
`--jobRunId`. Find it in the driver log ("Job run ID: …") or the failure email.
```sql
SELECT creation_time, job_id, state, error_result.message, query
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'job_run_id' AND l.value = '<id>')
ORDER BY creation_time;
```
The worker also records breadcrumb queries (`SELECT 'finalize da_id=… stage=…'`) so you can see how far
finalize got without worker logs. Labels are lowercase; an id with capitals or spaces appears lowercased with `_`.

### 9.4 Failure emails
Sent only if `--opsFailureEmail` is set **and** an email implementation is configured; otherwise the failure
is only logged. Every email starts with the Job run ID. Driver failures are sent by the launcher; worker
failures by the worker.

---

## 10. Errors and what they mean

### 10.1 Config could not be loaded (driver, before any job)
Surfaces as `DataSourceDownloadException(INVALID_INPUT)` / `PipelineException(CONFIG_NOT_FOUND)` /
`ReportProcessingException(CONFIG_NOT_FOUND)`.

| Message contains | Cause | Fix |
|---|---|---|
| `No parameter_store row found for parent=…, datasource=…, subprocess=…` | no row for that key | check `--parentId`, `--subprocessName`, `--datasourceName` against the row's three key columns |
| `No parameter_store row found for report parent=…` | same, for a report | check `--reportName`, `--reportSubprocess`, `--parentId` |
| `parameters_val_json is empty` | row exists, JSON blank | fill the JSON |
| `Failed to parse parameters_val_json` / `Failed to parse report config JSON` | invalid JSON | validate the JSON; escape `"` in SQL |
| `source_type is missing` / `Unknown source_type 'X'` | key absent or not `BQ`/`FILE`/`API` | set it |
| `query_details must be empty for source_type=FILE` (or `file_details … BQ`) | wrong block populated | empty the other block |
| `Required source config fields missing … : [..]` | key listed in `schema_of_json` not in JSON | add the keys |
| `run_details_json is not valid JSON` / `must be a JSON object` | schedule malformed | fix (it is one object) |
| `date_params is not valid JSON` / `must be a JSON array of objects` | bad `date_params` | fix; each entry needs `token`, `source`; bad format/case/source fails the load |
| `bq_settings.storage_options.page_size '…' is not a whole number` | | use 1–1000 |
| `Unknown sink_type 'X' … expected GCS, BQ, or API` | report output | fix |
| `bnc.variance_allowed '…' is not a number` (or negative), or an unknown `bnc` type | strict parsing | fix the `bnc` object |
| `--datasourceName is required for DATA_SOURCE_DOWNLOAD` / `--reportName is required for PIPELINE` | missing flag | pass it |

### 10.2 Schedule problems (`NOT_EVALUABLE`) — source skipped and notified

| Detail text | Fix |
|---|---|
| `no run schedule is configured (run_details missing)` | add `run_details` / `run_details_json` |
| `frequency '…' is missing or unsupported (supported: DAILY, MONTHLY, QUARTERLY, ANNUALLY)` | set `frequency` |
| `calendarKey is missing` | add `calendarKey` |
| `calendarKey '…' could not be resolved: …` | the `FINACOE_Calendars` row is missing, duplicated or malformed (needs `weekend`; holidays `yyyyMMdd,…`) |
| unparseable `WD±n`, or a **positive** DAILY `dayLag` | correct the value |

Not errors (item skipped quietly): `NON_BUSINESS_DAY`, `NOT_YET_ELIGIBLE`, `EXPIRED` (§5.2).
"Nothing happened and no job was submitted" almost always means one of these or "already `COMPLETED`".

### 10.3 Job failed on a worker (Dataflow shows Failed)

| Symptom | Cause | Fix |
|---|---|---|
| a value fails its declared type, message names column, type and value | `query_details.schema` disagrees with the data | correct the schema or the query |
| file not found / `FileSourceException` | path built from `location`+`prefix`+`suffix` does not exist | check the placeholders; the path is exact; a misspelt placeholder stays in the name |
| `Failed to parse CSV` / `Failed to parse Excel file` | wrong `type`, delimiter, sheet, or a corrupt file | check `file_details` |
| BigQuery error in the read step | the source query fails when run | run the resolved query (logged at INFO in the driver) by hand |

The driver log prints each BQ source's **fully resolved query** and BnC query, which is the first thing to
copy into the BigQuery console.

### 10.4 Job "succeeded" but data is not usable

| `DaRefer.sta_cd` | Look at | Typical cause |
|---|---|---|
| `FAILED_BNC` | `bal_and_cntl_smry_tx` → `text` and `bnc` block | `row_count_mismatch: stored X rows in DaRec but pipeline processed Y`; `row_count X < min Y` / `> max Y`; BnC count/amount mismatch ("Status: …"); BnC query/sheet unreadable |
| `FAILED_TRANSFORM` | same JSON, `transformOutputRowCount` | `data_transform_query` SQL error, or output rows outside its min/max |
| `FAILED` | worker log / job history | unexpected error in finalize |
| stays `LOADING` | Dataflow job state | the job failed before finalize, or is still running. A genuine stall: rerun with `--manualOverrun=true` |

### 10.5 Report problems

| Reason / message | Cause | Fix |
|---|---|---|
| `DATASOURCE_UNAVAILABLE` | a required source not `COMPLETED` for the period (or a lookback/finer period is missing). `Cannot work out the periods needed from data source '…'` = the source is coarser than the report | run the source first, or fix frequencies |
| `ABORTED_REQUIRED_DATASOURCE` (PIPELINE) | a required source ended in a failed state | fix the source (§10.4) and rerun |
| `PREPROCESSING_FAILURE` | a `preprocessing` step failed | fix the SQL |
| `STAGING_FAILURE` | copying source pages into `RptStageDa` failed | check `DaRec` has rows for that `da_id` |
| `TRANSFORM_FAILURE` | a step's SQL failed | the failing step and resolved SQL are in the log; check aliases and `JSON_VALUE` keys (FILE = letters) |
| `OUTPUT_FAILURE` | an export failed, or `bq_sink_table is required for BQ output` / `api_endpoint is required for API output` | fix the `outputs` entry |
| `EMAIL_FAILURE` | the email could not be built or sent, e.g. no file matching `reportName_periodId` in the output folder | check the export wrote the file and the name contains the stem |
| email silently not sent | no `EmailSendUtility` configured (a WARN is logged) | configure it |
| report not run, no `RptRefer` row | schedule outcome other than `ELIGIBLE`, or already `COMPLETED` | §5.2; `--manualOverrun` for the latter |
| a column shows `NULL` or empty in the report | wrong `JSON_VALUE` key, or FILE source read by name instead of letter | use letters for FILE |

---

## 11. Pre-run checklist

**New data source**
1. Row exists with the right three key columns; `source_type` set; JSON valid.
2. Only the matching details block populated.
3. `run_details_json` with `frequency` and `calendarKey`; the calendar row exists.
4. BQ: `query` runs by hand with the tokens substituted; `schema` declared if possible.
5. FILE: file exists at the exact resolved path; `has_header`/`first_row` match the file.
6. If `bnc` is set, run its `source_query` by hand and confirm it returns count then amount.

**New report**
1. Row exists; `run_details` set; every `datasources[]` source has a config row and a schedule.
2. Aliases used in SQL are declared; FILE columns referenced by letter.
3. `outputs` have the keys their `sink_type` needs; `gcs_path` ends with `/`.
4. `email.to_list` set; an email implementation is configured in the deployment.
5. Dry run on a past date: `--runDate=<eligible date>` (and `--manualOverrun=true` if it already ran).

---

## 12. Keeping this manual correct

Update this file in the same change whenever you add or change a config key, a flag, a status, an error
message or a conditional path. Where the manual and the code disagree, the code wins; fix the manual.
Source of truth: `docs/modules/*.md` (per-area detail), `CLAUDE.md` §8–§19 (flows), `DATE_SCHEDULING_RULES.md`,
`BNC_RULES.md`.

## 13. Glossary

| Term | Meaning |
|---|---|
| Business Date | the date the run is for (`--runDate` or today in the business time zone) |
| Reporting period / `per_id` | the period the data is for, calculated from the Business Date and `frequency` |
| `da_id` | id of one data source run; ties `DaRefer` to its `DaRec` pages |
| Page | up to 250 source rows stored as one JSON value in `DaRec` |
| Alias | the name a report SQL step uses for a data source or an earlier step's result |
| BnC | Balance & Control: compare counts/amounts of the stored data with a reference |
| Staging | the temporary copy of a source's pages used while a report runs (`RptStageDa`) |
