# Operations Manual — Beam Pipeline Framework

For the people who **configure, run and support** the automation. It says what the framework does, what you
must give it, what is optional, which paths depend on conditions, how to check a run, and how to read an
error. For how the code works inside, see `CLAUDE.md` and `WALKTHROUGH.md`. The rules for dates are in
`DATE_SCHEDULING_RULES.md` and for Balance & Control in `BNC_RULES.md`.

> **Status:** first edition, written from the code. Anything not yet built is marked **(planned)**
> (currently nothing).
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
   (a report `step_name`, `bq_query`, `bnc_query`, or `email` for the report's email subject/body — no
   `apply_to` means every query **and** every email, so `{reportingDate}` with `dd/MM/yyyy` works in a subject).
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
| `GCS` (default) | **one of** `input_alias` or `query`; `output_format` (`CSV`/`JSON`), `gcs_path`; optional `name`, `file_prefix`, `file_suffix`, `include_header`, `skip_if_empty` | file `gcs_path` + `file_prefix` + `{reportName}_{periodId}_{runDate}` + `file_suffix` + `.csv/.json`; attachable to the email |
| `BQ` | **one of** `input_alias` or `query`; `bq_sink_table` | copy of the result to that table |
| `API` | `api_endpoint` | **not implemented yet**: a warning is logged and nothing is sent |

**Where an output's rows come from — exactly one of:**
- `input_alias`: the result of an earlier transform step (or a data source alias).
- `query`: SQL run **when the file is made**, so no separate transform step or table is needed for it. It can use
  aliases (`{recon}`), the standard tokens, the report's `date_params` (an entry's `apply_to` can name the output by
  its `name`) and custom tokens. The result is written to a temporary table (named `tmp_<reportName>_<name or
  outputN>` in the checkpoint dataset), exported, and the temporary table is dropped.
Giving both, or neither, fails the config load (`output … has both input_alias and query` / `needs input_alias or query`).

**`name`** (optional; letters, digits, `_`, starting with a letter; unique in the report). It is what an email
template's `attach_outputs` list refers to (§8.4). An output without a name is attached only by a template that
attaches everything (`attach_outputs: true`).

**`skip_if_empty`** (default `false`): when the output has **no rows**, nothing is written — no file, no
`RptOutput` row, nothing attached to the email (a log line says so). Use it for exception files ("unmatched
records") that should only exist when there is something to show.

### 8.4 Email
`to_list` must be non-empty (an empty list means no email is sent); optional `cc_list`, `subject_template`, `body_template`, `from_address`, `encrypted`, `attach_outputs`.
Tokens: `{reportName}` `{reportSubprocess}` `{periodId}` `{periodStart}` `{periodEnd}` `{runDate}`.
GCS outputs are attached. The attachment is found by the name stem `reportName_periodId` in the output
folder, newest match wins, so an extra prefix on the stored file name is tolerated.
**If no `EmailSendUtility` implementation is configured the email is skipped with a warning; the report is
not failed.**

### 8.5 Report run flow
```
schedule ─► already COMPLETED? (skip unless --manualOverrun) ─► RptRefer LOADING
 ─► preprocessing ─► required sources COMPLETED? ─► stage rows ─► transform steps

 ─► exports ─► RptOutput rows ─► VALIDATIONS (if configured) ─► staging cleared
 ─► email (rule-selected template, else default) ─► any validation failed? RptRefer FAILED : COMPLETED
```
Failure reasons (`ReportProcessingException.reason`): `CONFIG_NOT_FOUND`, `PREPROCESSING_FAILURE`,
`DATASOURCE_UNAVAILABLE`, `STAGING_FAILURE`, `TRANSFORM_FAILURE`, `OUTPUT_FAILURE`, `VALIDATION_FAILURE`,
`EMAIL_FAILURE`, `UNKNOWN`.

### 8.6 Report validations and conditional email

Optional. After the outputs are written the report can check its results and choose the email to send
from the outcome. **A failed validation fails the report** (`RptRefer` = `FAILED`,
reason `VALIDATION_FAILURE`), but the selected email is sent first — unless the validation is
`"severity": "WARN"` (below). With no `validations` block nothing changes.

```json
"validations": [
  {"name": "total_ok",  "query": "SELECT SUM(total) FROM {summary}",
   "operator": ">=", "expected": 1000000, "tolerance": {"abs": 0.01}},
  {"name": "ties_to_ctl", "query": "SELECT SUM(total) FROM {summary}",
   "operator": "=", "expected": {"query": "SELECT control_total FROM `p.d.control` WHERE per = {periodId}"},
   "tolerance": {"pct": 0.1}},
  {"name": "rows_in_range", "query": "SELECT COUNT(*) FROM {summary}",
   "operator": "BETWEEN", "expected": [900, 1100]}
],
"email_rules": [
  {"name": "all_good", "when": "ALL_PASS",                                  "template": "ok"},
  {"name": "total_break", "when": {"fail": "total_ok"},                     "template": "break"},
  {"name": "mixed", "when": {"and": [{"fail": "ties_to_ctl"}, {"pass": "rows_in_range"}]}, "template": "break"},
  {"name": "anything_else", "when": "DEFAULT",                              "template": "generic_fail"}
],
"email_templates": {
  "ok":    {"to_list": ["ops@x.com"], "subject_template": "Recon OK {periodId}", "body_template": "All checks passed.", "attach_outputs": false},
  "break": {"to_list": ["ops@x.com"], "cc_list": ["lead@x.com"],
            "subject_template": "RECON BREAK {periodId}: {total_ok.actual} vs {total_ok.expected}",
            "body_template": "{validation.summary}", "attach_outputs": true},
  "generic_fail": {"to_list": ["ops@x.com"], "subject_template": "Report {periodId}: {validation.failed} failed", "body_template": "{validation.summary}"}
}
```

**A validation** (`name`, `query`, `operator`, `expected`; `tolerance`, `pass_message`, `fail_message`, `severity` optional)
- `name`: letters, digits, `_`, starts with a letter, unique; `validation` is reserved.
- `query`: returns **one value** (the first column of the last row). It may use report aliases
  (`{summary}`, or a data-source alias), the standard tokens, `date_params` (an entry's `apply_to` can name
  the validation) and custom tokens. It runs **before staged data is cleared**, so it can read a data-source
  alias directly.
- `operator`: `=`, `!=`, `>`, `>=`, `<`, `<=` or `BETWEEN` (names `EQ NE GT GE LT LE` also work).
- `expected`: a **literal** (`1000000`, `"OK"`, or a token such as `"{controlTotal}"`), a **query**
  (`{"query": "SELECT …"}`, same one-value rule), or for `BETWEEN` a two-item list `[low, high]` whose items
  may each be a literal or a query.
- `tolerance`: `{"abs": n}` **or** `{"pct": n}` (percent of the expected value), never both, never negative.
  It widens the pass region: `=` ±tol, `!=` outside ±tol, `>=` allows `expected − tol`, `<=` allows
  `expected + tol`, `BETWEEN` widens both ends. Not allowed with `>` or `<`.
- `pass_message` / `fail_message`: the text shown in the email table and `{<name>.message}` instead of the
  generated one (`{actual}` and `{expected}` can be used inside). An `ERROR` always shows its technical reason.
- `severity`: `FAIL` (default) or `WARN`. A `WARN` validation that fails is **still reported as failed** in the
  email (table, `{<name>.status}`, rule selection) but the report finishes `COMPLETED`. Use it for findings to
  review (e.g. unmatched records in a reconciliation) rather than a broken report. An `ERROR` (cannot be
  evaluated) fails the report whatever the severity. Any other value fails the config load.
- The query must return **exactly one row** (an aggregate such as `COUNT(*)` / `SUM(…)`): the last row of an
  unordered result is the one used.
- Numbers compare exactly. `=` / `!=` fall back to a text comparison if either side is not a number; every
  other operator needs numbers.

**Outcomes:** `PASS`, `FAIL`, or `ERROR`. `ERROR` = the validation could not be evaluated (query failed, no
row, NULL, not a number where one is needed). **`ERROR` counts as failed everywhere** (never a pass), and
the other validations still run.

**Email rules** — tried in order, **first match wins**. `when` is:

| Form | Meaning |
|---|---|
| `"ALL_PASS"` / `"ANY_FAIL"` / `"DEFAULT"` | every validation passed / at least one failed / always true |
| `{"fail": "a"}` / `{"pass": "a"}` | that one validation failed / passed |
| `{"any_fail": ["a","b"]}` | at least one of the named validations failed (empty list = all) |
| `{"all_pass": [...]}`, `{"any_pass": [...]}`, `{"all_fail": [...]}` | same idea; empty list = all validations |
| `{"and": [c1, c2, …]}`, `{"or": [c1, c2, …]}`, `{"not": c}` | combine any of the above, nested as deep as you like |

If no rule matches, the report's normal `email` block is used (no `email` block = no email). Each rule names a
template from `email_templates`; a template has the same fields as `email`.

**`attach_outputs`** (on the `email` block and on every template) chooses which written files go in the email:

| Value | Attached |
|---|---|
| `true` (default) | every file that was written |
| `false` | none |
| `["matched", "unmatched_db"]` | only the outputs with those `name`s (an output that was skipped as empty is simply not there) |
| `[]` | none |

A name that is not an output's `name` fails the config load (`…attach_outputs names unknown output '…'`); any
other value type fails it too. Which template applies is still decided by `email_rules`, so "attach the matched
file on a clean day, all the exception files on a bad day" is two templates with two lists.

**Email tokens** (subject and body, in addition to the usual ones): `{<name>.actual}`, `{<name>.expected}`,
`{<name>.status}` (`PASS`/`FAIL`/`ERROR`), `{<name>.message}`; `{validation.status}` (`ALL_PASS` or
`ANY_FAIL`), `{validation.failed}` (comma list), `{validation.summary}` (one line per validation; in the
body lines are separated by `<br/>`), `{validation.table}` (an HTML table with the columns **Process Key**
(the validation name), **Message**, **Check Status**; plain `name | message | status` text in a subject).
Values are HTML-escaped in the body. The report's `date_params` also apply to the subject and body (see §6).

**Worked example — reconciliation report.** A complete, runnable-shaped config is in
[`docs/examples/gtc_fx_collateral_recon_report.json`](examples/gtc_fx_collateral_recon_report.json) (a unit test
loads it through the real parser, so it stays valid). How it is built:
- Two data sources (a FILE source and a BQ source) are read as `{fileData}` / `{dbData}`. Steps 1–2 name their
  columns (`file_rows`, `db_rows`).
- Step 3 `recon` is **one `FULL OUTER JOIN`** of the two on the match key, with a `recon_status` column:
  `MATCHED`, `FILE_ONLY` (in the file, missing in the DB) or `DB_ONLY` (in the DB, missing in the file). The file side
  joins its three lookups with **`LEFT JOIN`**, so a row whose lookup fails stays in the result as `FILE_ONLY`
  (with `lookup_ok = FALSE`) instead of silently disappearing.
- The three outputs (`matched`, `unmatched_file`, `unmatched_db`) each carry their **own `query`** that filters
  `recon` by `recon_status`, so no extra transform steps or tables are needed; `skip_if_empty` is on the two
  unmatched ones, so an exception file exists only when there are exceptions.
- Five validations feed one `{validation.table}`: matched > 0 and no duplicate match keys (`FAIL`); no unmatched DB
  rows, no unmatched file rows, no lookup failures (`WARN`), each counting `recon_status` rows in `{recon}`.
  `email_rules`: `ALL_PASS` → `ok` (`"attach_outputs": ["matched"]`: the matched file only), otherwise → `break`
  (`["matched", "unmatched_file", "unmatched_db"]`: the matched file plus whichever exception files exist).
- `run_details` is `DAILY` with `dayLag: "WD-1"` (report for the previous business day); `date_params` give the
  `{reportingDate}` and `{processingDate}` shown in the email.
Replace the placeholders before use: `gs://your-bucket/...`, the e-mail addresses, the `calendarKey`, the
`datasource_subprocess` values and the `prj-d-facoe-us.dw` dataset of the intermediate tables.

**Where to read the results:** the driver/worker log (one line per validation, the rule that matched, and
the failure message) and the email. Results are not stored in a table.

**Reruns:** a rerun (`--manualOverrun`, or any rerun of a `FAILED` report) executes everything again:
validations are re-evaluated and the matching email is sent again.

**Config is checked when it loads.** These fail the load with a message naming the entry: a bad operator or
name, a missing `expected`, `BETWEEN` without two values, tolerance on `>`/`<` or both `abs` and `pct`,
duplicate validation names, an `email_rules` entry that names an unknown validation or template, `email_rules`
without any `validations`, a template without `to_list`, a `when` that is not one of the forms above.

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
| `validation '…' …` / `email rule '…' …` / `email_templates.… needs a non-empty to_list` / `Unknown 'when' …` | invalid `validations`, `email_rules` or `email_templates` (§8.6 lists what is checked) | fix the named entry |
| `output … has both input_alias and query` / `output … needs input_alias or query` / `output name '…' must be …` / `duplicate output name '…'` | invalid `outputs` entry (§8.3) | give each output exactly one of `input_alias`/`query`; names unique, letters/digits/`_` |
| `…attach_outputs names unknown output '…'` / `…attach_outputs must be true, false or a list of output names` | an email's `attach_outputs` (§8.4) | list only existing output `name`s |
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
| `VALIDATION_FAILURE` | one or more `validations` failed or errored (a `severity: WARN` failure does not count; an error always does). The report is `FAILED` **after** its email was sent. The message lists each failing validation with the comparison, e.g. `950 >= 1000 does not hold`; `ERROR` entries say why they could not be evaluated | fix the data or the expectation; rerun |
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
5. If `validations` are set: run each validation query (and each `expected` query) by hand with the tokens substituted and confirm it returns one value; every `email_rules` template exists.
6. Dry run on a past date: `--runDate=<eligible date>` (and `--manualOverrun=true` if it already ran).

---

## 12. Keeping this manual correct

Update this file in the same change whenever you add or change a config key, a flag, a status, an error
message or a conditional path. This is enforced: `scripts/check-docs.sh` (Stop hook and the `.githooks/pre-commit`
hook, enable with `git config core.hooksPath .githooks`) fails the commit when operator-visible code changes without this file. Where the manual and the code disagree, the code wins; fix the manual.
Source of truth: `docs/modules/*.md` (per-area detail), `CLAUDE.md` §8–§19 (flows), `DATE_SCHEDULING_RULES.md`,
`BNC_RULES.md`.

## 13. Glossary

| Term | Meaning |
|---|---|
| Business Date | the date the run is for (`--runDate` or today in the business time zone) |
| Reporting period / `per_id` | the period the data is for, calculated from the Business Date and `frequency` |
| `da_id` | id of one data source run; ties `DaRefer` to its `DaRec` pages |
| Page | up to 250 source rows stored as one JSON value in `DaRec`; each row is the record itself (`{"A":"USD",...}` for FILE, column-name keys for BQ). A run stored with rows shaped `{"raw_json":"{...}"}` predates a fix — report/BnC SQL on it sees NULLs; re-run it with `--manualOverrun` |
| Alias | the name a report SQL step uses for a data source or an earlier step's result |
| BnC | Balance & Control: compare counts/amounts of the stored data with a reference |
| Staging | the temporary copy of a source's pages used while a report runs (`RptStageDa`) |
