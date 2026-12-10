# Beam Pipeline Framework

A configurable, plug-and-play Apache Beam ETL pipeline framework for GCP Dataflow,
triggered by Apache Airflow (Cloud Composer). Supports BigQuery, GCS, and Pub/Sub.
Written in Java 17.

New to this codebase? [`docs/field-guide.html`](docs/field-guide.html) is a guided, browsable
walkthrough of how each process type runs end to end, the checks in place, and the trade-offs
behind how the framework is built — open it directly in a browser.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Apache Airflow (Cloud Composer)                            │
│  DataflowStartJobOperator  +  dag_run.conf JSON             │
│  "--sourceType=BQ --transformChain=filter-nulls,mask-pii"   │
└──────────────────────────────┬──────────────────────────────┘
                               │ submit fat JAR
                               ▼
┌─────────────────────────────────────────────────────────────┐
│  GCP Dataflow                                               │
│                                                             │
│  Source ──► Transform Chain ──► Sink                        │
│  (BQ/GCS/   (filter-nulls,      (BQ/GCS/                   │
│  PubSub)     mask-pii, ...)      PubSub)                   │
│                    │                                        │
│                    └──► Dead-Letter Sink (GCS)              │
└─────────────────────────────────────────────────────────────┘
```

## Module structure

```
beam-pipeline-framework/            ONE Maven module (single root pom.xml); the groups below are packages
│                                   under src/main/java/com/yourco/beam/ (and src/test/java/...)
├── core        (options, context, transform, retry, exception, model.*)  Pure contracts — options, transform SPI, retry, models (model.bq/file/api/query/source/
│                     datatransform/validation/schedule/checkpoint/report/email/pipeline)
├── io          (io.*)         Source/sink connectors — BQ, GCS, Pub/Sub, DLQ (io.source.bq/file/api, io.sink.bq, io.bq, …)
├── utils       (utils.*)      Shared utilities — utils.bq/date/query/validation/gcp/metrics
├── transforms  (transforms.*) Built-in transform library + extension point
└── runner      (runner.*)     Entry point — Main + runner.datasource/report/pipeline/notification; produces fat JAR

Classes are grouped by what they are *for*, inside each package group — a new class goes in the functional package
it belongs to, never in a package root. The full class-by-class map is in `CLAUDE.md` §4.
```

Dependency direction between the package groups (one-way only — a convention now: with a single
Maven module the compiler no longer enforces it, see CLAUDE.md §5):
```
beam-runner → beam-core, beam-io, beam-utils, beam-transforms
beam-transforms → beam-core, beam-utils
beam-io → beam-core
beam-utils → beam-core
beam-core → (nothing internal)
```

---

> Running or supporting the automation? Start with [`docs/OPERATIONS_MANUAL.md`](docs/OPERATIONS_MANUAL.md): inputs (mandatory / optional / conditional), flows, status checks and error troubleshooting.

## Quick start

### Prerequisites
- Java 17+
- Maven 3.8+
- `gcloud` CLI authenticated (`gcloud auth application-default login`)
- GCP project with Dataflow, BigQuery, GCS APIs enabled

### Build

```bash
git clone <your-repo-url>
cd beam-pipeline-framework

# Build and produce the deployable fat JAR
mvn package -DskipTests

# Output:
# target/beam-runner-1.0.0-SNAPSHOT-bundled.jar
```

### Run locally (DirectRunner — no GCP needed)

```bash
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
  --sourceType=GCS \
  --gcsSourcePath=gs://my-bucket/input/*.json \
  --transformChain=filter-nulls,mask-pii \
  --sinkType=GCS \
  --gcsSinkPath=gs://my-bucket/output/ \
  --deadLetterSink=gs://my-bucket/dlq/ \
  --piiFields=email,phone,ssn
```

### Run on Dataflow (batch)

```bash
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DataflowRunner \
  --project=my-gcp-project \
  --region=us-central1 \
  --tempLocation=gs://my-bucket/temp \
  --sourceType=BQ \
  --bqSourceTable=my-project:my-dataset.raw_orders \
  --transformChain=filter-nulls,mask-pii \
  --sinkType=BQ \
  --bqSinkTable=my-project:my-dataset.clean_orders \
  --writeDisposition=TRUNCATE \
  --retryPolicy=EXPONENTIAL \
  --maxRetries=3 \
  --deadLetterSink=gs://my-bucket/dlq/ \
  --runDate=2024-01-15 \
  --calendarName=NYSE \
  --businessEmail=reports@company.com \
  --devErrorEmail=oncall@company.com
```

### Run from Airflow

```python
from airflow.providers.google.cloud.operators.dataflow import DataflowStartJobOperator

dataflow_task = DataflowStartJobOperator(
    task_id="run_etl_pipeline",
    project_id="{{ var.value.gcp_project }}",
    location="us-central1",
    jar="gs://{{ var.value.jar_bucket }}/beam-runner-1.0.0-SNAPSHOT-bundled.jar",
    job_name="etl-pipeline-{{ ds_nodash }}",
    options={
        "--runner":           "DataflowRunner",
        "--project":          "{{ var.value.gcp_project }}",
        "--region":           "us-central1",
        "--tempLocation":     "gs://{{ var.value.temp_bucket }}/temp",
        "--sourceType":       "{{ dag_run.conf['sourceType'] }}",
        "--bqSourceTable":    "{{ dag_run.conf.get('bqSourceTable', '') }}",
        "--transformChain":   "{{ dag_run.conf['transformChain'] }}",
        "--sinkType":         "{{ dag_run.conf['sinkType'] }}",
        "--bqSinkTable":      "{{ dag_run.conf.get('bqSinkTable', '') }}",
        "--writeDisposition": "{{ dag_run.conf.get('writeDisposition', 'TRUNCATE') }}",
        "--retryPolicy":      "{{ dag_run.conf.get('retryPolicy', 'EXPONENTIAL') }}",
        "--maxRetries":       "{{ dag_run.conf.get('maxRetries', '3') }}",
        "--deadLetterSink":   "gs://{{ var.value.dlq_bucket }}/{{ dag_run.conf['jobName'] }}/",
        "--runDate":          "{{ ds }}",   # Airflow execution date
        "--calendarName":     "{{ dag_run.conf.get('calendarName', 'DEFAULT') }}",
        "--businessEmail":    "{{ var.value.business_email }}",
        "--devErrorEmail":    "{{ var.value.dev_error_email }}",
    }
)
```

Trigger with different configs per run:
```json
{
  "sourceType": "BQ",
  "bqSourceTable": "my-project:finance.daily_transactions",
  "transformChain": "filter-nulls,mask-pii",
  "sinkType": "BQ",
  "bqSinkTable": "my-project:finance.clean_transactions",
  "calendarName": "NYSE"
}
```

---

## How to configure behaviour (no code changes needed)

Everything the pipeline does is controlled by CLI flags passed from Airflow.
Change `dag_run.conf` JSON to change pipeline behaviour:

| What to change | Flag(s) to set |
|---|---|
| Read source | `--sourceType`, `--bqSourceTable`, `--gcsSourcePath`, `--pubSubSubscription` |
| Write destination | `--sinkType`, `--bqSinkTable`, `--gcsSinkPath`, `--pubSubTopic` |
| Which transforms run | `--transformChain=a,b,c` |
| Which fields to mask | `--piiFields=email,phone,tax_id` |
| Retry behaviour | `--retryPolicy`, `--maxRetries`, `--retryDelayMs` |
| Failed record destination | `--deadLetterSink` |
| Report date / Business Date | `--runDate=2024-01-15` (ISO-8601); unset → today in `--businessTimeZone` (default `UTC`) |
| Business calendar | `--calendarName=NYSE` |
| Notification email | `--businessEmail`, `--devErrorEmail` |
| BQ idempotency | `--writeDisposition=TRUNCATE` (safe re-run) or `APPEND` |

---

## How to add a new transform (without touching the framework)

1. Create a class implementing `BeamTransform` in any Maven module or separate project
2. Add `new MyTransform()` to the `TransformRegistry.of(...)` list in `beam-runner`'s `PipelineFactory`
3. Include the module in the fat JAR (Maven dependency)
4. Use the transform name in `--transformChain`

See `docs/modules/beam-transforms.md` for a complete step-by-step example with code.

---

## How to add a new source or sink

1. Create a class in `beam-io` extending `PTransform<PBegin, PCollection<Row>>`
2. Add a value to `SourceType` / `SinkType` enum in `beam-core`
3. Add a case in `SourceRouter` / `SinkRouter` (exhaustive switch — compiler enforces it)
4. Add required options to `FrameworkOptions`

---

## How to use calendar utilities in a report pipeline

The calendar utilities in `beam-utils` are stubs — implement them for your environment:

```java
// beam-utils/src/main/java/com/yourco/beam/utils/date/CalendarUtils.java
public static boolean isBusinessDay(LocalDate date, String calendarName) {
    // TODO: integrate with your holiday service / BQ holiday table
    throw new UnsupportedOperationException("Not yet implemented");
}
```

Once implemented, use them via `CalendarUtils.resolveEffectiveDate(options)` which
combines `--runDate`, `--businessDayOffset`, and `--calendarName` automatically.

### Finance Automation scheduling — `RunDateCalculator`

> The rules live in **[`DATE_SCHEDULING_RULES.md`](DATE_SCHEDULING_RULES.md)** — the BAU description
> verbatim plus the owner's decisions. Read it before changing anything date-related; it is not to be
> altered, nor the code to deviate from it, without the owner's approval.

Every data source (`run_details_json` in its params) and every report (`run_details` in its
config) can carry its own run schedule. All flows — `DATA_SOURCE_DOWNLOAD`, `REPORT_PROCESSING`
and both halves of `PIPELINE` — are governed by one set of rules, a port of the existing BAU
Finance Automation framework: `frequency + freqRunDay (freqDtl for reports) + maxFreqRunDay +
calendarKey` decide **whether it runs today** (DAILY: business day only; others: inside the
inclusive run window), `frequency + dayLag` decide **which period** it processes, and
`dateType + calendarKey` the **period-end date** (data sources). Items outside their window are
skipped, not failed, and re-evaluated on every run. **Every item needs a run schedule and an
existing calendar** — one without is not processed (a failure notification is raised), with no fallback
to command-line dates. **`--periodId` is not needed**: the period id is calculated from the Business
Date (`--runDate`, or today in `--businessTimeZone`) and stored with the dates. A DAILY `dayLag` is
`WD-n`/`CAL-n`; a positive one is an error. **`--manualOverrun` never changes eligibility or
dates** — it only bypasses the COMPLETED check and overwrites stored data, so when forcing a re-run
also pass the `--runDate` that is eligible. Calendars are read from the parameter table (`parameter_group_name = FINACOE_Calendars`, `parameter_name` = `calendarKey`) as `[{"Calendar":{"holiday":"20260101,20270901","weekend":"saturday,sunday"}}]`. Formats: `yyyy-MM-dd` for `{runDate}`/`{periodStart}`/`{periodEnd}` (and `%…%`),
email tokens and report file names; `yyyyMMdd` for FILE `{dateCompact}`; `file_date_pattern` for
FILE `{fileDate}`; `periodId` as an int — DAILY `yyyyMMdd`, MONTHLY `yyyyMM`, QUARTERLY `yyyyMMddqq` (first date of the
quarter + quarter number, Q1 2026 → `2026010101`), ANNUALLY `yyyy`. See `docs/modules/beam-utils.md`.

---

## How to handle secrets

**Never pass secrets as pipeline options** — they appear in Dataflow job metadata and logs.

```
✅ Correct pattern:
  1. Store secret in GCP Secret Manager
  2. Store only the secret ID in parameter_store, e.g. smtp_password_secret_id =
     projects/p/secrets/smtp/versions/latest (SourceFailureEmailConfig reads this key)
  3. Fetch at runtime: SecretManagerUtils.fetchSecret(emailConfig.smtpPasswordSecretId)
```

Grant `roles/secretmanager.secretAccessor` to the Dataflow + Cloud Composer service accounts.

---

## Agent / AI guide

[`CLAUDE.md`](CLAUDE.md) is the primary reference for any AI agent working in this repository.
It covers: file reading order, the mandatory README update rule, the complete file map, all
architecture rules, serialization rules, how to make every type of change, and what never to do.
It is written in plain language and is readable by any capable language model (Claude, GPT, Gemini, etc).

---

## Project layout deep-dive

Each former module keeps a reference page under `docs/modules/` explaining its internals:

- [`docs/modules/beam-core.md`](docs/modules/beam-core.md) — options, SPI interface, serialization rules
- [`docs/modules/beam-io.md`](docs/modules/beam-io.md) — connectors, schema contract, write dispositions
- [`docs/modules/beam-transforms.md`](docs/modules/beam-transforms.md) — built-in transforms, extension guide
- [`docs/modules/beam-utils.md`](docs/modules/beam-utils.md) — utility API reference, calendar stubs, secrets
- [`docs/modules/beam-runner.md`](docs/modules/beam-runner.md) — build, run locally, run on Dataflow

---

## Setting up git and pushing to a remote

```bash
cd /Users/tushark/IdeaProjects/beam-pipeline-framework

# Initialise git
git init
git add .
git commit -m "Initial commit: beam-pipeline-framework"

# Add your remote (GitHub, GitLab, Bitbucket, Cloud Source Repositories, etc.)
git remote add origin https://github.com/YOUR_ORG/beam-pipeline-framework.git

# Push
git push -u origin main
```

### Using with Cloud Source Repositories (GCP-native)

```bash
# Create the repo in GCP
gcloud source repos create beam-pipeline-framework --project=my-gcp-project

# Add as remote
git remote add google \
  https://source.developers.google.com/p/my-gcp-project/r/beam-pipeline-framework

git push google main
```

### Using elsewhere (another machine or CI)

```bash
# Clone
git clone https://github.com/YOUR_ORG/beam-pipeline-framework.git
cd beam-pipeline-framework

# Build
mvn package -DskipTests

# Upload JAR to GCS so Dataflow can access it
gsutil cp target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  gs://my-bucket/jars/beam-runner-1.0.0-SNAPSHOT-bundled.jar
```

### CI/CD pipeline (Cloud Build example)

```yaml
# cloudbuild.yaml
steps:
  - name: 'maven:3.9-eclipse-temurin-17'
    entrypoint: mvn
    args: ['package', '-DskipTests']

  - name: 'gcr.io/cloud-builders/gsutil'
    args: ['cp',
           'target/beam-runner-1.0.0-SNAPSHOT-bundled.jar',
           'gs://${_JAR_BUCKET}/jars/beam-runner-${SHORT_SHA}.jar']

substitutions:
  _JAR_BUCKET: my-artifact-bucket
```

---

## Process types

| `--processType` | What runs | Source config from |
|---|---|---|
| `DATA_SOURCE_DOWNLOAD` | Fetches raw data; stores every row as JSON in `DaRec`; tracks run lifecycle in `DaRefer`. Submits the job and **returns immediately** — no poll loop, no `waitUntilFinish()` | BQ `parameter_store` table (keyed by `parameter_group_name`, `parameter_data_source`, `parameter_name`) |
| `REPORT_PROCESSING` (DB-configured) | Checks `DaRefer` availability, stages data into `RptStageDa`, runs BQ transform chain, writes `RptOutput`, sends email | BQ `parameter_store` (nested JSON config) |
| `REPORT_PROCESSING` (legacy) | Source → transform chain → sink Beam pipeline | `--sourceType` CLI flag (leave `--reportName` blank) |
| `PIPELINE` | Same `--reportName`/`--reportSubprocess` as `REPORT_PROCESSING` — no separate config. **One call**: wires the report step onto the SAME batched Dataflow job as whichever datasources the report's own `datasources[]` declares and aren't already `COMPLETED` (gated on `Wait.on()`), submits once, and returns immediately. The report itself, and its completion email, run on a worker once every datasource branch finishes | Reuses the report's `datasources[]`/`is_required` — same BQ `parameter_store` row REPORT_PROCESSING already reads |
| `STATUS_CHECK` | Fast, synchronous, DB-only readiness poll — reads `DaRefer` directly, submits nothing, never blocks. `--reportName` set → checks a `PIPELINE` run's required datasources; blank → checks a single `DATA_SOURCE_DOWNLOAD` run. **Optional diagnostic only** — not needed for normal operation | Same BQ tables the process it's checking already uses |

`DATA_SOURCE_DOWNLOAD` and `REPORT_PROCESSING` can still be scheduled as **separate, sequential
Airflow DAGs** — first the download, then the report once all sources are `COMPLETED` — exactly
as before. `PIPELINE` is an additional option that runs a fixed sequence as a single JAR
invocation instead of one call per datasource plus a separate report call — it composes
`DATA_SOURCE_DOWNLOAD`'s existing factory (reusing it unchanged) rather than replacing it.

**Nothing in `main()` blocks on a submitted job, for either `DATA_SOURCE_DOWNLOAD` or `PIPELINE`.**
This deployment launches via a Dataflow Flex Template, whose launch contract requires `main()` to
build the pipeline, call `pipeline.run()`, and exit promptly — the launch operation is considered
complete once the launcher process exits, not once the submitted job finishes. A driver-JVM poll
loop (an earlier design here) violates that contract exactly as much as `waitUntilFinish()` would,
and was traced to a real incident (Airflow timing out at the graph level while the Dataflow job
was still — or already — running). So both process types submit and return immediately; the wait
for a datasource to finish, running the report, and sending completion/failure email all now
happen worker-side, gated by `Wait.on()` (a Beam data-dependency barrier, not a sleep loop) instead
of polling `DaRefer` from the driver JVM. `STATUS_CHECK` remains available as an optional,
non-blocking diagnostic only. See `docs/modules/beam-runner.md`'s "Why nothing blocks in `main()`"
section and `CLAUDE.md` §8/§9/§17 for the full call sequence.

## DATA_SOURCE_DOWNLOAD — per-source independent pipelines

Sources are **never merged**. Each source in `parameter_store` produces its own independent
Beam branch: read → transform chain → rows written as JSON blobs to `DaRec` (keyed by `da_id` from `DaRefer`).
Adding a new datasource requires only a BQ row in `parameter_store` — no code change.

### Supported source types

| Source type | What it reads | Key config fields |
|---|---|---|
| `API` | REST API with pagination | `api_endpoint`, `api_auth_type`, `api_auth_secret_id`, `api_pagination_strategy` |
| `FILE` | CSV or Excel on GCS | `file_type`, `file_location`, `file_prefix`, `file_suffix` (support `{date}`, `{dateCompact}`, `{periodId}`, `{fileDate}` placeholders — the last formatted via optional `file_date_pattern`, e.g. `yyyyMM`) |
| `BQ` | BigQuery table or SQL query | `query_details` (`table`, `query` — may contain `{periodStart}`, `{periodEnd}`, `{periodId}` tokens —, `query_params`, `schema`) + `bq_settings.fetch_options` (`project_id`, `dataset`, `location`) |

### Source config shape

Every source has the same JSON in `parameters_val_json`: a BQ source populates `query_details`, a FILE source
`file_details` (the other block stays empty — a populated block for the wrong type fails the load), BigQuery
defaults sit in `bq_settings` (`fetch_options` for reading the source, `storage_options` for storing rows in our
tables), and an optional `bnc` object configures Balance & Control:

```json
{
  "source_type": "FILE",
  "query_details": {},
  "file_details": {"type": "EXCEL", "location": "gs://bucket/in/", "prefix": "rev_", "suffix": ".xlsx",
                   "has_header": true, "sheet_index": 0, "first_row": 1, "date_pattern": "yyyyMM"},
  "bq_settings":  {"fetch_options": {"location": "US"}, "storage_options": {"page_size": 250}},
  "bnc": {"type": "EXCEL_SHEET", "dest_column": "TotalRevenueAmt", "variance_allowed": 1.0}
}
```

The old flat keys (`bq_project_id`, `bq_query`, `file_location`, …) are still read, per field, as a fallback.
Details and the full key list: `CLAUDE.md` §10.

### Query parameter injection

Pass `--periodStart=2024-01-01` and `--periodEnd=2024-01-31` as pipeline options (or configure
a per-source `run_details_json` schedule — see `RunDateCalculator` above). The source's resolved
dates are injected into the `bq_query` template at runtime via `QueryParameterResolver`:

```sql
-- In parameter_store.parameters_val_json, the query_details.query value:
SELECT * FROM trades WHERE trade_date BETWEEN '{periodStart}' AND '{periodEnd}'
```

Additional named params go in the `parameters_val_json` `query_params_json` field:
```json
{"startDate": "{periodStart}", "exchange": "NYSE"}
```

### Per-source transform chain

Each source can have an ordered list of transforms stored in `source_transforms_json`:

| Transform type | What it does |
|---|---|
| `LOOKUP` | Left-joins rows with a BQ lookup table. Config: BQ table ref, key fields, which output fields to merge into each row. |
| `GROUP_BY` | Groups rows by specified fields and applies aggregations: `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`. |
| `SORT_BY` | Sorts rows per-bundle by specified fields. For global ordering, use a BQ view with `ORDER BY` instead. |

### Per-source validation

After the pipeline writes rows to `DaRec`, the driver JVM validates:

| Check | Configuration | Result on failure |
|---|---|---|
| Header check | `required_headers_json` | Logged at pipeline-assembly time |
| Row count | `min_row_count`, `max_row_count` | `DaRefer.sta_cd = FAILED_BNC` |
| Balance & Control (BnC) | `bnc` — source control values (a query's count/amount, an Excel BnC sheet, a row count or a SQL status) vs the stored rows; rules in [`BNC_RULES.md`](BNC_RULES.md) | `DaRefer.sta_cd = FAILED_BNC` |
| Fixed-total sum rule | `bnc_rules_json` — field + expected sum + tolerance% | `DaRefer.sta_cd = FAILED_BNC` |

### Run tracking (DaRefer)

Every run writes one row to `DaRefer` (configured via `--daReferTable`, default `DaRefer`):

| `sta_cd` | Written when |
|---|---|
| `LOADING` | Before `pipeline.run()` — always |
| `COMPLETED` | Pipeline succeeded + all row-count and BnC checks passed |
| `FAILED_BNC` | Pipeline succeeded but row count outside bounds or BnC SUM exceeded tolerance |
| `FAILED` | Pipeline threw an exception |

All source rows are written to `DaRec` (configured via `--daRecTable`, default `DaRec`),
keyed by `da_id` from the `DaRefer` row. See `EXAMPLE.md` for full DDL.

## REPORT_PROCESSING — DB-configured reports

When `--reportName` is set alongside `--processType=REPORT_PROCESSING`, the
`ReportPipelineFactory` runs entirely in the driver JVM (no Dataflow job submission).

### Execution flow

```
 1. Fetch ReportConfig from BQ                 (parameter_store nested JSON)
 2. Insert RptRefer row sta_cd=LOADING         → rpt_id
 3. Run preprocessing steps                    (BQ jobs — BQ_QUERY)
 4. Check datasource availability              (all required DSes must have DaRefer sta_cd=COMPLETED)
 5. Add RptDaMap rows                          (rpt_id → da_id from DaRefer, one per datasource)
 6. Stage data into RptStageDa                 (copy DaRec's pages per map_id, batched — un-nested back to individual records on read)
 7. Build alias registry                       (alias → staged-data subquery or BQ table ref)
 8. Run transformation chain                   (BQ jobs; each step materialises to a BQ table)
 9. Export outputs to GCS / BQ
10. Insert RptOutput row per output; clear RptStageDa rows
11. Send email                                 (GCS outputs as attachments; if configured)
12. Update RptRefer sta_cd → COMPLETED / FAILED
```

### BQ tracking tables

All report tracking tables live in the BQ dataset specified by `--checkpointBqProject` and `--checkpointBqDataset`. Table names are CLI-configurable (defaults shown).

| Table | CLI flag (default) | Purpose |
|---|---|---|
| `RptRefer` | `--rptReferTable` | Report run lifecycle: one row per run, `sta_cd` = LOADING → COMPLETED / FAILED |
| `RptDaMap` | `--rptDaMapTable` | Maps each report run (`rpt_id`) to the datasource runs it consumed (`da_id` from `DaRefer`) |
| `RptStageDa` | `--rptStageDaTable` | Transient staging area: `DaRec`'s pages copied verbatim before transforms (batched, not per-record — un-nested back to individual records on read); deleted after export |
| `RptOutput` | `--rptOutputTable` | One row per output step: output code, report date, version, balance amount, type |

```sql
-- RptRefer: report run checkpoint
CREATE TABLE RptRefer (
  rpt_id       INT64    NOT NULL,   -- MAX(rpt_id)+1 sequence
  rpt_nm       STRING   NOT NULL,   -- report name
  per_id       INT64    NOT NULL,   -- period id (integer, e.g. 202401)
  rpt_ds       STRING,              -- report description
  sta_cd       STRING   NOT NULL,   -- LOADING | COMPLETED | FAILED
  creat_ts     DATETIME NOT NULL,
  lst_updt_ts  DATETIME NOT NULL
);

-- RptDaMap: links a report run to datasource da_ids
CREATE TABLE RptDaMap (
  map_id       INT64    NOT NULL,   -- MAX(map_id)+1 sequence
  rpt_id       INT64    NOT NULL,   -- FK → RptRefer.rpt_id
  da_id        INT64    NOT NULL,   -- FK → DaRefer.da_id
  lst_updt_ts  DATETIME NOT NULL
);

-- RptStageDa: transient staged pages (deleted after export). One row per DaRec page (batched
-- like DaRec, ≤250 records/JSON array), not one row per source record — un-nested back into
-- individual records on read by stagedDataSubquery(), so report SQL is unaffected.
CREATE TABLE RptStageDa (
  stage_id          INT64    NOT NULL,
  map_id            INT64    NOT NULL,   -- FK → RptDaMap.map_id
  stage_ds_json_tx  STRING   NOT NULL,   -- one DaRec page's JSON, copied verbatim
  query_config_tx   STRING,
  load_dt           DATE     NOT NULL,
  lst_updt_ts       DATETIME NOT NULL
);

-- RptOutput: one row per output per run
CREATE TABLE RptOutput (
  outpt_cd      STRING   NOT NULL,
  rpt_dt        DATETIME NOT NULL,
  vsn_no        INT64    NOT NULL,   -- increments per (rpt_id, outpt_cd) on reruns
  output_ds     STRING,
  line_refer_cd STRING,
  sched_tx      STRING,
  bal_am        FLOAT64,
  rpt_type_cd   STRING,
  rpt_id        INT64    NOT NULL,   -- FK → RptRefer.rpt_id
  lst_updt_ts   DATETIME NOT NULL
);
```

### Query template example

```sql
-- report_transformation_config.query_template
SELECT
  t.trade_id,
  t.amount * f.rate AS amount_usd,
  t.trade_date
FROM {trades} t
JOIN {fx_rates} f ON t.currency = f.currency_code
WHERE t.trade_date BETWEEN '{periodStart}' AND '{periodEnd}'
```

`{trades}` and `{fx_rates}` are `transform_alias` values from `report_datasource_ref`.
They resolve to `` `project.dataset.table` `` BQ standard SQL references at runtime.

### Trigger from Airflow

```python
options={
    "--processType":          "REPORT_PROCESSING",
    "--parentId":             "TRADING",          # → parameter_group_name in parameter_store
    "--reportName":           "daily_trades_summary",
    "--reportSubprocess":     "eod",
    "--periodId":             "202401",           # ignored — the period id is calculated from the run_details
                                                  # schedule (see DATE_SCHEDULING_RULES.md)
    "--periodStart":          "2024-01-01",
    "--periodEnd":            "2024-01-31",
    "--runDate":              "{{ ds }}",
    "--paramBqProject":       "my-gcp-project",
    "--paramBqDataset":       "dw",
    "--checkpointBqProject":  "my-gcp-project",
    "--checkpointBqDataset":  "pipeline_metadata",
    "--daReferTable":         "DaRefer",
    "--daRecTable":           "DaRec",
    "--rptReferTable":        "RptRefer",
    "--rptDaMapTable":        "RptDaMap",
    "--rptStageDaTable":      "RptStageDa",
    "--rptOutputTable":       "RptOutput",
    # --sinkType is NOT required — output routing comes from report output config
}
```

## PIPELINE — one call: submit, wait, run the report

`PIPELINE` takes the exact same `--reportName`/`--reportSubprocess` as `REPORT_PROCESSING` —
**there is no separate pipeline config.** A report already declares which datasources feed it,
and whether each one is mandatory, in its own `datasources[]`:

```json
{
  "datasources": [
    {"datasource_name": "trades",   "datasource_subprocess": "eod", "is_required": true, "lookback_from": 0, "lookback_to": -11},
    {"datasource_name": "fx_rates", "datasource_subprocess": "eod", "is_required": false}
  ],
  "...": "the rest of the report config, unchanged"
}
```

**Frequencies need not match (finer data sources).** A data source may be *finer* than the report that
reads it — e.g. daily data sources for a monthly report. The report then needs **every data source
period inside its own `periodStart`…`periodEnd`** to be `COMPLETED` (for a DAILY source: each day a run
could have produced — business days of the source's calendar, or for `dayLag` `CAL-n` the days whose
run day `d+n` is a business day) and reads the rows of **all** of them. A data source *coarser* than its
report fails the report. A lookback needs no equal frequency: it steps in the data source's own frequency, offset 0 being the report's period (same frequency) or the *last* data source period inside the report period (finer source). See `DATE_SCHEDULING_RULES.md` D7, Part 3 #11.

`lookback_from`/`lookback_to` (optional, both or neither; 0 or negative) make the report fail unless the data source is `COMPLETED` for every period from the report's own (0) back to `lookback_to`, stepping in the data source's own frequency (`0`/`-11` monthly = 12 months). The frequencies need not match: for a *finer* data source offset 0 is its last period inside the report period (see above).

### Configured date parameters (`date_params`)

A data source's or report's `parameters_val_json` may carry a `date_params` array that defines extra
query placeholders for the run's dates and period:

```json
"date_params": [
  {"token": "{periodLabel}", "source": "PERIOD_END", "format": "MMM-yy"},
  {"token": "{PERIODLABEL}", "source": "PERIOD_END", "format": "MMM-yy", "case": "UPPER"},
  {"token": "%PRD%",         "source": "PERIOD_ID"},
  {"token": "{asAt}",        "source": "RUN_DATE", "format": "dd/MM/yyyy", "apply_to": ["aggregate_by_currency"]}
]
```

`token` is the text as it appears in the query; `source` is `PERIOD_ID`, `PERIOD_START`, `PERIOD_END` or
`RUN_DATE`; `format` is a Java date pattern (case-sensitive: `MM` month, `mm` minutes; English month
names) — without one a date is `yyyy-MM-dd` and `PERIOD_ID` is the integer (with one, `PERIOD_ID` is its
start date in that format); `case` (optional) is `UPPER` (`JAN-24`), `LOWER` (`jan-24`) or `AS_IS` (default — Java prints `Jan-24`); Values are inserted as plain text, so quote a string value in the SQL (`WHERE label = '{periodLabel}'`); a placeholder that is still left in a query after resolution is logged as a WARN in the driver log. `apply_to` limits it to named queries (a report step's `step_name`, or
`bq_query` for a source's input query) — absent means every query. Resolved after the standard
`{periodStart}`-style tokens; a bad entry fails the config load.

`PIPELINE` reads that same `datasources[]`, batches whichever aren't already `COMPLETED` for the
period into **one** Dataflow job (never one job per datasource — sources stay independent
branches within it, the same "never merged" rule as standalone `DATA_SOURCE_DOWNLOAD`), wires the
report step onto that SAME pipeline via `ReportFinalizeTransform.wire()`, submits **once**, and
**returns immediately**. This deployment launches via a Dataflow Flex Template, whose launch
contract requires `main()` to submit and exit promptly, so the wait for every required datasource
to finish — like the report and its completion email — happens worker-side instead, gated by
`Wait.on()` (a Beam data-dependency barrier, not a `Thread.sleep` poll loop, and not
`PipelineResult.waitUntilFinish()` either).

A required datasource that isn't `COMPLETED` by the time `Wait.on()` unblocks throws
`PipelineException(ABORTED_REQUIRED_DATASOURCE)` — a one-shot check, no retry or timeout, since
`Wait.on()` already guarantees a terminal state. This — like any other failure in this
framework — flows through the same `FailureNotifier` path, called directly from the worker DoFn
since `main()` has already returned by the time this check runs. This is the exact same
required/optional gate (`ReportDatasourceRef.required`) `REPORT_PROCESSING` itself enforces
(`checkDatasourceAvailability()`), just checked earlier, before the report runs.

See `CLAUDE.md` section 10 for the full config shape and `docs/modules/beam-runner.md`'s
`PipelineSequenceFactory`/`ReportFinalizeTransform` sections for the execution flow.

```bash
java -jar beam-runner-bundled.jar \
  --processType=PIPELINE \
  --parentId=TRADING \
  --reportName=daily_trades_report \
  --reportSubprocess=eod \
  --periodId=202401 \
  --periodStart=2024-01-01 \
  --periodEnd=2024-01-31 \
  --paramBqProject=my-gcp-project \
  --paramBqDataset=dw \
  --checkpointBqProject=my-gcp-project \
  --checkpointBqDataset=pipeline_metadata
```

**`--manualOverrun` works exactly as it does standalone** — no separate PIPELINE-specific flag.
Every declared datasource bypasses its own `COMPLETED` guard and re-downloads, superseding its
previous run's `DaRec` rows once complete, same as standalone `DATA_SOURCE_DOWNLOAD`; the report
itself needs no flag at all: it has no `COMPLETED` guard of its own and always re-runs fresh,
pipeline or standalone.

**Optional diagnostic:** `--processType=STATUS_CHECK` with the same `--reportName`/
`--reportSubprocess`/`--periodId` is available separately as a one-shot, non-blocking readiness
check — not needed for the flow above, useful for an ops dashboard or a manual look:

```bash
java -jar beam-runner-bundled.jar \
  --processType=STATUS_CHECK \
  --reportName=daily_trades_report \
  --reportSubprocess=eod \
  --periodId=202401 \
  --paramBqProject=my-gcp-project \
  --paramBqDataset=dw
# Exit 0 = ready, exit 75 = still pending (not an error), any other non-zero = terminal failure
```

## Failure notification (all process types)

Each process type's own factory (`DataSourcePipelineFactory`, `ReportPipelineFactory`,
`PipelineSequenceFactory`, `DataSourceStatusChecker`) classifies its failures into a typed
exception — `DataSourceDownloadException`, `ReportProcessingException`, `PipelineException` —
before it reaches `Main`. `Main` wraps the whole run in one catch, picks a notification template
matching whichever type it received (a default template covers anything else), always logs it,
and — only if these two flags are set and an `EmailSendUtility` implementation is available —
emails it. This applies the same way whether the failure was synchronous (config errors,
`REPORT_PROCESSING`) or discovered by `DataSourceStatusChecker`'s in-process poll loop inside
`DATA_SOURCE_DOWNLOAD`/`PIPELINE` — it's thrown from the same `Main.main()` call that's still
running, blocked in that loop, so the same catch fires:

```bash
  --opsFailureEmail=oncall@example.com \
  --opsFailureFromAddress=pipeline-alerts@example.com
```

This is a last-resort address, separate from the per-source (`SourceFailureEmailConfig`) and
per-report (`ReportEmailConfig`) recipients those two factories already use at the point of
failure — `--opsFailureEmail` is the one that still works even if config never loaded at all. Both
flags default to empty; leave them unset to skip notification and just log. See
`docs/modules/beam-runner.md`'s "Failure handling" section and `CLAUDE.md` §19 for the full exception
hierarchy.

## Built-in transforms reference

| Token | Options | Description |
|---|---|---|
| `filter-nulls` | none | Drops rows with any null field; routes to DLQ with metrics |
| `mask-pii` | `--piiFields=email,phone,...` | SHA-256 hashes listed fields |
| `enrich-from-api` | (sample only) | Demonstrates `@Setup`/`@Teardown` lifecycle for HTTP clients |

## Side-effect transforms (parallel pipeline branches)

| Class | Produces | Use for |
|---|---|---|
| `SideEffectEmailTransform` | `PDone` | SMTP notifications (success/failure summary emails) |


### Request id

Every run has one id, `--jobRunId` (a UUID is generated if not passed), available in logs (`jobRunId` MDC key), on workers, as the `job_run_id` label on the Dataflow job and BigQuery jobs, and in failure emails. See `docs/modules/beam-core.md`.


## Code-quality plugins (Maven)

Configured once in the root `pom.xml` (versions in properties, rules in `config/`), bound to `mvn verify`:

| Plugin | Mode | What it does |
|---|---|---|
| maven-enforcer | **fails build** | Java 17+, Maven 3.6.3+, no JDBC drivers. (The old per-module dependency-boundary rule no longer exists — there is one module; see §5.) |
| spotless | **fails build** | removes unused imports and trailing whitespace, enforces a final newline. Fix with `mvn spotless:apply` |
| jacoco | report only (no threshold) | coverage at `target/site/jacoco/index.html` after `mvn test` |
| spotbugs | report only | bug patterns (`failOnError=false`, threshold High) |
| checkstyle | report only | `config/checkstyle.xml`: bans anonymous `DoFn`, `ServiceLoader.load`, `waitUntilFinish`, JDBC, `System.out`/`printStackTrace`; unused/star imports |
| pmd (+cpd) | report only | `config/pmd-ruleset.xml` correctness rules + copy/paste detection |

Report-only tools never fail the build yet; set `failOnViolation=true` (checkstyle/pmd) / remove `failOnError=false` (spotbugs) once their baseline is clean.


### Report validations

A report can check its results (`validations`) and choose the email by outcome (`email_rules` → `email_templates`, with `and`/`or`/`not` and per-validation `fail`/`pass`). A failed validation fails the report after its email is sent. See `docs/OPERATIONS_MANUAL.md` §8.6.
