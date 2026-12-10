# Agent Guide — beam-pipeline-framework

This file is the primary reference for any AI agent working in this repository.
Read it fully before making any changes. Written for any capable language model (Claude, GPT, Gemini, etc.).

---

> ## ⛔ DATE / SCHEDULING LOGIC — OWNER-APPROVED CONTRACT
>
> Anything that calculates a run date, reporting period, period id, run window or run eligibility
> (`RunDateCalculator`, `RunScheduleConfig`, `RunDates`, `DateUtils`, the `run_details` parsing, and
> every caller) is governed by **[`DATE_SCHEDULING_RULES.md`](DATE_SCHEDULING_RULES.md)**.
>
> 1. **Read that whole file before changing any date calculation.**
> 2. **Never alter Parts 1–2 of it, or make the code behave differently from them, without the owner's
>    explicit approval in the conversation.**
> 3. **If a request, a test, or existing code contradicts it — stop and ask the owner.** Do not resolve
>    it yourself and do not edit the file to match the code.
> 4. Where the contract is silent, do not guess silently: fail loudly (`NOT_EVALUABLE`) or record the
>    assumption in its Part 3.
> 5. Every behaviour in it needs a test in `RunDateCalculatorTest`.

---

> ## ⚠️ SELF-ENFORCEMENT — READ BEFORE TOUCHING ANY FILE
>
> **Documentation is part of every task. Update it in the same response as the code change.
> Do not wait to be asked. The user should never need to say "document that".**
>
> ### After every code change, before responding to the user:
>
> | Changed | Must also update |
> |---|---|
> | Any `.java` file under `.../io/` (package group `beam-io`) | `docs/modules/beam-io.md` — add/edit the class entry |
> | Any `.java` file under `.../utils/` (`beam-utils`) | `docs/modules/beam-utils.md` |
> | Any `.java` file under `.../transforms/` (`beam-transforms`) | `docs/modules/beam-transforms.md` |
> | Any `.java` file under `.../runner/` (`beam-runner`) | `docs/modules/beam-runner.md` |
> | New class added anywhere | Section 4 file map in this file (`CLAUDE.md`) |
> | New CLI flag in `FrameworkOptions` | Section 17 build reference + `docs/modules/beam-core.md` + root `README.md` |
> | Execution path changed | Section 8 or 9 in this file + `WALKTHROUGH.md` sequence diagram |
> | New BQ table or schema | Section 10 in this file + root `README.md` |
> | Architecture rule changed | Section 5 in this file + root `README.md` |
> | New example or runnable | `EXAMPLE.md` if it teaches the BQ param pattern |
> | **Any config key, CLI flag, default, status/lifecycle value, error message / exception reason, or conditional flow (operator-visible behaviour)** | **`docs/OPERATIONS_MANUAL.md` — mandatory, same change** (inputs, mandatory/optional/conditional, errors §10, checklist §11) |
>
> ### Enforcement mechanisms (automatically active in this repo)
>
> - **Stop hook** (`.claude/settings.json` → `scripts/check-docs.sh working`) — at the end of every Claude
>   response, warns if Java code changed without any doc, or operator-visible code changed without
>   `docs/OPERATIONS_MANUAL.md`.
> - **git pre-commit hook** (`.githooks/pre-commit` → `scripts/check-docs.sh staged`) — **blocks the commit** for the same
>   two cases. Enable once per clone: `git config core.hooksPath .githooks`.
>   Override only for genuine doc-free changes: `git commit --no-verify`.
>
> ### What "documented" means
>
> - The class appears in Section 4 of this file with a one-line description.
> - Its `docs/modules/<group>.md` page has an entry or updated entry.
> - If it changes an execution path, the execution path diagram (Section 8/9) reflects it.
> - If it adds a CLI flag, the flag appears in Section 17 and `docs/modules/beam-core.md`.
> - If it changes anything an operator sees or configures (key, flag, default, status, error text, conditional flow), `docs/OPERATIONS_MANUAL.md` is updated in the same change.
> - The commit message is descriptive enough that a reader can understand the change without
>   reading the diff.

---

For human-readable documentation, see [`docs/OPERATIONS_MANUAL.md`](docs/OPERATIONS_MANUAL.md) (operators: inputs, flows, errors — **update it whenever a config key, flag, status or error message changes**), [`README.md`](README.md), [`WALKTHROUGH.md`](WALKTHROUGH.md),
and the per-package-group reference pages in `docs/modules/`. [`docs/field-guide.html`](docs/field-guide.html) is a
browsable, narrative walkthrough of the same material — open it in a browser rather than reading
it as markdown.

---

## 1. What this project is

A configurable Apache Beam ETL pipeline framework in Java 17, running on GCP Dataflow and
triggered by Apache Airflow. It supports two process types:

- **DATA_SOURCE_DOWNLOAD** — fetches raw data from external sources (API, file, BigQuery),
  applies per-source transforms (lookup, group-by, sort), validates output, and writes to
  per-source BQ tables. Source config fetched from the **BigQuery** `source_config` table via
  `BigQuerySourceConfigRepository` — no JDBC, no code changes for new sources.
- **REPORT_PROCESSING** — reads downloaded data, applies a chained BigQuery transformation
  sequence, exports results to GCS files, and sends email with attachments. When `--reportName`
  is set, runs entirely in the driver JVM (no Dataflow job). All report configuration
  (stored as a nested JSON blob in `parameter_store`) is fetched from **BigQuery** — no JDBC.
  Falls back to a generic source → transform chain → sink Beam pipeline when `--reportName` is blank.

---

## 2. Mandatory directive — README updates

> **Every code change MUST be reflected in the README files. This is non-negotiable.**

| Type of change | READMEs to update |
|---|---|
| New transform | `docs/modules/beam-transforms.md` + root `README.md` |
| New source or sink connector | `docs/modules/beam-io.md` |
| New utility class | `docs/modules/beam-utils.md` |
| New pipeline option / CLI flag | `docs/modules/beam-core.md` + root `README.md` |
| Change to pipeline assembly logic | `docs/modules/beam-runner.md` |
| New module | Root `README.md` (module structure + dependency diagram) |
| Any architectural change | Root `README.md` + `WALKTHROUGH.md` (update the relevant diagram) |
| New BQ param/config table | `docs/modules/beam-io.md` (BQ config section) + root `README.md` |
| New model class | `docs/modules/beam-core.md` (model table) + this file (section 4 file map) |
| Operator-visible change (config key, flag, default, status, error message, conditional flow) | `docs/OPERATIONS_MANUAL.md` |

If you add a class → describe it.
If you add a flag → add it to the config table.
If you change behavior → update the section that describes it.
If a README becomes wrong → fix it. Do not leave it stale.

---

## 3. File reading order — fastest path to understanding

Read in this order for a complete mental model:

```
0.  DATE_SCHEDULING_RULES.md                          — date/scheduling contract (read FIRST for anything touching dates)
0a. docs/OPERATIONS_MANUAL.md                        — how to run, configure and troubleshoot (inputs, mandatory/optional/conditional, errors)
0b. BNC_RULES.md                                      — Balance & Control: legacy rules (Part 1), how this framework maps them (Part 2)
1.  WALKTHROUGH.md                                    — UML diagrams + execution flows (read this first)
2.  EXAMPLE.md                                        — end-to-end BQ param store example with DDL + run command
3.  .../options/FrameworkOptions.java       — all CLI flags; the config contract
4.  .../runner/Main.java                  — entry point; how process type routes
5.  .../runner/datasource/DataSourcePipelineFactory  — DATA_SOURCE_DOWNLOAD orchestration
6.  .../runner/report/ReportPipelineFactory      — REPORT_PROCESSING orchestration (BQ-based)
7.  .../io/params/BigQueryParameterAdapter    — key-value BQ param store interface + impl
8.  .../io/config/BigQueryReportRepository    — report config fetched from parameter_store nested JSON
9.  .../transform/BeamTransform.java        — transform interface; the extension contract
10. .../runner/pipeline/PipelineFactory.java       — legacy REPORT_PROCESSING (transform chain)
11. .../io/config/BigQuerySourceConfigRepository — source config rows fetched from BQ (DATA_SOURCE_DOWNLOAD)
12. .../io/source/SourceRouter.java            — source type → connector mapping
13. .../runner/datasource/SourceTransformChainAssembler — LOOKUP/GROUP_BY/SORT_BY assembly
14. .../io/bq/BigQueryJobService.java      — how BQ jobs run for reports
15. .../io/checkpoint/DataSourceCheckpointAdapter — checkpoint lifecycle (LOADING→COMPLETED/FAILED)
```

---

## 4. Complete file map

> **Build layout:** there is ONE Maven module (the root `pom.xml`, packaging `jar`). The names
> `beam-core`, `beam-io`, `beam-utils`, `beam-transforms`, `beam-runner` below are **package groups**
> (logical layers) under `src/main/java/com/yourco/beam/`, not Maven modules — package → group:
> `options/context/transform/retry/exception/model.*` = core, `io.*` = io, `utils.*` = utils,
> `transforms.*` = transforms, `runner.*` = runner. Their reference pages live in `docs/modules/`.
> Tests are under `src/test/java/...` in the same packages. The fat JAR is
> `target/beam-runner-<version>-bundled.jar` (name kept from the multi-module build).

Every source file, one line each. Classes are grouped by **what they are for**, then by connector type
(`bq` / `file` / `api` …). Package layout (all under `com.yourco.beam`):

```
beam-core        options  context  transform  retry  exception
                 model.source          SourceConfig (aggregates the rest)
                 model.bq              BqFetchConfig  BqSettings  SourceSchemaField
                 model.file            FileSourceConfig            model.api    ApiSourceConfig
                 model.query           QueryConfig  DateParamConfig
                 model.datatransform   SourceTransformConfig  AggregationConfig  LookupConfig  DataTransformConfig
                 model.validation      ValidationConfig  BncConfig  BncRule
                 model.schedule        RunScheduleConfig  RunDates
                 model.checkpoint      DataSourceCheckpoint  ReportCheckpoint  RptDaMap  RptStageDa  RptOutput
                 model.report          ReportConfig  ReportDatasourceRef  ReportDataPlan  ReportOutputConfig …
                 model.email           EmailParams  EmailAttachment  SourceFailureEmailConfig  ReportEmailConfig
                 model.pipeline        PipelineRunConfig  FailedRecord  Schemas
beam-io          io.source (router, GCS, Pub/Sub)  io.source.bq / .file / .api
                 io.sink (router, GCS, Pub/Sub, DLQ)  io.sink.bq     io.bq (BigQueryJobService)
                 io.checkpoint  io.records  io.config  io.params  io.email  io.util
beam-utils       utils.bq  utils.date  utils.query  utils.validation  utils.gcp  utils.metrics
beam-transforms  transforms  transforms.source  transforms.side
beam-runner      runner (Main only)  runner.datasource  runner.report  runner.pipeline  runner.notification  runner.example
```

**Where a new class goes:** into the functional package it belongs to — never into a package root, and
not into `model` itself. Add a package when a new function or connector type needs one, and update this
section. The paths in the entries below are relative to the module's base package
(`com/yourco/beam/`), e.g. `model/bq/BqFetchConfig.java` is `.../model/bq/BqFetchConfig.java`.

### beam-core — contracts only, no GCP code

```
options/FrameworkOptions.java         All CLI flags. Every pipeline option. Read this first.
options/ProcessType.java              Enum: DATA_SOURCE_DOWNLOAD | REPORT_PROCESSING | PIPELINE | STATUS_CHECK.
                                       DATA_SOURCE_DOWNLOAD and PIPELINE each submit their Beam job, then BLOCK
                                       in-process (a plain Thread.sleep poll loop re-reading DaRefer via
                                       DataSourceStatusChecker — never waitUntilFinish(), which specifically does
                                       not work on this platform) until the work reaches a terminal state; PIPELINE
                                       then also runs the report before returning. One Airflow call, one JVM
                                       invocation, all the way through email. STATUS_CHECK is an optional,
                                       non-blocking, single-check diagnostic — not part of the normal flow anymore.
                                       See PipelineSequenceFactory and DataSourceStatusChecker.
context/RequestContext.java          The request id that follows one run through every channel. It is --jobRunId: init(options) (Main, first thing) keeps a supplied id or generates a UUID and writes it back into the options, so it reaches the workers in the serialized pipeline options; attach(id | options) makes it current (process-wide current() + log MDC key `jobRunId`) — called by FinalizeDoFn and ReportRunDoFn on the worker; labels() → {job_run_id: <id>} in GCP label form (lowercase, [a-z0-9_-], ≤63) used on BigQuery jobs (BigQueryJobService) and the Dataflow job, so a run can be found in INFORMATION_SCHEMA.JOBS / the Dataflow console without worker logs. FailureNotifier prints it in every template. Add %X{jobRunId} to the log pattern. 4 tests in RequestContextTest.
context/WorkerLogging.java           open(PipelineOptions) / close(): every DoFn's @ProcessElement takes a PipelineOptions parameter and is shaped `WorkerLogging.open(pipelineOptions); try { ... } finally { WorkerLogging.close(); }` (RetryingDoFn, File/Api source, DataSourceRecordSinkTransform, all beam-transforms DoFns, FinalizeDoFn, ReportRunDoFn). open() attaches the request id (RequestContext); close() clears it. The two methods are the single place to call a deployment's own WorkerLoggingUtil add/close methods. New DoFns must follow this shape.
options/SourceType.java               Enum: GCS | BQ | PUBSUB | API | FILE
options/SinkType.java                 Enum: GCS | BQ | PUBSUB
options/RetryPolicyType.java          Enum: NONE | FIXED | EXPONENTIAL
options/WriteDispositionType.java     Enum: APPEND | TRUNCATE

transform/BeamTransform.java          Transform interface. name() + toComposite(). SUCCESS_TAG + DEAD_LETTER_TAG.
transform/TransformRegistry.java      Name index over explicitly constructed transforms: of(BeamTransform...) (no ServiceLoader). resolve(chainSpec) → List<BeamTransform>.

retry/RetryPolicy.java                Interface: shouldRetry(attempt, cause), delayMs(attempt).
retry/ExponentialRetryPolicy.java     Exponential back-off, ThreadLocalRandom jitter, 200ms cap.
retry/FixedRetryPolicy.java           Fixed delay, 200ms cap.
retry/RetryingDoFn.java               Generic retry + DLQ routing via TupleTag.

model/pipeline/FailedRecord.java               DLQ envelope. @DefaultCoder(SerializableCoder.class).
model/pipeline/Schemas.java                    RAW_JSON schema constant.
model/checkpoint/DataSourceCheckpoint.java       Checkpoint row: daId, srceNm, vsnNo, perId (int), flNm, balAndCntlSmryTx, staCd. BQ cols: da_id INT64, srce_nm, vsn_no, per_id INT64, fl_nm, bal_and_cntl_smry_tx, sta_cd. Timestamps: DATETIME (LocalDateTime).

-- DATA_SOURCE_DOWNLOAD models --
model/source/SourceConfig.java               Per-source config with Builder. Carries ALL per-source config (incl. bqSettings and bncConfig, never null). toBuilder() returns a
                                       Builder pre-populated with every field of the instance — use it (never a fresh
                                       builder()) when rebuilding a SourceConfig with only one or two fields changed, e.g.
                                       DataSourcePipelineFactory.resolveQueryTokens() swapping in a token-resolved
                                       bqFetchConfig, so a newly added field can never be silently dropped at that call site.
model/api/ApiSourceConfig.java            REST API config: endpoint, auth, pagination.
model/file/FileSourceConfig.java           File config: CSV/Excel, GCS location, delimiter, header. firstRow (1-based, default 1)
                                       skips leading rows before the header/first data row. lastColumn (Excel-style letter,
                                       optional) fixes column width; unset auto-detects from the widest row seen. fileDatePattern
                                       (optional, e.g. "yyyyMM") enables the {fileDate} placeholder in prefix/suffix, formatted
                                       via DateTimeFormatter — resolved in FileSourceAdapter.resolvePath() alongside {date}/
                                       {dateCompact}/{periodId}; unresolved (left literal) if the template uses it with no
                                       pattern configured, rather than silently dropping it.
model/bq/BqFetchConfig.java              BQ source: project, dataset, table, query, queryParams map, schema (List<SourceSchemaField>, optional), location (BQ job location, from bq_settings.fetch_options.location). Built from query_details (+ fetch_options defaults); tableRef() accepts a bare table or a qualified project.dataset.table.
model/bq/BqSettings.java                 Default BigQuery settings of one source — the `bq_settings` object, split by purpose: FetchOptions (project_id, dataset, location — reading the source: defaults a bare query_details.table is resolved against, and the job location of the source read / schema preview / BnC source query) and StorageOptions (page_size 1..1000, default 250 — source rows per DaRec page; used by the sink and by the data_transform_query replace). DaRec/DaRefer tables stay global (--checkpointBq*), not per-source.
model/validation/BncConfig.java                  Balance & Control check of one source — the `bnc` object (type SOURCE_QUERY | EXCEL_SHEET | COUNT_ONLY | SQL_STATUS | NONE, source_query, dest_column, variance_allowed, error_on_failure). Absent = none(). Strict: unknown type / non-numeric or negative variance throws at construction (config load fails). Rules and mapping decisions: BNC_RULES.md. withSourceQuery() returns a copy with the token-resolved query.
model/bq/SourceSchemaField.java          One declared column (columnName + bqType) for BqFetchConfig.schema. bqType is a real BQ SQL type name (STRING/INT64/FLOAT64/BOOLEAN/BYTES/DATE/DATETIME/TIME/TIMESTAMP/NUMERIC/BIGNUMERIC).
model/query/QueryConfig.java                Query template + paramMappings for token injection.
model/datatransform/SourceTransformConfig.java      One transform step: GROUP_BY | SORT_BY | LOOKUP.
model/datatransform/AggregationConfig.java          SUM/COUNT/AVG/MIN/MAX per field (used by GROUP_BY).
model/datatransform/LookupConfig.java               Lookup table config: BQ source, key fields.
model/validation/ValidationConfig.java           Post-fetch validation: header check, row count, BnC rules.
model/validation/BncRule.java                    One Balance-and-Control check: SUM(field) within tolerance %.
model/email/SourceFailureEmailConfig.java   Optional failure-notification email config on SourceConfig. Populated from failure_email_* keys in parameters_val_json. isPresent() guards send.
model/datatransform/DataTransformConfig.java        Optional post-storage SQL transform (query + min/max output row bounds), run within the same DATA_SOURCE_DOWNLOAD run by PostDownloadFinalizeTransform, before COMPLETED. A `WITH data AS (...)` UNNEST(DaRec) reunification CTE is always prepended to query before it runs — unconditional, not opt-in — so the operator's SQL just references `data` as a plain table. From data_transform_query/data_transform_min_row_count/data_transform_max_row_count.
model/schedule/RunScheduleConfig.java          Optional Finance Automation run schedule for one data source or report — the six BAU
                                       attributes, kept as raw configured strings (never computed here): frequency (DAILY/
                                       MONTHLY/QUARTERLY/ANNUALLY; WEEKLY never implemented in BAU → not evaluable), freqRunDay
                                       (run-window start, WD±n — read from "freqRunDay" for a source, "freqDtl" for a report,
                                       BAU naming), maxFreqRunDay (run-window end, inclusive, WD±n string; null = no upper bound),
                                       dayLag, dateType (lastBusDayMonth/lastDayMonth — data source MONTHLY only), calendarKey.
                                       Source: run_details_json in parameters_val_json; report: nested "run_details" object.
                                       hasSchedule() = any attribute set (none → the item is NOT processed, owner decision D5).
                                       Interpreted only by beam-utils/date/RunDateCalculator.java.
model/query/DateParamConfig.java            One operator-configured date/period query parameter from the `date_params` array of a source's or report's parameters_val_json: token (the exact placeholder text in the query), source (PERIOD_ID | PERIOD_START | PERIOD_END | RUN_DATE), optional Java date format (e.g. MMM-yy) and optional `case` (UPPER/LOWER/AS_IS, default AS_IS — `MMM-yy` gives `Jan-24`, with UPPER `JAN-24`) ( PERIOD_ID without a format = the integer id, PERIOD_ID with a format = the period's start date in that format), optional apply_to (report step_name(s), or `bq_query` for a source's input query, or `bnc_query` for its BnC source query, or `email` for a report's email subject/body; empty = every query and every email). Validated at construction (blank token / unknown source / bad pattern throws → config load fails). SourceConfig.dateParams / ReportConfig.dateParams.
model/schedule/RunDates.java                   The dates one eligible source/report run operates on: runDate = BAU Business Date
                                       (--runDate or today in --businessTimeZone), periodStart/periodEnd/periodId = BAU
                                       Reporting Period. Produced ONLY by RunDateCalculator.evaluateDataSource()/evaluateReport();
                                       every flow reads its dates from this instead of --runDate/--periodStart/--periodEnd/--periodId.
                                       Formats: runDateIso()/periodStartIso()/periodEndIso() yyyy-MM-dd (empty string when null) for
                                       {runDate}/{periodStart}/{periodEnd} and %…% tokens, email tokens, FILE {date}, report GCS file
                                       names; runDateCompact() yyyyMMdd for FILE {dateCompact}; FILE {fileDate} uses the source's
                                       file_date_pattern; periodId int (DAILY yyyyMMdd, MONTHLY yyyyMM, QUARTERLY yyyyMMddqq =
                                       first date of the quarter + 2-digit quarter, Q1 2026 → 2026010101, ANNUALLY yyyy) —
                                       calculated, never required on the CLI for a scheduled item — DaRefer/RptRefer per_id.

-- REPORT_PROCESSING models --
model/report/ReportConfig.java               Full report config assembled from parameter_store nested JSON blob (incl. validations / emailRules / emailTemplates; the constructor fails the load when rules name an unknown validation or template, rules exist without validations, validation names repeat, output names repeat, or an email's attach_outputs list names an unknown output). periodId is int (the
                                       --periodId it was fetched with; ReportPipelineFactory uses RunDates.periodId instead).
                                       runScheduleConfig from the optional "run_details" object (RunScheduleConfig.none() if absent).
model/report/ReportDataPlan.java             Serializable per-data-source plan of which source periods a report must find COMPLETED (validate) and which it reads (stage): none recorded → the report's own period; finer data source (D7) → every source period inside the report period; lookback → validate the whole range, stage only the report's own period. Built in the driver JVM by ReportPipelineFactory.resolveDataPlan() and carried to the worker in ReportRunDoFn.
model/report/ReportDatasourceRef.java        Required DS for a report + transform alias. Optional lookbackFrom/lookbackTo (config keys lookback_from/lookback_to, 0 or negative, from >= to; both or neither): the report fails unless every period from the report's own period (0) back to lookbackTo is COMPLETED, stepped in the data source's own frequency. hasLookback().
model/report/ReportPreprocessingStep.java    Pre-run step: BQ_QUERY or API_ENRICHMENT.
model/report/ReportTransformStep.java        One BQ query in the chain: inputAlias → outputAlias.
model/report/ReportOutputConfig.java         File output: CSV/JSON, GCS path, prefix, suffix. Rows come from exactly one of inputAlias (an earlier step's / data source alias) or `query` (own SQL, run when the file is made); optional `name` (letters/digits/_, unique) that email attach_outputs lists refer to; strict at construction. skipIfEmpty (`skip_if_empty`): write nothing (no file, no RptOutput row, no attachment) when the input alias has no rows.
model/report/ReportValidation.java           One post-report check (`validations[]`): name, query (one value), operator (= != > >= < <= BETWEEN), expected (literal | {query} | [low, high]), tolerance abs|pct (not with > <), optional pass_message/fail_message (shown in the email instead of the generated text; {actual}/{expected} allowed) and severity FAIL (default) | WARN (a failure is in the email but does not fail the report; an ERROR is always fatal). Strict at construction.
model/report/ValidationCondition.java        Serializable condition tree over validation outcomes (`email_rules[].when`): ALWAYS, PASS/FAIL(name), ANY_FAIL/ALL_PASS/ANY_PASS/ALL_FAIL(names, empty = all), AND/OR/NOT. ERROR counts as failed. matches(Map<name,passed>).
model/report/ReportEmailRule.java            One `email_rules[]` entry: name, `when` (ValidationCondition), template name. First match wins.
model/email/ReportEmailConfig.java          Email: to, cc, subject/body templates with tokens, fromAddress (from_address key), encrypted (default false), attachOutputs (attach_outputs, default true) or attachOutputNames (attach_outputs as a list of output names: only those outputs attach; attaches(name)). Used for the default `email` block and for every `email_templates` entry.
model/email/EmailParams.java                Sender/recipient envelope for EmailSendUtility: fromEmailAddress, subject, toList, ccList, encryptedOrNot. Built by SetEmailParams(), passed into CreateEmailRequest().
model/email/EmailAttachment.java            EmailSendUtility's attachment shape: fileName, content (InputStream), type (MIME string). Distinct from io/email/EmailAttachment.java (the older ReportEmailAdapter's shape) — never import both unqualified in the same file.
model/checkpoint/ReportCheckpoint.java           RptRefer row: rptId, rptNm, perId (int), rptDs, staCd, creatTs, lstUpdtTs. sta_cd: LOADING → COMPLETED / FAILED.
model/checkpoint/RptDaMap.java                   RptDaMap row: mapId, rptId, daId, lstUpdtTs. Links a report run to a data source da_id.
model/checkpoint/RptStageDa.java                 RptStageDa row: stageId, mapId, stageDsJsonTx, queryConfigTx, loadDt (DATE), lstUpdtTs. One row per DaRec page (batched, ≤250 records/JSON array — mirrors DaRec's own pagination), not one row per record; un-nested back to individual records on read by stagedDataSubquery(). Transient staging; deleted after transforms.
model/checkpoint/RptOutput.java                  RptOutput row: outptCd, rptDt, vsnNo, outputDs, lineReferCd, schedTx, balAm, rptTypeCd, rptId, lstUpdtTs. One per output step.
model/pipeline/PipelineRunConfig.java          Per-datasource runtime config from parameter_store. Replaces FrameworkOptions flags for source, sink, transforms, and retry/DLQ. Typed getters (getSourceType, getSinkType, getTransformChain, getPiiFields, getRetryPolicy, getDeadLetterSink, etc.) + generic get(key)/get(key, default) escape hatch. Calendar (--calendarName) and per-source failure email (SourceFailureEmailConfig) are configured elsewhere, not here.

exception/DataSourceDownloadException.java  Thrown for a DATA_SOURCE_DOWNLOAD failure. Reason enum: FILE_NOT_FOUND, INVALID_INPUT, CONNECTIVITY_FAILURE, JOB_FAILURE, UNKNOWN. Carries datasourceName/subprocessName/periodId. Thrown from DataSourcePipelineFactory (config/graph-assembly and submission failures, synchronous in the driver JVM) and from DataSourceStatusChecker.checkSingle() (the optional, non-blocking STATUS_CHECK diagnostic only). A worker-side finalize failure (PostDownloadFinalizeTransform) never becomes this exception — main() has already returned by the time the worker runs (see beam-runner/Main.java).
exception/ReportProcessingException.java    Thrown for a REPORT_PROCESSING failure. Reason enum: CONFIG_NOT_FOUND, PREPROCESSING_FAILURE, DATASOURCE_UNAVAILABLE, STAGING_FAILURE, TRANSFORM_FAILURE, OUTPUT_FAILURE, VALIDATION_FAILURE, EMAIL_FAILURE, UNKNOWN. Carries reportName/reportSubprocess/periodId. Thrown from ReportPipelineFactory.execute(), which tracks which of its own phases was running and wraps with the matching Reason. Caught inside ReportFinalizeTransform's worker DoFn when the report step runs as part of PIPELINE.
exception/PipelineException.java            Thrown for a PIPELINE failure that isn't already a DataSourceDownloadException or ReportProcessingException. Reason enum: CONFIGURATION_ERROR, CONFIG_NOT_FOUND, ABORTED_REQUIRED_DATASOURCE, DATASOURCE_PHASE_FAILURE, REPORT_PHASE_FAILURE, UNKNOWN. CONFIGURATION_ERROR/CONFIG_NOT_FOUND are thrown synchronously by PipelineSequenceFactory.execute() (driver JVM, before submission). ABORTED_REQUIRED_DATASOURCE is thrown worker-side, from ReportFinalizeTransform's ReportRunDoFn — a one-shot check (no retry, no timeout) run only after Wait.on() confirms every batched datasource branch reached a terminal state.
```

There is no separate PIPELINE config model. `ProcessType.PIPELINE` reuses `ReportConfig.datasources[]`
(`model/report/ReportDatasourceRef.java`, already listed above under REPORT_PROCESSING models) directly —
see `runner/pipeline/PipelineSequenceFactory.java` in the beam-runner section below.

### beam-io — connectors and I/O adapters

```
source/SourceRouter.java              Stateless factory: route() (REPORT_PROCESSING) + routeFromConfig() (DATA_SOURCE_DOWNLOAD). Both have overloads with nullable Schema that pass a pre-fetched schema to BigQuerySourceTransform; schema fetched by caller in beam-runner. routeFromConfig() takes the source's resolved RunDates.runDate from the caller; FILE {periodId} comes from SourceConfig.periodId (already set to RunDates.periodId).
source/bq/BigQuerySourceTransform.java   BigQueryIO.read() (optional BQ job location, applied to the read and to the preview query) with two modes: typed (pre-fetched Schema → custom TableRow conversion: INT64/DOUBLE/BOOLEAN as native types, temporal and STRING as String) and generic fallback (null schema → expand() runs a SELECT * LIMIT 1 preview query in the driver JVM to learn real column names — needs only query-execution rights, not bigquery.tables.get — builds one nullable-STRING field per column, applied consistently to setRowSchema() and every Row; falls back further to Schemas.RAW_JSON blob if even the preview query fails). Does NOT use BigQueryUtils.toBeamRow() — that assumes Avro encoding and throws NumberFormatException on ISO temporal strings.
source/GcsSourceTransform.java        GCS glob → newline-delimited JSON rows.
source/PubSubSourceTransform.java     Pub/Sub subscription → streaming rows.
source/api/ApiSourceAdapter.java          Pure HTTP adapter: auth, PAGE_NUMBER/CURSOR/OFFSET pagination.
source/api/ApiSourceTransform.java        Beam wrapper for ApiSourceAdapter. @Setup/@Teardown for HttpClient.
source/file/FileSourceAdapter.java         CSV (Commons CSV) + Excel (Apache POI) from GCS bytes. Each data row is keyed by Excel-style
                                       column letters (A, B, ..., Z, AA, ...), never real header text. If the file has a header row,
                                       the real names go into a separate header-legend content object (letter→name), wrapped via
                                       FileHeaderLegend.wrapLegend() for transit, instead of being used as row keys; no legend when
                                       there's no header. Returns FileParseResult(rows, headerLegendJson).
                                       FileSourceConfig.firstRow skips leading rows before the header/first data row (1-based).
                                       Column width (letters generated, and row padding/truncation) is FileSourceConfig.lastColumn
                                       when set, else auto-detected as the widest row seen (header or data) — a data row wider than
                                       the header is never truncated for lacking a header name. columnIndexFromLetter() is the
                                       inverse of columnLetter(), used to resolve lastColumn. parseCsv/parseExcel share this
                                       width logic via resolveColumnCount() rather than each computing it separately.
                                       resolvePath() substitutes {date}/{dateCompact}/{periodId}/{fileDate} placeholders in
                                       prefix/suffix; {fileDate} (FileSourceConfig.fileDatePattern-formatted) is only replaced
                                       when that pattern is configured, otherwise left literal in the resolved path.
                                       readBncSheet(bytes, bncSheetIndex) → BncSheet(count, amount): the Excel BnC sheet (the sheet after the data sheet, A2 = count, B2 = amount; formulas evaluated; strict — blank cell, missing sheet/row or text like "1,234" throws FileSourceException).
source/file/FileBncSheetReader.java        Downloads a FILE source's workbook from GCS and reads its Balance & Control sheet (FileSourceAdapter.readBncSheet) — used by PostDownloadFinalizeTransform on a worker, since the read step has already finished. Path resolved exactly as the read did; EXCEL only.
source/file/FileSourceTransform.java       Beam wrapper for FileSourceAdapter. Emits one Row per data row, then one extra Row for the
                                       marker-wrapped header-legend JSON if present (same Schemas.RAW_JSON schema either way).

sink/SinkRouter.java                  Stateless factory: route(data, options).
sink/bq/BigQuerySinkTransform.java       Writes PCollection<Row> to BQ. Returns WriteResult.
sink/GcsSinkTransform.java            Writes PCollection<Row> as newline-delimited JSON.
sink/PubSubSinkTransform.java         Publishes each Row as JSON to Pub/Sub.
sink/DeadLetterSinkTransform.java     Writes FailedRecord objects to GCS DLQ path.
sink/bq/DataSourceRecordSinkTransform.java  Collects all source rows globally, paginates at 250 rows/page (bq_settings.storage_options.page_size), writes one DaRec row per page with row_da_json_tx = flat JSON array (BQ/API, headerless FILE) or {"Data":[...],"DataHeaders":[...]} (FILE source with a header). Streaming inserts. Returns PCollection<Long> = total source rows (held until all inserts commit) for PostDownloadFinalizeTransform Wait.on(). DaRec gains page_no INT64.
                                          PaginateAndBuildDoFn detects a FILE-source header-legend element (marker-wrapped via
                                          FileHeaderLegend.wrapLegend), unwraps it, excludes it from totalRows/page-size accounting,
                                          and appends a copy of it into EVERY page's DataHeaders array.

checkpoint/DataSourceCheckpointAdapter.java         Interface: createCheckpoint(), updateStatus(), isCompleted(), getLatest(), fetchLatestCompletedDaId(). perId is int.
checkpoint/BigQueryDataSourceCheckpointAdapter.java BQ DML impl. MAX(da_id)+1 sequence. MAX(vsn_no)+1 per (srce_nm, per_id). All timestamps DATETIME. Has String-tableRef constructor for in-worker use.
checkpoint/ReportCheckpointAdapter.java             Interface for all 4 REPORT_PROCESSING tables: RptRefer, RptDaMap, RptStageDa, RptOutput.
checkpoint/BigQueryReportCheckpointAdapter.java     BQ DML impl. stagedDataSubquery(List<Long> mapIds) reads several staged data source runs (one per source period inside a report period) as one alias; the single-id overload delegates to it. Reads table names from --rptReferTable/--rptDaMapTable/--rptStageDaTable/--rptOutputTable flags.
                                                     stageFromDaRec copies DaRec's pages into RptStageDa verbatim (one RptStageDa row per DaRec
                                                     page, batched like DaRec itself — not one row per source record). stagedDataSubquery()
                                                     un-nests those pages back into individual source-row JSON objects on read, via
                                                     FileHeaderLegend.dataArrayExpr() (handles both a plain array page and a FILE source's
                                                     {"Data":[...],"DataHeaders":[...]} page), aliasing the result back to stage_ds_json_tx —
                                                     so report SQL always sees one row per record, same as before batching, and any FILE-source
                                                     header legend — in the separate DataHeaders array — is never staged into a report's input data.

records/DataSourceRecordAdapter.java          Interface: countRecords(daId), sumField(daId, field), deleteRecords(daId), countAndSum(daId, destColumn) → Totals(count, amount) for BnC.
records/BigQueryDataSourceRecordAdapter.java  countAndSum(): COUNT(*) + exact NUMERIC SUM(SAFE_CAST(JSON_VALUE(...))) of a destination column (non-numeric → ignored = 0) for BnC; resolveColumnKey() matches the configured column case-insensitively against the stored row keys, or for a FILE page the header name then the letter. countRecords: CROSS JOIN UNNEST(FileHeaderLegend.dataArrayExpr(row_da_json_tx)) then COUNT(*) individual rows — the expression extracts just the row array whether a page is a flat array or a FILE source's {"Data":[...],"DataHeaders":[...]}, so the header legend (in the separate DataHeaders array) is never counted as a row. sumField: same UNNEST then SUM(CAST(JSON_VALUE(row_json, '$.field') AS FLOAT64)) — the legend is likewise never reached. deleteRecords: DELETE FROM DaRec WHERE da_id=@daId; best-effort (logs+swallows); used as-is for the --manualOverrun cleanup of an older, already-flushed run. For the data_transform_query replace (same-run, just-streamed rows), PostDownloadFinalizeTransform.replaceStoredRows() does NOT use this method — it runs DELETE+INSERT as a single atomic BigQuery multi-statement transaction (BEGIN TRANSACTION...COMMIT, with ROLLBACK on error) instead, since those rows can still be in BigQuery's streaming buffer (DML-ineligible despite being SELECT-visible) and two separate unverified statements could leave a partial delete (some pages gone, some not) or, worse, a successful delete followed by a failed insert with nothing to restore the originals.

email/EmailAttachment.java            Attachment model: InputStream + fileName + contentType. Used by ReportEmailAdapter (below) — a
                                       different type from model/email/EmailAttachment.java (EmailSendUtility's own attachment shape).
email/ReportEmailAdapter.java         Interface: send(subject, body, to, cc, List<EmailAttachment>). Used only by
                                       PostDownloadFinalizeTransform's DATA_SOURCE_DOWNLOAD failure email now — see
                                       EmailSendUtility below for ReportPipelineFactory's report-completion email.
email/EmailSendUtility.java           Interface: SetEmailParams(fromAddress, subject, toList, ccList, encryptedOrNot) → EmailParams;
                                       CreateEmailRequest(EmailParams, bodyHtml, List<model.EmailAttachment>); default methods
                                       FetchFileFromGcs(fileLocation) (exact gs:// object) and FetchFileFromGcsByPrefix(dir, expectedName, stem, ext) (lists the output directory, finds the file whose real name carries an extra prefix, via GcsFileMatcher) fetch a GCS object as an InputStream via the GCS client
                                       directly (beam-io can't depend on beam-utils' GcsUtils). No implementation ships in this
                                       repo — beam-runner's EmailSendUtilities.create() is the one place an implementation is declared and
                                       constructed (or accepted via ReportPipelineFactory's constructor); if none
                                       is available, report-completion email is skipped with a warning, not a failure.

bq/BigQueryJobService.java        BQ jobs (every query/extract job carries the label job_run_id = RequestContext, so a run's jobs can be listed in INFORMATION_SCHEMA.JOBS by label): runQueryToTable(), queryLastRow(sql, location) → ResultRow (names + values of the LAST row; BnC source query), queryStrings() (first column of a small result as text — used to list the JSON keys of staged data), exportToCsv(), exportToJson(), countRows() (live COUNT(*), not metadata-based), dropTableIfExists() (best-effort). No-arg constructor holds no FrameworkOptions, so also safe inside a Beam worker DoFn (PostDownloadFinalizeTransform uses it this way).

params/BigQueryParameterAdapter.java     Interface: fetchRequiredKeys(), fetchParameters(), fetchRequiredParameters().
params/BigQueryParameterAdapterImpl.java BQ client impl. Named query params (@key). Reads --paramBqProject/Dataset/StoreTable/RequiredTable.
                                         fetchRequiredParameters() = look up index → fetch values → validate all present.

config/BigQueryReportRepository.java       Queries parameter_store for report config nested JSON.
                                           fetchReportConfig() parses datasources/preprocessing/transforms/outputs/email,
                                           plus top-level output_bq_table and output_bq_input_alias.
config/BigQuerySourceConfigRepository.java Queries parameter_store for DATA_SOURCE_DOWNLOAD source configs. Reads the structured shape — `query_details` (BQ) / `file_details` (FILE), exactly one populated (the other must be empty, else the load fails), plus `bq_settings` and `bnc` — and still reads the legacy flat bq_*/file_* keys as a per-field fallback (the structured value wins). lookupParam() lets a schema_of_json that requires a legacy key (bq_query) find it in the structured config. flattenParams() keeps a native JSON array/object value (e.g. date_params) as JSON text instead of dropping it.
                                           fetchSourceConfigs(). Row → SourceConfig mapping. Also parses
                                           data_transform_query/data_transform_min_row_count/
                                           data_transform_max_row_count into DataTransformConfig.
                                           parseRunSchedule(JsonNode) (package-private, also used by BigQueryReportRepository
                                           for a report's "run_details") builds the RunScheduleConfig.
                                           toRunScheduleConfig() parses run_details_json (a single nested JSON object, unlike
                                           this file's other *_json keys which are arrays/flat maps) into RunScheduleConfig.
                                           toFileConfig() also parses file_date_pattern into FileSourceConfig.fileDatePattern.

util/JsonUtils.java                   Row → JSON with correct type handling. rowToRecordJson(row) is what DaRec stores: a single-field raw_json row (FILE/API/Pub-Sub/GCS/untyped BQ) is stored as its raw_json content (the record itself), never re-wrapped as {"raw_json":"..."}; other rows field by field. Unwrapped only when the content is one complete JSON object (else the escaped wrapped form, so a GCS blank/non-JSON line can never corrupt a page). 6 tests in JsonUtilsTest.
config/ReportValidationParser.java    Package-private strict parser for a report's `validations`, `email_rules` (`when` string shortcuts or one-key objects: pass/fail/any_fail/all_pass/any_pass/all_fail/and/or/not) and `email_templates`. Any malformed entry throws IllegalArgumentException (config load fails). 14 tests in ReportValidationParserTest.
util/GcsFileMatcher.java              Pure name matching for report output lookup: pick(candidates, expectedName, stem, extension) → exact name, else newest file containing the stem and ending in the extension; null if none. 3 tests in GcsFileMatcherTest.
util/FileHeaderLegend.java            Helpers for the FILE-source column-letter storage convention: wrapLegend()/isMarkerWrapped()/
                                       unwrapLegend() thread a header-legend content object through the same PCollection<Row> as
                                       data rows; buildPage() builds a FILE-with-header DaRec page as {"Data":[...],"DataHeaders":[...]};
                                       dataArrayExpr() is the one SQL expression every DaRec reader uses to extract just the row array,
                                       whether a page is that shape or a plain array.
```

### beam-utils — stateless helpers, no pipeline graph code

```
bq/BigQuerySchemaUtils.java fetchBeamSchema(). Call in driver JVM only. Type mapping: INTEGER/INT64→INT64, FLOAT/FLOAT64→DOUBLE, BOOLEAN/BOOL→BOOLEAN, BYTES→BYTES, TIMESTAMP/DATE/DATETIME/TIME→STRING (ISO strings preserved as-is from TableRow JSON encoding).
                             toBeamSchema(List<SourceSchemaField>) builds a Schema from an operator-declared bq_schema_json list — no BQ call, no tables.get permission needed. Throws IllegalArgumentException on an unrecognised bqType (fail loudly on a config typo, unlike fetchBeamSchema()'s permissive STRING default for unmapped BQ-reported types).
gcp/GcsUtils.java           pathHasFiles(), listFiles(), writeTextFile(), readTextFile(), readBytes(), deletePrefix().
gcp/SecretManagerUtils.java fetchSecret(secretId). Never log result. Never store in options value.
validation/RowValidationUtils.java requireFields(), matchesPattern(), inRange(), oneOf(). Thread-safe.
metrics/MetricsUtils.java   transformCounter(), pipelineDlqTotal(). Consistent naming for Dataflow UI.
date/CalendarUtils.java     STUBS — isBusinessDay(), nextBusinessDay(), applyOffset(). Must be implemented.
date/DateUtils.java         resolveRunDate() — the Business Date: --runDate, else today in --businessTimeZone (default UTC;
                             invalid zone → IllegalArgumentException); partitionedPath(), shardedTable(), toDisplayString().
date/RunDateCalculator.java Finance Automation scheduling rules — CONTRACT: DATE_SCHEDULING_RULES.md (read first; never change
                             behaviour away from it without the owner's approval; contradiction → ask). Port of BAU, quirks
                             preserved ("BAU PARITY" comments); guesses marked "OPEN QUESTION" = contract Part 3 assumptions.
                             evaluateDataSource()/evaluateReport(schedule, options) → ScheduleDecision {status, dates,
                             businessDate, freqRunDate, maxFreqRunDate, detail}:
                               NO schedule, or no calendar (calendarKey missing/unknown, no provider) → NOT_EVALUABLE: the item
                                 is not processed, no fallback to CLI dates (D5); also bad/unsupported frequency, unparseable
                                 WD/lag, POSITIVE DAILY lag (D4) → NOT_EVALUABLE (not processed + failure notification);
                               WHEN — ALL frequencies (D6): Business Date must be a business day (else NON_BUSINESS_DAY; DAILY: no catch-up);
                                 non-DAILY: freqRunDate <= Business Date <= maxFreqRunDate, inclusive (NOT_YET_ELIGIBLE /
                                 EXPIRED), compared on calendar dates, after the business-day gate; weekends/holidays never count in WD±n;
                               WHICH — DAILY: dayLag WD-n / CAL-n = n business / calendar days back (D4); non-DAILY: dayLag prefix WD-/CAL- → current
                                 period, anything else (blank, WD+5, ...) → previous period (numeric amount ignored);
                               WHAT — data source MONTHLY + dateType lastBusDayMonth → last business day, else calendar
                                 end; reports never apply dateType.
                             The period (RunDates incl. periodId) is calculated FIRST and stored on every decision, skipped
                             ones too (ScheduleDecision.dates); only some NOT_EVALUABLE decisions have dates == null. Callers
                             use the dates only when shouldRun().
                             --manualOverrun NEVER affects eligibility or dates (owner decision D1) — it only bypasses the
                             COMPLETED check and overwrites storage, in the callers. To force a re-run pass the eligible --runDate.
                             --periodId is optional for scheduled items (calculated, a CLI value is ignored with a warning);
                             period id encodings: DAILY yyyyMMdd, MONTHLY yyyyMM, QUARTERLY yyyyMMddqq (first date of the
                             quarter + 2-digit quarter, Q1 2026 → 2026010101; quarterPeriodId()), ANNUALLY yyyy.
                             Run days: WD+n n-th business day of the window month, WD-n n-th-last, WD+0 last calendar
                             day of the previous month; window month = Business Date's month (MONTHLY), first month of
                             its quarter (QUARTERLY, assumption), January (ANNUALLY, assumption).
                             lookbackPeriodIds(dataSource, report, reportDates, from, to, calendar) → the period ids a report's lookback must
                             find COMPLETED (contract Part 3 #9, #11): stepped in the data source's own frequency; offset 0 = the report's period (same
                             frequency) or the LAST data source period inside the report period (finer source, D7).
                             sourcePeriodIdsWithin(dataSource, report, reportDates, calendar) → the data source periods a report needs (owner
                             decision D7): same frequency → the report's own period; FINER data source (daily source, monthly report) →
                             every data source period inside the report period (DAILY: business days, per contract Part 3 #10); COARSER →
                             IllegalArgumentException (not supported).
                             Pure evaluate(schedule, businessDate, itemType, calendarProvider) overload is what
                             RunDateCalculatorTest (65 tests) exercises. All call sites run in the driver JVM:
                             DataSourcePipelineFactory (per source), ReportPipelineFactory.execute(options),
                             PipelineSequenceFactory (report half, carried to the worker).
validation/ReportValidationEvaluator.java Pure rules of a report's post-validation step: evaluate(validation, actual, expected values) → ValidationOutcome(PASS|FAIL|ERROR) with exact BigDecimal comparison, tolerance (abs, or pct of expected) and text fallback for =/!=; selectRule() (first matching email rule); emailTokens(results, html) / applyTokens() (incl. {validation.table}: Process Key | Message | Check Status). ValidationOutcome.fatal()/anyFatal(): what fails the report (ERROR, or FAIL not warn-only); anyFailed() (WARN included) drives the email. ERROR is never a pass. 18 tests in ReportValidationEvaluatorTest.
validation/BncEvaluator.java Pure Balance & Control comparison rules (BNC_RULES.md Part 1 C/F/K): count = fmt0 (0 decimals, HALF_EVEN) compared as text; amount PASS iff abs(src−dst) ≤ V + 0.001 (query sources) or ≤ V (Excel), in BigDecimal so boundaries are exact; Excel count 0 → FAIL; SQL status PASS iff upper(bncstatus) contains SUCCESS; COUNT_ONLY ignores the amount; error() is a FAIL (no ERROR status), skipped() a SKIP. Results carry the legacy sentence ("Status: Matched, Source Count: …"). 20 tests in BncEvaluatorTest.
query/JsonRowFlattener.java Pure SQL builder that turns a report's staged data (one JSON object per row in stage_ds_json_tx) into an ordinary table: keysQuery() lists the distinct top-level keys (first-seen order, JSON_KEYS depth 1), selectSql() makes one STRING column per key (JSON_VALUE, nested values as JSON text via JSON_QUERY, JSON null → NULL). Column names sanitised to [A-Za-z0-9_] and made unique case-insensitively. Used by ReportPipelineFactory.flattenStaged() so a CSV/JSON output (or output_bq_table) that reads a data source alias directly has the keys as header and the values in the columns. FILE sources are keyed A, B, … so their header is the letter.
date/BusinessCalendar.java  @FunctionalInterface isBusinessDay(LocalDate) — one calendar (weekends + holidays). All WD
                             arithmetic is built on this single answer, in RunDateCalculator.
date/BusinessCalendarProvider.java forKey(calendarKey) → BusinessCalendar. Callers construct BigQueryBusinessCalendarProvider(options)
                             directly (variable may be typed as this interface); no ServiceLoader. If the calendar can't be loaded the item is NOT_EVALUABLE
                             (not processed + reported) — a calendar must exist (D5).
date/BigQueryBusinessCalendarProvider.java Default provider. Reads the parameter table (--paramBqProject/--paramBqDataset/
                             --paramStoreTable) row parameter_group_name='FINACOE_Calendars', parameter_name=calendarKey, and
                             parses parameters_val_json = [{"Calendar":{"holiday":"yyyyMMdd,yyyyMMdd","weekend":"saturday,sunday"}}]
                             into a BusinessCalendar (business day = not a weekend day and not a holiday). "weekend" is required
                             (never assumed); a bad date/weekday name fails the whole calendar. One query per calendarKey per run,
                             cached. No row / duplicate rows / bad data → throws → NOT_EVALUABLE. Driver JVM only.
query/QueryParameterResolver.java resolve(template, paramMappings, options[, RunDates[, dateParams, scope]]). Two-pass: standard tokens then the configured date_params (longest token first, only those whose apply_to matches `scope`), then custom tokens.
                             Standard tokens come from the RunDates passed in (the source's/report's own); the 3-arg
                             overload uses RunDateCalculator.fromOptions(options).
                             Custom tokens merge paramMappings (a step's query_params_json) with
                             options.getCustomParamsJson() (--customParamsJson CLI flag) — the CLI value
                             wins on a key collision. Malformed/non-object --customParamsJson throws.
                             resolveStandardTokens() also resolves %periodStart%/%periodEnd%/%periodId%/%runDate% —
                             percent-delimited equivalents of the same four {token} values, for queries where curly
                             braces collide with something else; a fixed built-in set, no query_params_json entry needed.

```

### beam-transforms — pluggable transform implementations

```
FilterNullsTransform.java           Token: filter-nulls. Drops null rows → DLQ. Counter metric.
MaskPiiTransform.java               Token: mask-pii. SHA-256 hashes --piiFields list.
EnrichFromExternalApiTransform.java Token: enrich-from-api. SAMPLE — shows @Setup/@Teardown pattern.

source/GroupByTransform.java        MapElements → GroupByKey → AggregateDoFn. SUM/COUNT/AVG/MIN/MAX.
source/SortByTransform.java         Per-bundle sort (@StartBundle/@FinishBundle). NOT global. Logs warning.
source/LookupEnrichTransform.java   Left-join via PCollectionView<Map<String,String>> (key → JSON blob).

side/SideEffectEmailTransform.java  Sends SMTP email per Row. No attachments. Best-effort (logs on fail).

```

### beam-runner — entry point and pipeline factories

```
Main.java                       Parses CLI → routes by processType + reportName. main() wraps the whole dispatch in one catch: calls FailureNotifier.notify(options, e) then rethrows unchanged, so the process still exits non-zero — but this only covers synchronous driver-JVM failures (config/assembly/submit). runDataSourceDownload() and runPipelineSequence() submit the pipeline (pipeline.run()) and return immediately — never calls waitUntilFinish() or any poll loop. This is required by the Dataflow Flex Template launch contract this deployment uses: the launcher process (main()) must build the pipeline, submit it, and exit promptly, since the launch operation is considered complete once the launcher exits, not once the job finishes — any blocking call here breaks the launch itself and was traced to a real incident (Airflow timing out at the graph level while the Dataflow job was still, or already, running). Everything that used to block here — waiting for a datasource, running the report, sending completion/failure email — now happens worker-side (PostDownloadFinalizeTransform, ReportFinalizeTransform), gated by Wait.on() instead of a poll loop. runStatusCheck() (STATUS_CHECK) is still only an optional, non-blocking diagnostic — STATUS_PENDING_EXIT_CODE (75) lets a caller of that mode alone tell "still in progress" apart from ready (0) or a terminal failure (JVM-default non-zero, already routed through FailureNotifier).
pipeline/PipelineFactory.java   Legacy REPORT_PROCESSING: source → transform chain → sink. fetchBqSchema() fetches typed Schema at driver-JVM time and passes it to SourceRouter.route(). Does not classify failures into the typed exception hierarchy — Main's FailureNotifier default template covers it. Unlike DATA_SOURCE_DOWNLOAD/PIPELINE, its non-streaming path still calls waitUntilFinish() — a known gap, left as-is because this legacy path has no DaRefer-equivalent checkpoint and is not launched via the Flex Template path this section otherwise describes; not exercised by the reportName-set flows.
datasource/DataSourceStatusChecker.java Non-blocking only. checkSingle()/checkPipeline(): one BQ read (or a handful) against DaRefer via BigQueryDataSourceCheckpointAdapter.getLatest() — checkSingle() for a single datasource, checkPipeline() for every datasource a report's ReportConfig.datasources[] declares, applying the required/optional gate (PipelineException(ABORTED_REQUIRED_DATASOURCE) for a failed required one). This pair is ProcessType.STATUS_CHECK's entire implementation — an optional diagnostic; nothing here blocks or sleeps. The previous awaitSingle()/awaitPipeline() poll-loop wrappers are gone — DATA_SOURCE_DOWNLOAD and PIPELINE no longer poll from the driver JVM at all (see Main.java and ReportFinalizeTransform.java).
notification/FailureNotifier.java notify(options, Throwable) — the single failure-notification entry point, called both from Main's driver-JVM catch block AND from inside ReportFinalizeTransform's worker DoFn (a PIPELINE report/datasource failure discovered only after main() has already returned never reaches Main's catch, so ReportFinalizeTransform calls this itself). Picks a subject/body template by exception type (DataSourceDownloadException/ReportProcessingException/PipelineException, plus a default for anything else), always logs it, and — only if --opsFailureEmail is set and an EmailSendUtility is discoverable via SPI — emails it. Every step inside is try/caught so a notification failure can never mask the original exception.
datasource/DataSourcePipelineFactory.java DATA_SOURCE_DOWNLOAD: per-source branches; logs each BQ source's fully resolved query — and its BnC source query — at INFO in the driver JVM (resolveQueryTokens, which also resolves bnc.source_query with the standard/date_params/custom tokens, scope `bnc_query`); passes bq_settings.storage_options.page_size to the sink and the token-resolved SourceConfig + run date to the finalize step; creates LOADING checkpoint per source in driver JVM, wires RecordSink → PostDownloadFinalizeTransform in graph. fetchBqSchema() calls BigQuerySchemaUtils (beam-utils) at driver-JVM time.
                                Finance Automation scheduling: assembleForConfigs() first calls
                                RunDateCalculator.evaluateDataSource() once per source. Only ELIGIBLE sources continue;
                                NOT_YET_ELIGIBLE/EXPIRED/NON_BUSINESS_DAY are logged and skipped (no DaRefer row, not a
                                failure, re-evaluated next run); NOT_EVALUABLE is skipped AND sent through
                                FailureNotifier as DataSourceDownloadException(INVALID_INPUT) — other sources carry on
                                (reportSkip()). Eligible sources are rebuilt with periodId = RunDates.periodId
                                (toBuilder()) — so the COMPLETED check, DaRefer checkpoint, finalize and FILE {periodId}
                                all use the calculated period — then RunDates.runDate goes to SourceRouter and the
                                RunDates to resolveQueryTokens(). assemble() returns the DataSourceAssembly (Main checks
                                isEmpty() and submits nothing when no source is eligible and pending).
                                fetchBqSchema() prefers BqFetchConfig.schema (operator-declared bq_schema_json) via
                                BigQuerySchemaUtils.toBeamSchema() over table-metadata fetch when present — a bad
                                declared type throws IllegalArgumentException uncaught, failing the run before any
                                data moves.
                                Under --manualOverrun, fetchLatestCompletedDaId() per source BEFORE createCheckpoint()
                                captures the superseded previous da_id, passed into PostDownloadFinalizeTransform.
                                createCheckpoint() is always a fresh INSERT — DaRefer only ever gains new rows.
                                assemble(options) (single --datasourceName) now delegates to the public
                                assembleForConfigs(options, List<SourceConfig>) — checkpoint filtering,
                                manualOverrun capture, LOADING checkpoint creation, per-source branch assembly —
                                so PipelineSequenceFactory can batch several explicitly-fetched SourceConfigs
                                (one per PIPELINE DATA_SOURCE step) into the same single Dataflow job.
                                assembleForConfigs() returns a DataSourceAssembly (pipeline + one finalize-signal
                                PCollection<Long> per source branch, from PostDownloadFinalizeTransform's output) —
                                not a bare Pipeline — so PipelineSequenceFactory can wire the report step onto the
                                SAME pipeline, gated on those signals via Wait.on(), before a single pipeline.run().
                                assemble() unwraps assembleForConfigs(...).pipeline for its own caller (Main), which
                                has no signals to wire anything onto.
                                Both assemble() and assembleForConfigs() classify their own failures into
                                DataSourceDownloadException (INVALID_INPUT for bad config, CONNECTIVITY_FAILURE
                                otherwise) — an already-typed exception from inside passes through unchanged.
                                validateRequiredParameters() throws DataSourceDownloadException(INVALID_INPUT)
                                directly.
datasource/DataSourceAssembly.java Public holder (used from runner.datasource and runner.pipeline): {pipeline, finalizeSignals (List<PCollection<?>>)} — the
                                result of DataSourcePipelineFactory.assembleForConfigs(). Exists purely so the
                                pipeline and its per-source finalize signals travel together to PipelineSequenceFactory,
                                which needs both to wire ReportFinalizeTransform.wire() onto the same pipeline before
                                submitting. isEmpty() (no source branch) → Main/PipelineSequenceFactory don't submit an
                                empty job — the normal outcome on most days once run windows apply.
datasource/PostDownloadFinalizeTransform.java Final worker-side step for each source branch: always-on row count equality check (storedRowCount vs pipelineRowCount), optional min/max bounds, optional Balance & Control (`bnc`, BNC_RULES.md — evaluateBnc(): SOURCE_QUERY / EXCEL_SHEET / COUNT_ONLY / SQL_STATUS against the rows as stored, BEFORE the transform; a failure or an unevaluable check is FAILED_BNC with the result text, never thrown; error_on_failure=false only suppresses the failure email),  optional data_transform_query (post-storage SQL transform; a WITH data AS (...) UNNEST(DaRec) CTE is always prepended before it runs, unconditionally — the operator's SQL just references `data` as a plain table; validates output row count before replacing stored rows; original rows untouched on failure), optional BnC sum rules (against transformed rows if applied), checkpoint update (COMPLETED/FAILED_BNC/FAILED_TRANSFORM/FAILED), manualOverrun cleanup (deletes the superseded previous da_id's DaRec rows, only on COMPLETED), failure email. Runs inside Beam worker. expand() returns PCollection<Long> (not PDone): FinalizeDoFn emits this source's da_id as a signal element in a finally block — success or failure alike — so PipelineSequenceFactory/ReportFinalizeTransform can gate a downstream report step on it via Wait.on() without polling DaRefer. Worker-side diagnostics need no log access: breadcrumb() runs a trivial SELECT 'finalize da_id=… stage=…' per stage (and on any error), visible in INFORMATION_SCHEMA.JOBS; updateStatusWithRetry() retries the DaRefer update 3x and catches Throwable (records FAILED; rethrows if the status can't be written, or for an Error).
notification/EmailSendUtilities.java create() is the single place the EmailSendUtility implementation is declared and constructed (returns null — email skipped with a warning — until an organization's implementation is plugged in). Used by ReportPipelineFactory and FailureNotifier. No ServiceLoader.
report/ReportPipelineFactory.java REPORT_PROCESSING (BQ-configured): driver-JVM BQ jobs + email.
                                Uses BigQueryReportRepository (not JDBC) for all config loading.
                                After transform chain, writes final result to per-report BQ table
                                (output_bq_table from config) if set; resolves source alias from
                                output_bq_input_alias → last transform alias → first datasource alias.
                                Report-completion email uses EmailSendUtility (io/email/), not
                                SmtpReportEmailAdapter: an EmailSendUtility is passed to the
                                3-arg constructor, or taken from EmailSendUtilities.create() in the
                                no-arg/2-arg constructors — this repo
                                ships no implementation, so it's null unless the deployment's
                                classpath provides one; sendEmail() logs a warning and skips
                                sending rather than failing the report when it's null.
                                execute(options) fetches ReportConfig from BigQueryReportRepository (driver-JVM only —
                                forbidden inside a DoFn, CLAUDE.md §12), then evaluates the report's OWN schedule via
                                RunDateCalculator.evaluateReport(): NOT_EVALUABLE → ReportProcessingException(UNKNOWN);
                                NOT_YET_ELIGIBLE/EXPIRED/NON_BUSINESS_DAY → return (no RptRefer row, exit 0);
                                ELIGIBLE and scheduled → isAlreadyCompleted() checks RptRefer for the calculated period
                                (skip unless --manualOverrun; a report without a schedule is NOT_EVALUABLE, not run); then
                                delegates to execute(options, config, dates).
                                Every date in the run comes from `dates`: RptRefer/DaRefer per_id (dates.periodId),
                                preprocessing/transform query tokens, ReportOutputSinkRouter GCS file names
                                ({reportName}_{periodId}_{yyyy-MM-dd}), and email {periodId}/{periodStart}/{periodEnd}/{runDate}.
                                execute(options, config, dates) — the overload ReportFinalizeTransform's worker DoFn calls,
                                passing in the ReportConfig it already carries as a Serializable DoFn field, so no
                                BigQueryReportRepository call ever happens on a worker — runs Phase 2 onward
                                (RptRefer LOADING, preprocessing, datasource availability, staging, transform chain,
                                output routing, email) unchanged either way, and throws ReportProcessingException
                                with the Reason matching whichever phase actually failed — tracked via a local
                                currentReason variable updated right before each phase runs, not a generic catch-all.
                                Post-report validations (optional, `validations` in the report config): after the RptOutput
                                rows and BEFORE staged data is cleared (a validation may read a data-source alias), runValidations()
                                runs each validation query (+ any `expected` query) via BigQueryJobService.queryLastRow — alias, standard,
                                date_params (scope = validation name) and custom tokens resolved — and ReportValidationEvaluator
                                compares; a validation that cannot run is ERROR (counts as failed), the others still run. An output with its own `query` is resolved (aliases, standard/date_params/custom tokens), run into a temp table, exported, and the temp table dropped (exportOutputs); an output with skip_if_empty and no rows is skipped. attachable() picks the written files an email attaches (true / false / its attach_outputs name list). Email subject/body also get the report's date_params (scope `email`, QueryParameterResolver.applyDateParams). selectEmail()
                                then picks the first matching `email_rules` template, else the default `email` block (none = no email);
                                the template's attach_outputs decides whether files are attached; validation tokens fill the subject/body.
                                After the email is sent, any fatal validation (ERROR, or a FAIL that is not severity WARN) throws ReportProcessingException(VALIDATION_FAILURE)
                                → RptRefer FAILED. Results go to the log and the email only (no table). Reruns redo everything.
datasource/SourceTransformChainAssembler.java Assembles LOOKUP/GROUP_BY/SORT_BY per source; loads lookup views.
notification/SmtpReportEmailAdapter.java SMTP impl of ReportEmailAdapter. MimeMultipart for attachments.
report/ReportFinalizeTransform.java Wires the REPORT_PROCESSING step of a PIPELINE run onto the SAME batched pipeline
                                as its datasource branches — a worker-side step, not a driver-JVM call. wire(pipeline,
                                finalizeSignals, config, options) adds Create.of(1) → Wait.on(finalizeSignals) →
                                ParDo(ReportRunDoFn) to the pipeline; Wait.on() (org.apache.beam.sdk.transforms.Wait)
                                is a Beam data-dependency barrier — the report step runs only once every element of
                                finalizeSignals (one PCollection<Long> per datasource branch, from
                                PostDownloadFinalizeTransform) has been produced, success or failure alike. No sleep,
                                no timeout, no DaRefer re-read — a direct Beam completion signal.
                                ReportRunDoFn (named static inner class, fields: ReportConfig, RunDates — the report's
                                dates resolved in the driver JVM; verifyRequiredDatasources() uses RunDates.periodId) reconstructs
                                FrameworkOptions on the worker via the PipelineOptions parameter Beam injects into
                                @ProcessElement (pipelineOptions.as(FrameworkOptions.class)) — avoiding both
                                FrameworkOptions-as-DoFn-field (not Serializable) and re-parsing raw CLI args.
                                verifyRequiredDatasources() is a one-shot check (no retry, no timeout — Wait.on()
                                already guarantees every branch reached a terminal state) that every required
                                datasource's terminal DaRefer status was actually COMPLETED; throws
                                PipelineException(ABORTED_REQUIRED_DATASOURCE) otherwise. Then calls
                                ReportPipelineFactory.execute(options, config, dates) — running the report and its own
                                completion email. Any exception (verification or the report itself) is caught here,
                                passed to FailureNotifier.notify(options, e), and NOT rethrown — this is the pipeline's
                                last step; rethrowing would only trigger Beam bundle retries with no benefit, and
                                ReportPipelineFactory/PostDownloadFinalizeTransform have already written their own
                                terminal checkpoint status before any exception reaches here.
pipeline/PipelineSequenceFactory.java PIPELINE: takes the SAME --reportName/--reportSubprocess as REPORT_PROCESSING — no
                                separate pipeline config. BigQueryReportRepository.fetchReportConfig() → the report's
                                own datasources[] (List<ReportDatasourceRef>) IS the pipeline: it already declares
                                which datasources feed the report and each one's is_required flag, so nothing
                                redeclares that as a second, separately-maintained sequence.
                                Every declared datasource's SourceConfig fetched by name (BigQuerySourceConfigRepository),
                                then all of them batched into ONE Dataflow job via
                                DataSourcePipelineFactory.assembleForConfigs() (skips any already COMPLETED, same
                                as standalone DATA_SOURCE_DOWNLOAD) — never one job per datasource.
                                execute() then wires the report step onto that SAME pipeline via
                                ReportFinalizeTransform.wire(assembly.pipeline, assembly.finalizeSignals, reportConfig,
                                reportDates, options) — gated on Wait.on(), not a poll loop — and submits ONCE
                                (assembly.pipeline.run()). execute() returns immediately after that; it never blocks.
                                options.reportName/reportSubprocess are never touched.
                                decideReportRun(): evaluates the report's OWN schedule + RptRefer COMPLETED status in the
                                driver JVM at submission (BAU: reports and data sources are scheduled independently).
                                Report not eligible / already COMPLETED / NOT_EVALUABLE (the last also via
                                FailureNotifier as PipelineException(CONFIGURATION_ERROR)) → no report step is wired,
                                but the data sources are still evaluated and loaded; nothing eligible at all → no job
                                submitted. Eligible → its RunDates go to wire(), so the worker uses submission-time
                                dates, never "today" at whenever it runs. warnOnPeriodMismatch() logs a
                                WARN for any datasource whose own resolved periodId differs from the report's (the
                                report looks datasources up by its own periodId, so it could never find that run).
                                Composes the existing DataSourcePipelineFactory and ReportPipelineFactory rather than
                                reimplementing either.
                                execute() wraps its own assembly/submit body: a DataSourceDownloadException raised
                                while fetching source configs or assembling propagates unchanged (already the right
                                type); anything else — including PIPELINE's own fetchReportConfig() lookup, wrapped
                                separately as PipelineException(CONFIG_NOT_FOUND) — becomes PipelineException(UNKNOWN).
                                validateRequiredParameters() throws PipelineException(CONFIGURATION_ERROR) directly.
                                A failure discovered only on the worker (ABORTED_REQUIRED_DATASOURCE, or a
                                ReportProcessingException from the report itself) never reaches this method at all —
                                see ReportFinalizeTransform.java.
                                --manualOverrun applies uniformly across the whole sequence with no PIPELINE-specific
                                code: the same options instance is passed straight into assembleForConfigs(), and the
                                worker reconstructs an equivalent view of it via PipelineOptions injection before
                                calling ReportPipelineFactory.execute() — every declared datasource gets the same
                                bypass-COMPLETED-guard-and-supersede treatment DataSourcePipelineFactory already
                                gives it standalone. The report step is the same: a SCHEDULED report already COMPLETED for
                                its calculated period is skipped (ReportPipelineFactory.isAlreadyCompleted()) unless
                                --manualOverrun (every report must have a schedule, D5). --manualOverrun never changes
                                eligibility or dates (contract D1).

example/ExampleWorkflow.java    Self-contained end-to-end example. Shows: BigQueryParameterAdapter
                                → fetchRequiredParameters → resolve tokens → BigQueryJobService
                                → exportToCsv → GCS. See EXAMPLE.md for BQ setup + run command.
```

---

## 5. Architecture rules — non-negotiable

### Package-group dependency direction (convention — NOT compiler-enforced)

Since the single-pom restructuring the layers are packages of one module, so nothing in the build stops
`io` importing `utils`. Treat the rule as binding anyway and check imports in review.

```
beam-runner → beam-core, beam-io, beam-utils, beam-transforms
beam-transforms → beam-core, beam-utils
beam-io → beam-core   (NOT beam-utils, NOT beam-transforms)
beam-utils → beam-core
beam-core → (nothing internal)
```

**Violations**: if `beam-io` imports from `beam-utils`, it breaks this rule. The compiler will
not catch it — but it creates a circular risk and violates the isolation contract.
`SmtpReportEmailAdapter` is in `beam-runner` (not `beam-io`) precisely because it needs
`SecretManagerUtils` from `beam-utils` and `angus-mail` from `beam-transforms`. Contrast
`EmailSendUtility.FetchFileFromGcs()` in `beam-io`, whose default method only needs the GCS
client `beam-io` already depends on directly (no `beam-utils`/`beam-transforms` needed) — that's
the difference that decides where each one is allowed to live.

### Wire type

All Beam transforms communicate via `PCollection<Row>` with a declared `Schema`.
Call `.setRowSchema()` on every output. Do not use raw bytes, Strings, or Avro.

### Output contract (BeamTransform)

Every `BeamTransform.toComposite()` returns `PTransform<PCollection<Row>, PCollectionTuple>`.
The tuple MUST include both:
- `BeamTransform.SUCCESS_TAG` — `TupleTag<Row>`
- `BeamTransform.DEAD_LETTER_TAG` — `TupleTag<FailedRecord>`

### Per-source independence (DATA_SOURCE_DOWNLOAD)

Sources are **never merged**. Each `SourceConfig` is an independent Beam DAG branch.
`Flatten.pCollections()` across different sources is **forbidden**.

---

## 6. Serialization rules

| Rule | Correct | Wrong |
|---|---|---|
| DoFn class type | Named `static final` inner class | Anonymous class or lambda |
| DoFn field types | All `Serializable` (String, int, List, Map) | Non-serializable (HttpClient, Connection) |
| Non-serializable resources | `transient` field, create in `@Setup`, close in `@Teardown` | Non-transient field |
| TupleTag instances | `static final` on the DoFn class | Created inside `@ProcessElement` |
| Function interfaces | `SerializableFunction<A,B>` (Beam) | `java.util.function.Function<A,B>` |
| Models in `PCollection` | `@DefaultCoder(SerializableCoder.class)` on the class | No coder annotation |

---

## 7. How to make each type of change

### Add a new data source type (DATA_SOURCE_DOWNLOAD)

1. Insert a row in `source_config` with `source_type = MY_TYPE`
2. Add `MY_TYPE` to `SourceType` enum in `beam-core`
3. Create `MySourceAdapter` (pure Java, no Beam) in `beam-io/source/`
4. Create `MySourceTransform` (thin Beam wrapper) in `beam-io/source/`
5. Add a case to `SourceRouter.routeFromConfig()` switch
6. Add required config fields to `SourceConfig` model and `BigQuerySourceConfigRepository.rowToSourceConfig()`
7. Update `docs/modules/beam-io.md` and root `README.md`

### Add a new per-source transform type

1. Create the transform class in `beam-transforms/source/` extending `PTransform<PCollection<Row>, PCollection<Row>>`
2. Add the type constant to `SourceTransformConfig` (e.g., `public static final String MY_TYPE = "MY_TYPE"`)
3. Add a case to `SourceTransformChainAssembler.assemble()` switch
4. Add config fields to `SourceTransformConfig` and its JSON parsing in `BigQuerySourceConfigRepository.toSourceTransforms()`
5. Update `docs/modules/beam-transforms.md`

### Add a new report transformation step type

The report transformation chain uses raw BQ SQL — no new Java code needed.
Add a new object to the `transforms` array in the `parameter_store` `parameters_val_json` for
the report, with `query_template` referencing any alias in the registry. Custom tokens go in
`query_params_json`.

### Add a new BeamTransform

1. Create class implementing `BeamTransform` in `beam-transforms/`
2. Use named `static final` inner classes for composite and DoFn
3. Output to both `SUCCESS_TAG` and `DEAD_LETTER_TAG`
4. Add `new MyTransform()` to the `TransformRegistry.of(...)` list in `PipelineFactory` (no ServiceLoader / META-INF/services)
5. Update `docs/modules/beam-transforms.md`

### Add a new CLI flag

1. Add getter + setter in `FrameworkOptions.java` with `@Description`
2. Add `@Default.*` if it has a sensible default; `@Validation.Required` if mandatory
3. Update `docs/modules/beam-core.md` and root `README.md`

### Add a new report type

1. Insert one row in `parameter_store` with `parameter_name=reportName`, `parameter_data_source=reportSubprocess`,
   `parameter_group_name=parentId`, and the full nested JSON config in `parameters_val_json`
   (keys: `override_key`, `datasources`, `preprocessing`, `transforms`, `outputs`, `email`)
2. No Java code changes needed unless a new preprocessing step type is required
3. For new preprocessing types, add a `case` in `ReportPipelineFactory.runPreprocessing()`

---

## 8. DATA_SOURCE_DOWNLOAD — execution path

**Flex Template / DirectRunner — submit and return, nothing blocks in `main()`:**
```
Main.runDataSourceDownload(options)
│
├─ DataSourcePipelineFactory.assemble(options)   [driver JVM]
│   ├─ BigQuerySourceConfigRepository.fetchSourceConfigs()    load SourceConfig from BQ; throws if row missing
│   ├─ RunDateCalculator.evaluateDataSource(schedule, options) per source (Finance Automation rules):
│   │   ├─ no schedule / no calendar / bad config / positive DAILY lag
│   │   │                                      → NOT_EVALUABLE: not processed + FailureNotifier (D4, D5);
│   │   │                                        other sources continue
│   │   ├─ weekend/holiday (ANY frequency, D6) → skip (NON_BUSINESS_DAY; non-DAILY runs on the next business day in its window)
│   │   ├─ before freqRunDay date              → skip (NOT_YET_ELIGIBLE; recheck next run)
│   │   ├─ after maxFreqRunDay date            → skip (EXPIRED) — --manualOverrun does NOT change any of this
│   │   │                                            (contract D1); it only bypasses the COMPLETED check below
│   │   └─ ELIGIBLE → RunDates (Business Date + Reporting Period); SourceConfig.periodId := periodId
│   │      (--periodId not required: calculated from the Business Date; the period is also stored on skipped decisions)
│   ├─ nothing eligible and pending → Main submits NO job
│   ├─ BigQueryDataSourceCheckpointAdapter.isCompleted()      skip COMPLETED sources (bypassed under
│   │                                                          --manualOverrun)
│   ├─ Under --manualOverrun only: fetchLatestCompletedDaId() per source, BEFORE createCheckpoint()
│   │   → captured as previousDaId for PostDownloadFinalizeTransform's later cleanup
│   ├─ BigQueryDataSourceCheckpointAdapter.createCheckpoint() → da_id per source (LOADING row)
│   │   Always a fresh INSERT — DaRefer only ever gains new rows, never overwritten
│   │
│   └─ for each SourceConfig (graph assembly — no data moves yet):
│       ├─ DataSourcePipelineFactory.resolveQueryTokens()     BQ only: inject {periodStart} etc. from RunDates
│       │                                                      (also resolves bnc.source_query, scope `bnc_query`)
│       ├─ DataSourcePipelineFactory.fetchBqSchema()          BQ sources, in order:
│       │   ├─ 1. BqFetchConfig.schema (operator-declared bq_schema_json) →
│       │   │      BigQuerySchemaUtils.toBeamSchema() — no BQ call, throws on a bad type name
│       │   ├─ 2. else BigQuerySchemaUtils.fetchBeamSchema() (table metadata)
│       │   └─ 3. else null → BigQuerySourceTransform.expand() resolves real column names
│       │          itself via a SELECT * LIMIT 1 preview query (no tables.get)
│       ├─ SourceRouter.routeFromConfig(runDate, schema)      API / FILE / BQ → PCollection<Row>
│       ├─ SourceTransformChainAssembler.assemble()           LOOKUP → GROUP_BY → SORT_BY chain
│       ├─ DataSourceRecordSinkTransform(da_id)               rows → paginated JSON arrays → DaRec
│       │   ├─ GroupByKey collects all rows, paginate at 250 rows/page, 1 DaRec row per page
│       │   └─ returns PCollection<Long> = total source rows (after all streaming inserts commit)
│       └─ PostDownloadFinalizeTransform(da_id)               [wired here; runs in Beam worker;
│                                                                emits a Long signal element either
│                                                                way — success or failure — for a
│                                                                downstream Wait.on(), unused by a
│                                                                standalone run but required when
│                                                                this same factory is batched by
│                                                                PipelineSequenceFactory (§9/§17)]
│
└─ pipeline.run()                                submit to Dataflow (or DirectRunner);
                                                  Main.runDataSourceDownload() returns IMMEDIATELY
                                                  after this — no poll loop, no
                                                  PipelineResult.waitUntilFinish(). This deployment
                                                  launches via a Dataflow Flex Template, whose launch
                                                  contract requires main() to submit and exit
                                                  promptly (the launch is complete once the launcher
                                                  process exits, not once the job finishes) — any
                                                  blocking call here breaks the launch itself and was
                                                  traced to a real incident (Airflow timing out at
                                                  the graph level while the Dataflow job was still,
                                                  or already, running).

   (PostDownloadFinalizeTransform runs in a worker as each source branch's last step, entirely on
    its own — nothing in the driver JVM is watching or waiting for it anymore for a standalone run):
       ├─ BigQueryDataSourceRecordAdapter.countRecords(daId)  → storedRowCount (UNNEST + COUNT(*), excludes any FILE header-legend row)
       ├─ row_count_mismatch check: storedRowCount == pipelineRowCount (always-on, no config needed)
       ├─ min/max row count bounds check (optional; from min_row_count / max_row_count config)
       ├─ bnc — Balance & Control (optional; BNC_RULES.md), against the rows as stored (BEFORE the transform):
       │   ├─ SOURCE_QUERY: run source_query (col 1 = count, col 2 = amount, last row) vs COUNT(*) / SUM(dest_column) of DaRec
       │   ├─ EXCEL_SHEET:  A2 / B2 of the sheet after the data sheet vs the same DaRec totals (no 0.001 offset)
       │   ├─ COUNT_ONLY:   rows the pipeline read vs rows stored   ·   SQL_STATUS: bncstatus contains SUCCESS
       │   └─ a mismatch or an unevaluable check → failure text → FAILED_BNC; never thrown (error_on_failure only
       │      decides whether the failure email is sent); the transform below is then skipped
       ├─ data_transform_query (optional; only if the checks above passed):
       │   ├─ a `WITH data AS (...)` CTE — CROSS JOIN UNNEST(JSON_EXTRACT_ARRAY(row_da_json_tx)),
       │   │   reunifying every paginated DaRec page for this da_id into one flat rowset of JSON
       │   │   row strings — is always prepended before the query runs; never opt-in, so the
       │   │   operator's SQL just references `data` as a plain table, then
       │   │   BigQueryJobService.runQueryToTable() runs the combined query
       │   ├─ BigQueryJobService.countRows() validates the output against data_transform_min/max_row_count
       │   └─ only if valid: replaceStoredRows() runs DELETE + INSERT (re-paginated at 250 rows/page)
       │       as ONE atomic BigQuery multi-statement transaction (BEGIN TRANSACTION...COMMIT, with
       │       ROLLBACK on error) — never as two separate jobs. Retried as a whole with backoff
       │       (~30s total) since this run's own rows were just streamed in and can still be in
       │       BigQuery's streaming buffer (DML-ineligible even though already SELECT-visible); a
       │       failed attempt is guaranteed to have changed nothing, so retrying is always safe.
       │       (query failure or bounds failure or exhausted retries → original stored rows
       │       completely untouched — the delete and insert can never partially apply)
       ├─ BigQueryDataSourceRecordAdapter.sumField(daId, field) per BnC rule (optional; skipped if bnc_rules_json
       │   absent; runs against transformed rows if data_transform_query applied)
       ├─ BigQueryDataSourceCheckpointAdapter.updateStatus(daId, COMPLETED/FAILED_BNC/FAILED_TRANSFORM/FAILED, bncJson)
       │   (bncJson = bal_and_cntl_smry_tx: counts, `bnc` block and a legacy-format `text` sentence)
       ├─ Only on COMPLETED, only if previousDaId was captured: recordAdapter.deleteRecords(previousDaId)
       │   — manualOverrun cleanup; DaRefer itself is never touched, only the superseded DaRec rows
       └─ SmtpReportEmailAdapter.send() if SourceFailureEmailConfig.isPresent()
```

**Optional diagnostic (STATUS_CHECK):** since nothing in the driver JVM waits for a
`DATA_SOURCE_DOWNLOAD`/`PIPELINE` run anymore, `--processType=STATUS_CHECK
--datasourceName=... --subprocessName=... --periodId=...` is the only way to check readiness from
outside the pipeline itself — a one-shot, non-blocking DB read (an ops dashboard, a manual look):

```
Main.runStatusCheck(options)
└─ DataSourceStatusChecker.checkSingle(options)
    └─ BigQueryDataSourceCheckpointAdapter.getLatest(datasourceName, periodId)   [one BQ read]
        ├─ absent, or sta_cd=LOADING  → Outcome.PENDING  → exit STATUS_PENDING_EXIT_CODE (75)
        │                                 (not an error, no notification)
        ├─ sta_cd=COMPLETED           → Outcome.READY    → exit 0
        └─ sta_cd=FAILED/FAILED_BNC/FAILED_TRANSFORM
                                       → throw DataSourceDownloadException(JOB_FAILURE, ...)
                                         → Main's catch → FailureNotifier.notify() → ops email
                                           (--opsFailureEmail, via EmailSendUtility) → rethrown,
                                           process exits non-zero
```

---

## 9. REPORT_PROCESSING — execution path (DB-configured mode)

Triggered when `--reportName` is set. Runs entirely in driver JVM — **no Beam pipeline**.

```
Main.runReportProcessing(options)
│
└─ ReportPipelineFactory.execute(options)
    ├─ BigQueryReportRepository.fetchReportConfig()    SELECT parameters_val_json FROM parameter_store
    │                                                  WHERE parameter_group_name=parentId
    │                                                    AND parameter_data_source=reportSubprocess
    │                                                    AND parameter_name=reportName
    │                                                  → parse nested JSON → ReportConfig (periodId: int)
    ├─ RunDateCalculator.evaluateReport(config.runScheduleConfig, options)   (the report's OWN schedule)
    │   ├─ NOT_EVALUABLE → ReportProcessingException(UNKNOWN)
    │   ├─ NOT_YET_ELIGIBLE / EXPIRED / NON_BUSINESS_DAY → return, no RptRefer row
    │   └─ ELIGIBLE → RunDates (calculateLastPeriod(): frequency + dayLag, calendar period end);
    │       every phase below reads periodId/periodStart/periodEnd/runDate from this, not from the CLI
    ├─ scheduled report: RptRefer isCompleted(reportName, periodId) → return (unless --manualOverrun)
    ├─ execute(options, config, dates)
    ├─ BigQueryReportCheckpointAdapter.createCheckpoint(reportName, dates.periodId, reportName)
    │   → rpt_id (LOADING row in RptRefer)
    │
    ├─ Phase 1: Preprocessing (optional)
    │   └─ for each ReportPreprocessingStep (by step_order):
    │       └─ BigQueryJobService.runQueryToTable(resolvedSQL, outputTable)
    │
    ├─ Phase 2: Datasource availability check
    │   (lookback: for a datasource with lookback_from/lookback_to, EVERY period id in the range must be COMPLETED;
    │    ids resolved in the driver JVM by resolveDataPlan() → ReportDataPlan: RunDateCalculator.lookbackPeriodIds() for a lookback,
    │    sourcePeriodIdsWithin() for a data source finer than the report — EVERY data source period inside the report period
    │    must be COMPLETED (owner decision D7); a coarser data source fails the report)
    │   └─ for each required ReportDatasourceRef:
    │       └─ BigQueryDataSourceCheckpointAdapter.isCompleted(srceNm, perId) → must be true
    │
    ├─ Phase 3: Build alias registry (stage datasource rows)
    │   └─ for each ReportDatasourceRef:
    │       ├─ per data source period the plan reads (just the report's period; every period inside it for a finer data source):
    │       ├─ BigQueryDataSourceCheckpointAdapter.fetchLatestCompletedDaId(srceNm, perId) → da_id
    │       ├─ BigQueryReportCheckpointAdapter.addDaMapping(rptId, daId)   → map_id (RptDaMap row)
    │       ├─ BigQueryReportCheckpointAdapter.stageFromDaRec(mapId, daId) → copies DaRec's pages into RptStageDa verbatim (one RptStageDa row per page, not per record — batched like DaRec)
    │       └─ aliasRegistry[alias] = stagedDataSubquery(mapId)           → (SELECT row_json AS stage_ds_json_tx FROM RptStageDa CROSS JOIN UNNEST(...) AS row_json WHERE map_id IN (all staged runs of this data source)) — un-nests RptStageDa's pages back into individual records on read, so report SQL still sees one row per record
    │
    ├─ Phase 4: Transformation chain
    │   └─ for each ReportTransformStep (by step_order):
    │       ├─ resolveAliasTokens({alias} → subquery or `project.dataset.table`)
    │       ├─ QueryParameterResolver.resolve(sql, step.queryParams, options)
    │       ├─ BigQueryJobService.runQueryToTable(resolvedSQL, step.outputBqTable)
    │       └─ aliasRegistry.put(step.outputAlias, step.outputBqTable)
    │
    ├─ Phase 4b: Write per-report BQ table (if output_bq_table is set)
    │   ├─ Resolve source alias: output_bq_input_alias → last transform outputAlias → first datasource alias
    │   └─ BigQueryJobService.runQueryToTable("SELECT * FROM <alias>", config.outputBqTable)
    │
    ├─ Phase 5: File export   (an output whose input_alias is a data source alias — staged JSON — is first flattened by
    │   ReportPipelineFactory.flattenStaged()/JsonRowFlattener: keys → columns/header, values → cells; same for output_bq_table)
    │   └─ for each ReportOutputConfig:
    │       ├─ BigQueryJobService.exportToCsv() or exportToJson()
    │       └─ record ExportedFile(gcsUri, fileName, contentType)
    │
    ├─ Phase 6: Write RptOutput rows
    │   └─ BigQueryReportCheckpointAdapter.writeOutput(rptId, outptCd, outputDs, ...) per output
    │
    ├─ Phase 6b: Validations (optional — `validations` in the report config; before staged data is cleared)
    │   └─ for each validation: run its query (+ `expected` query) → ReportValidationEvaluator.evaluate → PASS / FAIL / ERROR
    │      (an output with `skip_if_empty` and no rows was already skipped in Phase 5: no file, no RptOutput row, no attachment)
    │      (ERROR = could not be evaluated, counts as failed; the rest still run; results are logged)
    │   then BigQueryReportCheckpointAdapter.clearStagedData(rptId)  → DELETE FROM RptStageDa WHERE map_id IN (...)
    │
    ├─ Phase 7: Email (optional; skipped with a warning if no EmailSendUtility is available)
    │   ├─ choose the email: first matching `email_rules` template, else the default `email` block (none = no email)
    │   ├─ resolve subject/body templates ({reportName}, {periodId}, validation tokens {name.actual} … {validation.summary})
    │   ├─ emailUtility.FetchFileFromGcsByPrefix(outputDir, fileName, stem=reportName_periodId, ext) for each exported file (finds the file even when its stored name has an extra prefix) → EmailAttachment
    │   ├─ emailUtility.SetEmailParams(fromAddress, subject, toList, ccList, encrypted) → EmailParams
    │   └─ emailUtility.CreateEmailRequest(emailParams, body, attachments)
    │
    ├─ any fatal validation (ERROR, or FAIL not severity WARN) → ReportProcessingException(VALIDATION_FAILURE), after the email above was sent
    │
    └─ BigQueryReportCheckpointAdapter.updateStatus(rptId, COMPLETED)
       or updateStatus(rptId, FAILED) if any phase threw (including VALIDATION_FAILURE)
```

**When PIPELINE runs this same factory, it runs on a worker, not the driver JVM.** `execute(options)`
above (the `Main.runReportProcessing()` entry point, for standalone `REPORT_PROCESSING`) is a thin
wrapper that fetches `ReportConfig` via `BigQueryReportRepository`, then delegates to
`execute(options, config, dates)` — everything from `Phase 2` onward, unchanged. `PipelineSequenceFactory`
(§17) instead pre-fetches `ReportConfig` and resolves the report's `RunDates` in the driver JVM (as
part of assembling the batched pipeline), passes both as fields on `ReportFinalizeTransform`'s `ReportRunDoFn`, and that DoFn calls
`execute(options, config, dates)` directly from inside a Beam worker — skipping the `fetchReportConfig()`
BQ call entirely, since `BigQueryReportRepository` may never run inside a DoFn (CLAUDE.md §12).
`options` on the worker is reconstructed via Beam's `PipelineOptions` DoFn-parameter injection
(`pipelineOptions.as(FrameworkOptions.class)`), not passed as a serialized field.

---

## 10. BigQuery parameter store — how config is fetched

All pipeline configuration lives in BigQuery, in the dataset specified by
`--paramBqProject` + `--paramBqDataset`. A single `parameter_store` table holds all
configuration — DATA_SOURCE_DOWNLOAD source configs and REPORT_PROCESSING report configs.
PIPELINE has no config of its own: it reads the same report config as REPORT_PROCESSING
(`--reportName`/`--reportSubprocess`) and runs the datasources that report's own
`datasources[]` already declares.

| BQ Table | Contents | Key columns |
|---|---|---|
| `parameter_store` | All pipeline params (source configs + report configs) | parameter_group_name (--parentId), parameter_data_source (--subprocessName / --reportSubprocess), parameter_name (--datasourceName / --reportName) |

`schema_of_json` declares required top-level fields. `parameters_val_json` holds the config JSON. The config repositories read it leniently: a raw line break or tab inside a string value (a multi-line SQL pasted without `\n` escapes) is accepted; everything else must be valid JSON.

### Source configs (DATA_SOURCE_DOWNLOAD) — JSON in parameters_val_json

One consistent shape for every source. A BQ source populates `query_details`, a FILE source
`file_details`; the other must be empty (`{}`) or absent — a populated block for the wrong type fails
the config load. BigQuery defaults live in `bq_settings`, split by purpose.

```json
{
  "source_type": "BQ",

  "query_details": {
    "table":        "trades",
    "query":        "SELECT * FROM ... WHERE trade_date BETWEEN '{periodStart}' AND '{periodEnd}'",
    "query_params": {"exchange": "NYSE"},
    "schema":       [{"name":"trade_id","type":"STRING"}, {"name":"amount","type":"FLOAT64"}, {"name":"trade_date","type":"DATE"}]
  },
  "file_details": {},

  "bq_settings": {
    "fetch_options":   {"project_id": "my-project", "dataset": "raw_data", "location": "US"},
    "storage_options": {"page_size": 250}
  },

  "min_row_count":  "1",
  "bnc": {
    "type": "SOURCE_QUERY",
    "source_query": "SELECT COUNT(*) AS total_count, SUM(amount) AS total_amt FROM `my-project.raw_data.trades` WHERE trade_date BETWEEN '{periodStart}' AND '{periodEnd}'",
    "dest_column": "amount",
    "variance_allowed": 1.0,
    "error_on_failure": true
  },
  "bnc_rules_json": "[{\"field\":\"amount\",\"expectedTotal\":635000}]",
  "data_transform_query":         "SELECT JSON_VALUE(row_json,'$.trade_id') AS trade_id, ROUND(CAST(JSON_VALUE(row_json,'$.amount') AS FLOAT64) * 1.1, 2) AS amount_with_tax FROM data",
  "data_transform_min_row_count": "1",
  "date_params": [{"token": "{periodLabel}", "source": "PERIOD_END", "format": "MMM-yy", "case": "UPPER"}],
  "run_details_json": "{\"frequency\":\"MONTHLY\",\"freqRunDay\":\"WD+3\",\"maxFreqRunDay\":\"WD+5\",\"dayLag\":\"\",\"dateType\":\"lastBusDayMonth\",\"calendarKey\":\"Calendar_EPS\"}"
}
```

A FILE source instead populates `file_details` (and leaves `query_details` empty):

```json
"file_details": {"type": "EXCEL", "location": "gs://bucket/in/", "prefix": "rev_", "suffix": ".xlsx",
                 "delimiter": ",", "has_header": true, "sheet_index": 0, "first_row": 1,
                 "last_column": "T", "date_pattern": "yyyyMM"}
```

| Block | Keys | Notes |
|---|---|---|
| `query_details` | `table`, `query`, `query_params`, `schema` | `table` is bare (resolved with `fetch_options.project_id`/`dataset`) or fully qualified `project.dataset.table`. `schema` replaces the old `bq_schema_json` |
| `file_details` | `type` (CSV/EXCEL), `location`, `prefix`, `suffix`, `delimiter`, `has_header`, `sheet_index`, `first_row`, `last_column`, `date_pattern` | `prefix`/`suffix` take `{date}`/`{dateCompact}`/`{periodId}`/`{fileDate}` |
| `bq_settings.fetch_options` | `project_id`, `dataset`, `location` | for *reading* the source: defaults for a bare `table`; BQ job location of the read, the schema preview and the BnC source query |
| `bq_settings.storage_options` | `page_size` (1–1000, default 250) | for *storing rows in our tables* (DaRec): source rows per page. The DaRec/DaRefer tables themselves stay global (`--checkpointBq*`) because reports read them |
| `bnc` | `type`, `source_query`, `dest_column`, `variance_allowed`, `error_on_failure` | Balance & Control — see [`BNC_RULES.md`](BNC_RULES.md) |

**Legacy flat keys are still read** — `bq_project_id`/`bq_dataset` (→ `fetch_options`), `bq_table`/`bq_query`/
`query_params_json`/`bq_schema_json` (→ `query_details`), `file_type`/`file_location`/`file_prefix`/
`file_suffix`/`file_delimiter`/`file_has_header`/`file_sheet_index`/`file_first_row`/`file_last_column`/
`file_date_pattern` (→ `file_details`) — per field, as a fallback: where both exist the structured value wins.
API sources keep their flat `api_*` keys. A `schema_of_json` that lists a legacy key as required (e.g. `bq_query`)
is satisfied by the structured value.

`bnc` is optional (absent = no check). Types: `SOURCE_QUERY` (a BigQuery query returning count then amount, compared with
`COUNT(*)` / `SUM(dest_column)` of the stored rows), `EXCEL_SHEET` (xlsx: cells A2/B2 of the sheet after the data sheet),
`COUNT_ONLY`, `SQL_STATUS` (a query returning `bncstatus`/`bnctext`; every `?` becomes the `da_id`), `NONE`.
`variance_allowed` is an absolute tolerance on the amount (query sources get +0.001, as in the legacy framework);
`error_on_failure` (blank = true) decides only whether the failure email is sent — a failed BnC is always
`sta_cd = FAILED_BNC`. A present-but-incomplete `bnc` fails the check, it is not skipped. `bnc_rules_json` (a fixed
expected total ± a percentage) is a separate, older check and still works alongside it.

`run_details_json` is optional and, unlike this table's other `*_json` keys, holds a single
nested object rather than an array or flat map — see `RunScheduleConfig` (beam-core) for what
each field means. `BigQuerySourceConfigRepository` only retrieves these values into
`SourceConfig.runScheduleConfig` (malformed JSON fails the config fetch rather than silently
being mistaken for an absent one — an absent schedule means the item is not processed); the Finance Automation rules that interpret them — WHEN
(`frequency + freqRunDay + maxFreqRunDay + calendarKey`), WHICH period (`frequency + dayLag`),
WHAT period-end date (`dateType + calendarKey`) — are `RunDateCalculator` (beam-utils; see §4 and
`docs/modules/beam-utils.md`). `maxFreqRunDay` is a `WD±n` string like `freqRunDay`; a bare number is
not evaluable. Business-day lookups read the calendar rows of the same parameter table
(`parameter_group_name = FINACOE_Calendars`, `parameter_name = calendarKey`) via `BigQueryBusinessCalendarProvider`:
`[{"Calendar":{"holiday":"20260101,20270901","weekend":"saturday,sunday"}}]`.

A `FILE` source's `file_date_pattern` (e.g. `"yyyyMM"`) is a separate, simpler mechanism — it
just enables a `{fileDate}` placeholder in `file_prefix`/`file_suffix`, formatted with that
pattern (see `FileSourceAdapter.resolvePath()`). It doesn't require or depend on `run_details_json`.

`data_transform_query` is optional — see section 8. Real BigQuery Standard SQL, run beneath a
`WITH data AS (...)` CTE that the framework always prepends — unconditionally, not contingent on
the query referencing any placeholder token — reunifying every DaRec page for this run into a flat
rowset of JSON row strings; the operator's query just does `FROM data` like any other table, then
extracts fields with `JSON_VALUE(row_json, '$.field')`. Runs after storage integrity checks pass
and before the checkpoint is marked `COMPLETED`; its output row count is validated against
`data_transform_min_row_count`/`data_transform_max_row_count` before it replaces the stored rows —
a failure at either step leaves the original rows untouched and sets `sta_cd=FAILED_TRANSFORM`.

`query_details.schema` (legacy `bq_schema_json`) is optional and BQ-only. When present, it is the authoritative schema —
`DataSourcePipelineFactory.fetchBqSchema()` uses it directly (no `bigquery.tables.get` call at
all) and every fetched row is converted strictly against it: a value that doesn't match its
declared type fails the run with a message naming the column, declared type, and offending
value, instead of a bare parse exception or a silent fallback. `type` must be a real BigQuery
SQL type name — `STRING`, `INT64`, `FLOAT64`, `BOOLEAN`, `BYTES`, `DATE`, `DATETIME`, `TIME`,
`TIMESTAMP`, `NUMERIC`, `BIGNUMERIC` — so the person editing `parameter_store` recognises it
directly. When absent,
schema resolution falls back to `BigQuerySchemaUtils.fetchBeamSchema()` (table metadata), then
to `BigQuerySourceTransform`'s own name-only preview-query fallback.

### Report configs (REPORT_PROCESSING and PIPELINE) — nested JSON in parameters_val_json

```json
{
  "override_key": false,
  "datasources":  [{"datasource_name": "trades", "datasource_subprocess": "eod",
                    "transform_alias": "raw_trades", "is_required": true}],
  "preprocessing": [],
  "transforms":   [{"step_order": 1, "step_name": "aggregate", "input_alias": "raw_trades",
                    "output_alias": "summary",
                    "query_template": "SELECT ... FROM {raw_trades}",
                    "output_bq_table": "project.dataset.table", "query_params_json": {}}],
  "outputs":      [{"output_order": 1, "name": "summary_file", "input_alias": "summary", "sink_type": "GCS",
                    "output_format": "CSV", "gcs_path": "gs://bucket/reports/",
                    "file_prefix": "", "file_suffix": "", "include_header": true},
                   {"output_order": 2, "name": "big_rows", "query": "SELECT * FROM {summary} WHERE total > 1000",
                    "sink_type": "GCS", "output_format": "CSV", "gcs_path": "gs://bucket/reports/", "skip_if_empty": true}],
  "email":        {"to_list": ["analyst@example.com"], "cc_list": [],
                   "subject_template": "Report {periodId}", "body_template": "Attached.",
                   "from_address": "pipeline-alerts@example.com", "encrypted": false},
  "output_bq_table":       "project.dataset.daily_trades_report",
  "output_bq_input_alias": "summary",
  "validations":  [{"name": "total_ok", "query": "SELECT SUM(total) FROM {summary}", "operator": ">=", "expected": 1000000, "tolerance": {"abs": 0.01},
                    "pass_message": "Total reconciles", "fail_message": "Total {actual} is below {expected}", "severity": "WARN"}],
  "email_rules":  [{"name": "brk", "when": {"fail": "total_ok"}, "template": "break"}, {"when": "DEFAULT", "template": "ok"}],
  "email_templates": {"break": {"to_list": ["ops@example.com"], "subject_template": "BREAK {total_ok.actual} vs {total_ok.expected}", "body_template": "{validation.summary}"},
                      "ok":    {"to_list": ["ops@example.com"], "subject_template": "OK {periodId}", "attach_outputs": ["summary_file"]}},
  "date_params":  [{"token": "{periodLabel}", "source": "PERIOD_END", "format": "MMM-yy", "apply_to": ["aggregate"]}],
  "run_details":  {"frequency": "MONTHLY", "freqDtl": "WD+3", "maxFreqRunDay": "WD+5",
                   "dayLag": "", "calendarKey": "Calendar_EPS"}
}
```

`run_details` is optional — the report's own run schedule, same fields as a source's
`run_details_json` but as a nested object, except the run-window start is **`freqDtl`** (BAU
naming for reports) and `dateType` is ignored (BAU doesn't use a report's run-level `dateType`).
It feeds `RunDateCalculator.evaluateReport()`; absent → the report is not processed (NOT_EVALUABLE, owner decision D5). A report is
scheduled independently of its datasources: a scheduled report already `COMPLETED` for its
calculated period is skipped unless `--manualOverrun`. A report
looks its datasources up in `DaRefer` by period: a data source of the **same frequency** by the report's
own resolved `periodId`; a **finer** data source (daily data sources for a monthly report — owner decision
D7, `DATE_SCHEDULING_RULES.md`) by **every data source period inside the report's `periodStart`…`periodEnd`**
— all must be `COMPLETED` and the rows of all of them are staged into the report's alias. A data source
**coarser** than its report fails the report (not supported). PIPELINE logs a WARN when a same-frequency
data source resolves to a different period than the report's.

`validations`, `email_rules` and `email_templates` are optional — post-report checks that fail the report
(`VALIDATION_FAILURE`, after the email is sent) and choose the email to send (first matching rule, else the
default `email` block). Full reference and examples: `docs/OPERATIONS_MANUAL.md` §8.6.

The `datasources[]` array (with each entry's `is_required`) is the **same config PIPELINE reads**
— there is no separate pipeline config. `--processType=PIPELINE` takes the identical
`--reportName`/`--reportSubprocess` as `REPORT_PROCESSING` and runs whichever declared
datasources aren't yet `COMPLETED` before running the report; `is_required` decides whether a
still-incomplete one aborts the run. See section 4's `PipelineSequenceFactory` entry.

`periodId` is not part of the lookup key for either config type — both are period-agnostic.
Period tokens (`{periodStart}`, `{periodEnd}`) are resolved at runtime by `QueryParameterResolver`.

**Typical call sequence (report config — REPORT_PROCESSING or PIPELINE):**
```java
BigQueryReportRepository repo = new BigQueryReportRepository(options);
ReportConfig config = repo.fetchReportConfig(reportName, reportSubprocess, periodId);
```

**Typical call sequence (source config):**
```java
BigQuerySourceConfigRepository repo = new BigQuerySourceConfigRepository(options);
List<SourceConfig> configs = repo.fetchSourceConfigs(parentId, datasourceName, subprocess, periodId);
```

### CLI flags for the parameter store

| Flag | Default | Purpose |
|---|---|---|
| `--jobRunId` | generated UUID | Request id for the whole run (logs, workers, BigQuery job label `job_run_id`, Dataflow job label, failure emails). Set by `Main` via `RequestContext.init()` if not passed |
| `--paramBqProject` | `--project` | GCP project for all config BQ tables |
| `--paramBqDataset` | `dw` | BQ dataset |
| `--paramStoreTable` | `parameter_store` | Used by DATA_SOURCE_DOWNLOAD, REPORT_PROCESSING, and PIPELINE |

**Note**: All configuration — for both DATA_SOURCE_DOWNLOAD and REPORT_PROCESSING — is fetched
from **BigQuery** via `BigQuerySourceConfigRepository` (source configs, flat JSON) or
`BigQueryReportRepository` (report configs, nested JSON). Both read `parameter_store`. No JDBC.

---

## 11. Query token resolution — three layers in order

For both DATA_SOURCE_DOWNLOAD (BQ queries) and REPORT_PROCESSING (transform chain):

```
Layer 1 — Alias tokens (REPORT_PROCESSING only)
    resolveAliasTokens(template, aliasRegistry)
    {trades} → `project.dataset.trades_output`

Layer 2 — Standard tokens (both process types)
    QueryParameterResolver.resolve(..., RunDates dates) — pass 1
    {periodStart} → dates.periodStartIso()  (yyyy-MM-dd)   %periodStart% → same value
    {periodEnd}   → dates.periodEndIso()    (yyyy-MM-dd)   %periodEnd%   → same value
    {periodId}    → dates.periodId          (int)          %periodId%    → same value
    {runDate}     → dates.runDateIso()      (yyyy-MM-dd)   %runDate%     → same value
    `dates` is the source's/report's own RunDates from RunDateCalculator.evaluate*(); an item with no
    run schedule/calendar is not processed, so there are no CLI-derived dates in the scheduled flows
    (the 3-arg resolve() overload, used only by the legacy example, reads the CLI flags).
    The %name% percent-delimited forms are a fixed, built-in alternative to the same four
    {name} tokens — for queries where curly braces collide with something else in the SQL
    dialect. Both styles resolve the identical underlying RunDates values; there is
    no query_params_json entry to declare for them, unlike Layer 3 below.

Layer 2b — Configured date parameters (both process types; `date_params` in the source's / report's
          parameters_val_json), resolved right after the standard tokens from the same RunDates
    [{"token": "{periodLabel}", "source": "PERIOD_END",  "format": "MMM-yy"},     → "Jan-24"
     {"token": "{label}",       "source": "PERIOD_END",  "format": "MMM-yy", "case": "UPPER"},  → "JAN-24"
     {"token": "%PRD%",         "source": "PERIOD_ID"},                           → 202401
     {"token": "{asAt}",        "source": "RUN_DATE", "format": "dd/MM/yyyy", "apply_to": ["step_a"]}]
    `source` = PERIOD_ID | PERIOD_START | PERIOD_END | RUN_DATE; `case` = UPPER | LOWER | AS_IS (default; Java prints month names as `Jan`); `format` = a Java DateTimeFormatter pattern
    (case-sensitive: MM month, mm minutes; English names; absent = yyyy-MM-dd; PERIOD_ID with a format
    renders the period's start date); `apply_to` = report step_name(s), or `bq_query` for a source's input
    query, or `bnc_query` for its BnC source query (absent = every query). Longer tokens are replaced first. A bad entry fails the config load.

Layer 3 — Custom tokens (both process types, from query_params_json column,
          plus --customParamsJson from the CLI on top)
    QueryParameterResolver.resolve() — pass 2
    {exchange}  → "NYSE"    (from query_params_json)
    {threshold} → "10000"   (from query_params_json)
    Note: param values may reference standard tokens — those are resolved first.

    --customParamsJson='{"exchange":"NASDAQ"}' is the CLI-supplied equivalent of
    query_params_json, for a value that should come from the invocation itself
    (Airflow DAG conf, ad-hoc CLI run) rather than be hard-coded into the stored
    parameter_store row. On a key collision it wins over the step's own
    query_params_json — e.g. the override above makes {exchange} resolve to
    "NASDAQ" for this run only, no parameter_store edit needed. Malformed JSON
    or a non-object root throws immediately rather than silently resolving to
    nothing.

Any number of custom tokens are supported. Unknown tokens are left unchanged — and a WARN in the driver log lists any
`{name}` placeholder still in a resolved query (QueryParameterResolver.unresolvedPlaceholders). Resolved values are
inserted as plain text: a string value such as a `MMM-yy` label must be quoted in the SQL (`'{periodLabel}'`).
```

---

## 12. Things you must never do

| Never | Do instead |
|---|---|
| Anonymous DoFn (lambda or anon class) | Named `static final` inner class |
| `java.util.function.Function` as DoFn field | `SerializableFunction` (Beam) |
| Import from `beam-utils` or `beam-transforms` inside `beam-io` | Keep `beam-io → beam-core` only |
| Import from `beam-io` inside `beam-utils` | `beam-utils → beam-core` only |
| Merge per-source outputs with `Flatten.pCollections()` | Keep each source as an independent branch |
| Hold secrets in FrameworkOptions values | Pass Secret Manager ID, fetch value at runtime |
| Call `BigQuerySchemaUtils`, `GcsUtils`, `BigQueryReportRepository` inside a DoFn | Call in driver JVM only |
| Make any JDBC / SQL database connection | All config is in BigQuery — use BigQuerySourceConfigRepository or BigQueryReportRepository |
| Hard-code param key names in Java for REPORT_PROCESSING | Fetch required keys from schema_of_json in parameter_store |
| Create a separate source_config table | Store source connector config in parameter_store (parameters_val_json) |
| Create `TupleTag` inside `@ProcessElement` | `static final` field on the DoFn |
| Use `ServiceLoader.load(...)` anywhere (SPI discovery, `META-INF/services`) | Declare and construct the implementation explicitly in one place and use it from there; the variable may be typed as the interface. Examples: `new BigQueryBusinessCalendarProvider(options)`, `EmailSendUtilities.create()`, `TransformRegistry.of(new FilterNullsTransform(), …)` |
| Call `result.waitUntilFinish()` for streaming | Check source type first |
| Leave READMEs stale after a code change | Update in the same commit |
| Change date / period / eligibility logic without reading `DATE_SCHEDULING_RULES.md` | Read it first; if the change contradicts it, ask the owner |
| Edit Parts 1–2 of `DATE_SCHEDULING_RULES.md`, or "fix" it to match the code | Ask the owner; only they change the contract |
| Let `--manualOverrun` influence eligibility or date calculation | It only bypasses the COMPLETED check / overwrites storage |
| Require `--periodId` for an item that has a run schedule | Calculate it in `RunDateCalculator` from the Business Date |
| Silently guess a BAU behaviour the contract doesn't define | `NOT_EVALUABLE`, or record it in contract Part 3 |
| Add `query_params_json` custom tokens that shadow alias names | Use distinct token names |
| Put SMTP credentials in pipeline options | Use `--smtpPasswordSecretId` + Secret Manager |

---

## 13. DataSourceCheckpointAdapter — lifecycle contract

One row per run in `DaRefer`. Used by `DATA_SOURCE_DOWNLOAD` for source run lifecycle.
`REPORT_PROCESSING` reads DaRefer (via `isCompleted()` and `fetchLatestCompletedDaId()`) to
check datasource availability, but writes its own checkpoint to `RptRefer` via `ReportCheckpointAdapter`.
`perId` is always `int`.

```
// Before pipeline.run():
long dsId = adapter.createCheckpoint(srceNm, perId, flNm)
    — inserts LOADING row (perId: int → per_id INT64 in BQ)
    — da_id = SELECT MAX(da_id)+1 FROM DaRefer  (BQ sequence)
    — vsn_no = SELECT MAX(vsn_no)+1 WHERE srce_nm=X AND per_id=Y  (per-source version)
    — returns da_id for use in all record rows and final updateStatus()

// After waitUntilFinish() / report completes:
adapter.updateStatus(daId, DataSourceCheckpoint.STA_COMPLETED, bncJson)
adapter.updateStatus(daId, DataSourceCheckpoint.STA_FAILED_BNC, bncJson)
adapter.updateStatus(daId, DataSourceCheckpoint.STA_FAILED_TRANSFORM, bncJson)
adapter.updateStatus(daId, DataSourceCheckpoint.STA_FAILED, null)

// Skip-logic check (DATA_SOURCE_DOWNLOAD):
adapter.isCompleted(srceNm, perId) — true if latest sta_cd == 'COMPLETED'
// Bypassed entirely under --manualOverrun.

// --manualOverrun: fetchLatestCompletedDaId(srceNm, perId) is called BEFORE createCheckpoint()
// to capture the run being superseded. createCheckpoint() always INSERTs a fresh DaRefer row
// (new da_id, incremented vsn_no) regardless — a re-run never overwrites or reuses a prior row.
// Once the NEW run reaches COMPLETED, PostDownloadFinalizeTransform deletes the OLD da_id's
// DaRec rows (recordAdapter.deleteRecords(previousDaId)) — DaRefer itself is never touched.

// DataSourceRecordAdapter — validates written records:
recordAdapter.countRecords(daId)               — COUNT(*) for row-count check
recordAdapter.sumField(daId, "amount")         — SUM(JSON_VALUE(row_da_json_tx, '$.amount'))
recordAdapter.deleteRecords(daId)              — DELETE FROM DaRec WHERE da_id=@daId (best-effort)

// bal_and_cntl_smry_tx JSON written on COMPLETED, FAILED_BNC, or FAILED_TRANSFORM:
{ "status": "Matched", "pipelineRowCount": 1000, "storedRowCount": 1000, "transformOutputRowCount": 950, ... }
```

---

## 14. BigQueryJobService — BQ job contract

Used in the driver JVM (`ReportPipelineFactory`) and — since its no-arg constructor holds only a
plain `BigQuery` client, no `FrameworkOptions` — also safe to instantiate in `@Setup` inside a
Beam worker DoFn: `PostDownloadFinalizeTransform.FinalizeDoFn` does this to run
`data_transform_query`.

```java
// Run a query and materialise result to a BQ table
bqJobService.runQueryToTable(resolvedSql, "project.dataset.table");

// Run a query with no destination (DDL, DML)
bqJobService.runQuery(resolvedSql);

// Exact live row count (SELECT COUNT(*), not table-metadata based)
bqJobService.countRows("project.dataset.table");

// Best-effort cleanup of a temp/staging table — logs and swallows failure, never throws
bqJobService.dropTableIfExists("project.dataset.tmp_table");

// Export BQ table to GCS as CSV
bqJobService.exportToCsv("project.dataset.table", "gs://bucket/path/file.csv", includeHeader);

// Export BQ table to GCS as newline-delimited JSON
bqJobService.exportToJson("project.dataset.table", "gs://bucket/path/file.json");
```

Table refs use `project.dataset.table` (dot-separated, 3 parts) or `dataset.table` (2 parts).
All methods block until the BQ job completes. Failures throw `RuntimeException`
(except `dropTableIfExists`, which is intentionally best-effort).

---

## 15. Email adapter contracts

Two separate, unrelated email contracts exist, used by two different callers:

### ReportEmailAdapter — DATA_SOURCE_DOWNLOAD failure email only

```java
// Interface (beam-io)
ReportEmailAdapter.send(subject, body, to, cc, attachments);

// io/email/EmailAttachment — InputStream is consumed exactly once by the adapter
EmailAttachment.csv(inputStream, "report.csv")    // contentType=text/csv
EmailAttachment.json(inputStream, "report.json")  // contentType=application/json

// Concrete impl (beam-runner — needs jakarta.mail from beam-transforms transitive dep)
new SmtpReportEmailAdapter(smtpHost, smtpPort, smtpPasswordSecretId, fromAddress)
```

Used only by `PostDownloadFinalizeTransform`'s `SourceFailureEmailConfig`-driven failure email —
constructed there as `new SmtpReportEmailAdapter(emailConfig.smtpHost, emailConfig.smtpPort,
emailConfig.smtpPasswordSecretId, emailConfig.fromAddress)`, all four values from
`SourceFailureEmailConfig`. To add a different provider (SendGrid, SES) for this path, implement
`ReportEmailAdapter` and construct it in place of `SmtpReportEmailAdapter`.

### EmailSendUtility — REPORT_PROCESSING/PIPELINE report-completion email

```java
// Interface (beam-io) — no implementation ships in this repo; see below
EmailParams params = emailUtility.SetEmailParams(fromAddress, subject, toList, ccList, encrypted);

// model/email/EmailAttachment — a different type from io/email/EmailAttachment above
List<EmailAttachment> attachments = files.stream()
    .map(f -> new EmailAttachment(f.fileName(), emailUtility.FetchFileFromGcsByPrefix(dir, f.fileName(), f.stem(), ext), f.contentType()))
    .toList();

emailUtility.CreateEmailRequest(params, bodyHtml, attachments);
```

Used only by `ReportPipelineFactory`'s report-completion email. This repository defines the
contract but ships no implementation — the real one is expected to be an organization's own
existing email-gateway client, supplied at runtime rather than committed here. Two ways to plug
one in:
1. **Declare it in one place** — add the implementation class to the build and return
   `new MyGatewayEmailSendUtility()` from `EmailSendUtilities.create()` (`beam-runner`). Both
   `ReportPipelineFactory` and `FailureNotifier` get theirs from there; nothing is discovered via
   `ServiceLoader` (§12).
2. **Constructor injection** — pass an `EmailSendUtility` instance to
   `ReportPipelineFactory`'s 3-arg constructor directly (useful for tests).

If neither is available, `sendEmail()` logs a warning and skips sending — it does not fail the
report.

---

## 16. Checkpoint and record tables — unified tracking

| Concept | Table | Written by | Read by |
|---|---|---|---|
| "Start/end of a DATA_SOURCE_DOWNLOAD run" | `DaRefer` | `DataSourcePipelineFactory` | `DataSourcePipelineFactory` (skip logic), `ReportPipelineFactory` (DS availability check + da_id lookup), `PipelineSequenceFactory` (post-batch-job required/optional gate, via the same `isCompleted()`) |
| "Loaded rows from any source" | `DaRec` | `DataSourceRecordSinkTransform` (Beam workers); also `PostDownloadFinalizeTransform` — replaces a run's own rows once a validated `data_transform_query` applies, and deletes a superseded run's rows under `--manualOverrun` | `BigQueryDataSourceRecordAdapter` (BnC validation), `ReportCheckpointAdapter` (staging into RptStageDa) |
| "Start/end of a REPORT_PROCESSING run" | `RptRefer` | `ReportPipelineFactory` via `ReportCheckpointAdapter` | — |
| "Report run → datasource mapping" | `RptDaMap` | `ReportPipelineFactory` via `ReportCheckpointAdapter` | `ReportCheckpointAdapter.clearStagedData()` |
| "Staged datasource pages for current report" | `RptStageDa` | `ReportCheckpointAdapter.stageFromDaRec()` — one row per `DaRec` page, batched, not per record | Transform chain (as subquery alias, un-nested back to individual records by `stagedDataSubquery()`) |
| "One row per output step of a report" | `RptOutput` | `ReportPipelineFactory` via `ReportCheckpointAdapter.writeOutput()` | — |

DATA_SOURCE_DOWNLOAD lifecycle: `LOADING → COMPLETED / FAILED_BNC / FAILED_TRANSFORM / FAILED`.
REPORT_PROCESSING lifecycle: `LOADING → COMPLETED / FAILED`.
All rows from one DATA_SOURCE_DOWNLOAD run share the same `da_id` — shard-safe.
`vsn_no` in DaRefer increments each time `(srce_nm, per_id)` is re-run.
`vsn_no` in RptOutput increments each time `(rpt_id, outpt_cd)` produces another version.
`perId` is stored as `INT64` in all tables (Java `int`).
Under `--manualOverrun`, a re-run's DaRefer row is always a fresh INSERT — the previous run's
DaRefer row is never modified or deleted, only its `DaRec` rows are removed, and only after the
new run reaches `COMPLETED`.

---

## 17. Build and run reference

```bash
# Run unit tests (currently: beam-io and beam-utils pure-logic classes only — see their READMEs)
mvn test

# Build fat JAR from project root
mvn package -DskipTests

# Run DATA_SOURCE_DOWNLOAD locally (DirectRunner) — source config read from parameter_store.
# Submits and returns IMMEDIATELY — no poll loop, no waitUntilFinish(). Finalization (validation,
# checkpoint update, failure email) happens on the worker, inside PostDownloadFinalizeTransform;
# this call does not wait for it. (Required by the Dataflow Flex Template launch contract — see
# Main.java's class javadoc.)
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
  --processType=DATA_SOURCE_DOWNLOAD \
  --parentId=TRADING \
  --datasourceName=trades \
  --subprocessName=eod \
  --periodId=202401 \
  --periodStart=2024-01-01 \
  --periodEnd=2024-01-31 \
  --paramBqProject=my-gcp-project \
  --paramBqDataset=dw \
  --checkpointBqProject=my-gcp-project \
  --checkpointBqDataset=pipeline_metadata

# --periodId / --periodStart / --periodEnd above are NOT used to run an item: every data source and
# report must have run_details and an existing calendar, and its period and dates are calculated from the
# Business Date (--runDate, or today in --businessTimeZone) + frequency + dayLag. Leave them out (values
# passed anyway are ignored); an item with no schedule/calendar is not processed (failure notification).
# Only STATUS_CHECK reads --periodId. See DATE_SCHEDULING_RULES.md (D4, D5).

# Force re-run when DaRefer already shows COMPLETED (explicit operator override). ONLY about storage and
# overwriting: it never changes eligibility or dates (owner decision D1) — also pass the --runDate that is
# eligible for the item; a date outside its run window / on a weekend or holiday is still skipped.
# --manualOverrun=true

# Business Date = --runDate if set (BAU ManualRunDateId), else today in this zone (default UTC):
# --businessTimeZone=America/New_York

# Optional one-shot diagnostic — the only way to check readiness from outside the pipeline now,
# since DATA_SOURCE_DOWNLOAD/PIPELINE no longer poll or block at all:
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --processType=STATUS_CHECK \
  --datasourceName=trades \
  --subprocessName=eod \
  --periodId=202401 \
  --checkpointBqProject=my-gcp-project \
  --checkpointBqDataset=pipeline_metadata
# Exit code 0            → COMPLETED
# Exit code 75            → still LOADING — not an error
# Any other non-zero exit → terminal FAILED/FAILED_BNC/FAILED_TRANSFORM — FailureNotifier has
#                           already fired (--opsFailureEmail, if set) by the time this exits

# Run REPORT_PROCESSING (BQ-configured) — no JDBC required
# NOTE: --emailSmtpHost and --smtpPasswordSecretId are no longer CLI flags.
#       Add them as rows in parameter_store (keys: email_smtp_host, smtp_password_secret_id).
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
  --processType=REPORT_PROCESSING \
  --reportName=daily_trades_report \
  --reportSubprocess=eod \
  --periodId=2024-01 \
  --periodStart=2024-01-01 \
  --periodEnd=2024-01-31 \
  --paramBqProject=my-gcp-project \
  --paramBqDataset=dw

# Run PIPELINE (same --reportName/--reportSubprocess as REPORT_PROCESSING — no separate pipeline
# config). ONE call: wires the report step onto the SAME batched not-yet-COMPLETED-datasource job
# (gated on Wait.on(), not a poll loop), submits ONCE, and returns IMMEDIATELY. The report itself,
# and its completion/failure email, run on a worker once every datasource branch finishes — see
# ReportFinalizeTransform.java. No STATUS_CHECK polling or separate REPORT_PROCESSING call needed
# from Airflow, and nothing here blocks the Flex Template launcher.
java -jar target/beam-runner-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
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
# On the worker, once every batched datasource branch reaches a terminal state (Wait.on()):
#   - a required datasource didn't reach COMPLETED → PipelineException(ABORTED_REQUIRED_DATASOURCE)
#   - otherwise the report runs (ReportPipelineFactory.execute(options, config, dates))
# Either way, FailureNotifier.notify() is called directly from the worker on any exception — this
# never flows back through main()'s catch block, since main() has already returned by then.

# Run ExampleWorkflow (BQ params → BQ transform → GCS CSV)
# See EXAMPLE.md for required BQ table setup
mvn exec:java \
  -Dexec.mainClass=com.yourco.beam.runner.example.ExampleWorkflow \
  "-Dexec.args=--project=my-gcp-project --paramBqProject=my-gcp-project \
    --paramBqDataset=dw --reportName=daily_trades_summary \
    --reportSubprocess=eod --periodId=2024-01 \
    --periodStart=2024-01-01 --periodEnd=2024-01-31 \
    --processType=REPORT_PROCESSING"
```

### Global failure notification

Add these two flags to any of the above to get a best-effort email when the run throws — see
`FailureNotifier` in `beam-runner`, and §19's exception hierarchy:

```bash
  --opsFailureEmail=oncall@example.com,platform-team@example.com \
  --opsFailureFromAddress=pipeline-alerts@example.com
```

Both default to empty — leave unset to skip notification entirely (the failure is still logged).
Requires an `EmailSendUtility` returned by `EmailSendUtilities.create()`; if none is configured, this is a no-op
(logged, not an error).

---

## 18. Key invariants to preserve

1. The `beam-core` package group has zero dependencies on the other package groups — it is the root.
2. The `beam-io` package group depends only on `beam-core` — never on `beam-utils` or `beam-transforms`.
3. All Beam sources return `PCollection<Row>` with `.setRowSchema()` called.
4. Each `SourceConfig` produces exactly one independent Beam branch — never merged.
5. `BeamTransform` implementations always output to both `SUCCESS_TAG` and `DEAD_LETTER_TAG`.
6. Secrets are never stored in `FrameworkOptions` values — only Secret Manager IDs.
7. `BigQueryJobService`, `GcsUtils`, `BigQueryReportRepository`, `BigQuerySourceConfigRepository`, and `BigQueryParameterAdapter` are driver-JVM only — never inside DoFns.
11. No JDBC. No SQL database connections. All config and data flow through BigQuery.
12. No separate source_config table. All source connector config is stored in `parameter_store` as JSON in `parameters_val_json`.
8. Query token resolution order is always: alias tokens → standard tokens → custom tokens.
9. Every code change is accompanied by a README update in the same commit.
15. Date, period and eligibility logic conforms to `DATE_SCHEDULING_RULES.md` (Parts 1–2). The calculation lives only in `RunDateCalculator`; `--manualOverrun` never influences it; the period id is calculated (never required) for a scheduled item and is carried on every decision.
10. A `data_source_checkpoints` LOADING row is created before every source download or report run, and updated to COMPLETED / FAILED_BNC / FAILED after. All data rows go to `data_source_records` as JSON blobs.
13. A failure from one process type's own factory is classified into that type's exception (`DataSourceDownloadException` / `ReportProcessingException` / `PipelineException`) before it leaves the factory — never left as a raw `RuntimeException` for `Main` to guess at. `PipelineException` is the only one of the three allowed to wrap another of the three; the other two never wrap each other or themselves.
14. Neither `PipelineResult.waitUntilFinish()` nor any driver-JVM poll loop is ever called anywhere in this framework's `DATA_SOURCE_DOWNLOAD`/`PIPELINE` paths. This deployment launches via a Dataflow Flex Template, whose launch contract requires `main()` to build the pipeline, call `pipeline.run()`, and exit promptly — the launch operation is considered complete once the launcher process exits, not once the submitted job finishes, so *any* blocking call in `main()` after `pipeline.run()` (a poll loop exactly as much as `waitUntilFinish()`) breaks the launch itself. Both process types therefore submit and return immediately; everything that used to block the driver JVM — waiting for a datasource, running the report, sending completion/failure email — now happens worker-side: `PostDownloadFinalizeTransform` for datasource finalization, `ReportFinalizeTransform` for `PIPELINE`'s report step, gated on a `Wait.on()` data-dependency barrier (not a sleep loop) against the datasource branches' finalize signals. See §8/§9/§17. `--processType=STATUS_CHECK` still exists as an optional, non-blocking, single-check diagnostic (`DataSourceStatusChecker.checkSingle()`/`checkPipeline()`) for anyone who wants to peek at readiness from outside the pipeline. The one exception is the legacy, `--reportName`-blank `PipelineFactory` batch path in `Main.runReportProcessing()`, which still calls `waitUntilFinish()` directly — a known gap left as-is because that path has no checkpoint table to gate on and is not launched via the Flex Template path this invariant otherwise covers.

---

## 19. Exception hierarchy

Three typed, unchecked exceptions — one per process type — each carrying a `Reason` enum and
identifying fields (`datasourceName`/`reportName` + `periodId` etc.), so `Main`'s failure handling
never has to parse a message string to know what happened. All three live in
`beam-core/exception/` (see §4) since they're pure data-carrying contracts, no GCP dependency.

```
DataSourceDownloadException   FILE_NOT_FOUND | INVALID_INPUT | CONNECTIVITY_FAILURE | JOB_FAILURE | UNKNOWN
ReportProcessingException     CONFIG_NOT_FOUND | PREPROCESSING_FAILURE | DATASOURCE_UNAVAILABLE |
                               STAGING_FAILURE | TRANSFORM_FAILURE | OUTPUT_FAILURE | VALIDATION_FAILURE |
                               EMAIL_FAILURE | UNKNOWN
PipelineException             CONFIGURATION_ERROR | CONFIG_NOT_FOUND | ABORTED_REQUIRED_DATASOURCE |
                               DATASOURCE_PHASE_FAILURE | REPORT_PHASE_FAILURE | UNKNOWN
```

**Where each is thrown:**
- `DataSourceDownloadException` — `DataSourcePipelineFactory.assemble()`/`assembleForConfigs()`
  (config/graph-assembly and submission failures, synchronous in the driver JVM), and — for the
  optional `STATUS_CHECK` diagnostic only — `DataSourceStatusChecker.checkSingle()`. A worker-side
  finalize failure (`PostDownloadFinalizeTransform`) never becomes this exception: it's handled
  entirely inside that DoFn (checkpoint update + failure email), and `main()` has already returned
  by the time the worker runs, so there's no driver-JVM call left to throw it from.
- `ReportProcessingException` — `ReportPipelineFactory.execute()`/`execute(options, config, dates)`,
  which tracks a `currentReason` local updated right before each phase (preprocessing, datasource
  availability, staging, transform chain, output routing, email) runs, so the catch block wraps
  with the `Reason` matching wherever the failure actually occurred. This factory runs entirely in
  BQ-job calls, no Beam pipeline of its own involved — but when invoked as PIPELINE's report step,
  the call itself happens inside `ReportFinalizeTransform`'s worker DoFn, which catches this
  exception and calls `FailureNotifier` directly rather than letting it propagate anywhere.
- `PipelineException` — `PipelineSequenceFactory.execute()` (`CONFIGURATION_ERROR`,
  `CONFIG_NOT_FOUND`, both synchronous in the driver JVM before submission) and, worker-side,
  `ReportFinalizeTransform`'s `ReportRunDoFn.verifyRequiredDatasources()` (`ABORTED_REQUIRED_DATASOURCE`
  — a one-shot check with no retry or timeout, since `Wait.on()` already guarantees every batched
  datasource branch reached a terminal state before this runs). Rule: a `DataSourceDownloadException`
  raised during assembly/submission propagates **unchanged** from `execute()`; anything else
  (PIPELINE's own config lookup, or an unrecognized exception type) gets wrapped in
  `PipelineException`. There is no `TIMEOUT` reason anymore — `Wait.on()` is a direct Beam
  data-dependency signal, not a poll loop with a deadline to exceed.

**Where they're caught:** `Main.main()` wraps the process-type dispatch — including `STATUS_CHECK`
— in one `catch (Exception e)`, calls `FailureNotifier.notify(options, e)`, then rethrows `e`
unchanged (so the process still exits non-zero). `FailureNotifier` matches a notification template
to whichever of the three types it received — plus a **default** template for anything else (the
legacy `PipelineFactory` path never throws one of these three, and a failure before any factory
even runs — e.g. CLI arg parsing — has nothing to match either). This only covers failures that
happen **synchronously in the driver JVM** — config/assembly errors, or a submit-phase failure —
before `pipeline.run()` returns. A failure discovered only on a worker, after `main()` has already
returned (a datasource finalize failure, a required-datasource check failing, or the report itself
failing when run as PIPELINE's report step), never reaches `Main.main()`'s catch block at all:
`PostDownloadFinalizeTransform` and `ReportFinalizeTransform` each call `FailureNotifier.notify()`
themselves, directly from inside their own worker DoFn, exactly because there's no driver-JVM
catch block left running to reach. See §17's "Global failure notification" for the two CLI flags
(`--opsFailureEmail`, `--opsFailureFromAddress`) that control whether a notification actually gets
emailed, versus just logged — both paths (driver-JVM catch, worker-side DoFn) go through the same
`FailureNotifier.notify()` and honor the same flags.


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
