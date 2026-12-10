# beam-core

Pure contracts module. Contains no GCP-specific code and no pipeline graph code.
Every other module depends on this one — it defines the language the whole framework speaks.

---

## What lives here

The `model` package is split by function; a row below that says `model.*` spans several of these:

| Sub-package | Classes |
|---|---|
| `model.source` | `SourceConfig` — the complete config of one data source (aggregates everything below) |
| `model.bq` | `BqFetchConfig`, `BqSettings` (`fetch_options` / `storage_options`), `SourceSchemaField` |
| `model.file` | `FileSourceConfig` |
| `model.api` | `ApiSourceConfig` |
| `model.query` | `QueryConfig`, `DateParamConfig` — query templates and their tokens |
| `model.datatransform` | `SourceTransformConfig`, `AggregationConfig`, `LookupConfig`, `DataTransformConfig` |
| `model.validation` | `ValidationConfig`, `BncConfig`, `BncRule` |
| `model.schedule` | `RunScheduleConfig`, `RunDates` |
| `model.checkpoint` | `DataSourceCheckpoint`, `ReportCheckpoint`, `RptDaMap`, `RptStageDa`, `RptOutput` |
| `model.report` | `ReportConfig`, `ReportDatasourceRef`, `ReportDataPlan`, `ReportOutputConfig`, `ReportPreprocessingStep`, `ReportTransformStep` |
| `model.email` | `EmailParams`, `EmailAttachment`, `SourceFailureEmailConfig`, `ReportEmailConfig` |
| `model.pipeline` | `PipelineRunConfig`, `FailedRecord`, `Schemas` |

| Package | Contents | Purpose |
|---|---|---|
| `options` | `FrameworkOptions`, `ProcessType`, `SourceType`, `SinkType`, `RetryPolicyType`, `WriteDispositionType` | Every CLI flag the framework understands |
| `transform` | `BeamTransform` (interface), `TransformRegistry` (name index over explicitly constructed transforms: `TransformRegistry.of(...)`) | The extension point for adding new transforms |
| `retry` | `RetryPolicy`, `ExponentialRetryPolicy`, `FixedRetryPolicy`, `RetryingDoFn` | Retry logic and dead-letter routing |
| `model.*` | `FailedRecord`, `Schemas`, `SourceConfig`, `ApiSourceConfig`, `FileSourceConfig`, `BqFetchConfig`, `SourceSchemaField` | Shared data types — DATA_SOURCE_DOWNLOAD. `BqFetchConfig` is built from `query_details` (+ `bq_settings.fetch_options`; `location` = BQ job location; `tableRef()` accepts a bare or a qualified table); `FileSourceConfig` from `file_details`. `SourceSchemaField` is one column of the optional explicit schema declared via `bq_schema_json`, carried on `BqFetchConfig.schema`. `FileSourceConfig.fileDatePattern` (optional, e.g. `"yyyyMM"`) enables a `{fileDate}` placeholder in `prefix`/`suffix`, formatted with that pattern |
| `model.*` | `DataSourceCheckpoint`, `QueryConfig`, `SourceTransformConfig`, `AggregationConfig`, `LookupConfig`, `ValidationConfig`, `BncRule` | Checkpoint model, per-source transform and validation config. `DataSourceCheckpoint` status codes: `LOADING`, `COMPLETED`, `FAILED_BNC`, `FAILED_TRANSFORM`, `FAILED`. (`DaRec` record rows have no dedicated model class — `DataSourceRecordSinkTransform` builds each paginated JSON row directly.) |
| `model.*` | `DataTransformConfig` | Optional post-storage SQL transform for one source's rows, run within the same `DATA_SOURCE_DOWNLOAD` run; carried on `SourceConfig.dataTransformConfig` |
| `model.*` | `BncConfig` | Balance & Control check of one source — the `bnc` object: `type` (`SOURCE_QUERY`/`EXCEL_SHEET`/`COUNT_ONLY`/`SQL_STATUS`/`NONE`), `source_query`, `dest_column`, `variance_allowed` (absolute tolerance on the amount; default 0), `error_on_failure` (blank = true; only decides whether the failure email is sent). Absent = `BncConfig.none()`. Strict: an unknown type or a non-numeric/negative variance throws, so the config load fails. Rules: [`BNC_RULES.md`](../BNC_RULES.md). Carried as `SourceConfig.bncConfig` |
| `model.*` | `BqSettings` | Default BigQuery settings of one source — the `bq_settings` object: `FetchOptions` (`project_id`, `dataset`, `location` — reading the source) and `StorageOptions` (`page_size` 1–1000, default 250 — source rows per DaRec page). The DaRec/DaRefer tables stay global (`--checkpointBq*`). Carried as `SourceConfig.bqSettings` |
| `model.*` | `RunScheduleConfig` | Optional Finance Automation run schedule for a data source (`run_details_json`) or report (`run_details`): `frequency` (`DAILY`/`MONTHLY`/`QUARTERLY`/`ANNUALLY`), `freqRunDay` (read from `freqDtl` for reports), `maxFreqRunDay` (`WD±n` string), `dayLag`, `dateType` (`lastBusDayMonth`/`lastDayMonth`), `calendarKey` — raw strings, interpreted only by `RunDateCalculator` (beam-utils) |
| `model.*` | `ReportDataPlan` | Which data source periods a report must find `COMPLETED` and which it reads, per data source (serializable; built in the driver JVM, carried to the worker). No entry → the report's own period; finer data source (owner decision D7) → every source period inside the report period; lookback → validate the range, stage the report's own period |
| `model.*` | `DateParamConfig` | One operator-configured date/period query parameter from the `date_params` array (data source or report config): `token` (placeholder text in the query), `source` (`PERIOD_ID`/`PERIOD_START`/`PERIOD_END`/`RUN_DATE`), optional `format` (Java date pattern, e.g. `MMM-yy`), optional `case` (`UPPER`/`LOWER`/`AS_IS`, default `AS_IS` — `MMM-yy` renders `Jan-24`; `UPPER` gives `JAN-24`), optional `apply_to` (report step names, or `bq_query` for a source's input query, `bnc_query` for its BnC source query). Validated on construction. `SourceConfig.dateParams`, `ReportConfig.dateParams` |
| `model.*` | `RunDates` | The dates one eligible source/report run operates on — `runDate` = BAU Business Date, `periodStart`/`periodEnd`/`periodId` = BAU Reporting Period (`periodEnd` per data-source `dateType`). Produced only by `RunDateCalculator.evaluateDataSource()`/`evaluateReport()`; every flow reads its dates from it rather than the CLI flags. Formats: `yyyy-MM-dd` for `{runDate}`/`{periodStart}`/`{periodEnd}` (and `%…%`), email tokens, FILE `{date}` and report GCS file names (empty when null); `yyyyMMdd` for FILE `{dateCompact}`; `file_date_pattern` for FILE `{fileDate}`; `periodId` int — DAILY `yyyyMMdd`, MONTHLY `yyyyMM`, QUARTERLY `yyyyMMddqq` (first date of the quarter + 2-digit quarter number, Q1 2026 → `2026010101`), ANNUALLY `yyyy` |
| `model.*` | `SourceFailureEmailConfig` | Optional failure-notification email config carried on `SourceConfig`; populated from `failure_email_*` keys in `parameters_val_json` |
| `model.*` | `ReportConfig`, `ReportDatasourceRef`, `ReportPreprocessingStep`, `ReportTransformStep`, `ReportOutputConfig`, `ReportEmailConfig` | Report configuration assembled from the report DB tables. `ReportConfig.runScheduleConfig` is the report's own optional run schedule (`run_details`). `ReportDatasourceRef` also carries an optional lookback — `lookback_from`/`lookback_to` (0 or negative, `from >= to`, both or neither; e.g. `0` and `-11`): the report fails unless every period from its own (offset 0) back to `lookbackTo` is `COMPLETED` for that data source, stepping in the data source's own frequency. `ReportEmailConfig` now also carries `fromAddress`/`encrypted` (from `email.from_address`/`email.encrypted`) |
| `model.*` | `ReportCheckpoint`, `RptDaMap`, `RptStageDa`, `RptOutput` | REPORT_PROCESSING tracking rows: RptRefer checkpoint, datasource map, staged data, output record |
| `model.*` | `EmailParams`, `EmailAttachment` | Contract types for `beam-io`'s `EmailSendUtility` (REPORT_PROCESSING/PIPELINE completion email). `EmailAttachment` here (fileName, content, type) is a different type from `beam-io`'s own `io.email.EmailAttachment` (used by the older, DATA_SOURCE_DOWNLOAD-only `ReportEmailAdapter`) — don't import both unqualified in the same file |
| `model.*` | `PipelineRunConfig` | Per-datasource runtime config loaded from parameter_store. Replaces CLI flags for source, sink, transform chain, and retry/DLQ. Typed getters + generic `get(key)` for extensibility. Calendar and per-source failure email are configured elsewhere — see `--calendarName` and `SourceFailureEmailConfig`. |
| `exception` | `DataSourceDownloadException`, `ReportProcessingException`, `PipelineException` | One typed, unchecked exception per process type, each with a `Reason` enum + identifying fields (`datasourceName`/`reportName` + `periodId`). Thrown by each process type's own factory, synchronously in the driver JVM (config/assembly/submission failures) — except `PipelineException(ABORTED_REQUIRED_DATASOURCE)`, thrown worker-side by `ReportFinalizeTransform`'s `ReportRunDoFn` after a `Wait.on()` gate confirms every batched datasource branch finished. Caught by `FailureNotifier`, called either from `Main`'s driver-JVM catch block or directly from `ReportFinalizeTransform`'s worker DoFn (whichever is running when the failure occurs). See `docs/modules/beam-runner.md` for exactly where each is thrown/caught, and `CLAUDE.md` §19 for the full picture. |
There is no separate model for the `PIPELINE` process type — it reuses `ReportConfig.datasources`
(`List<ReportDatasourceRef>`, row above) directly. See `docs/modules/beam-runner.md`'s
`PipelineSequenceFactory` section.

---

## ProcessType — execution modes

| Value | CLI flag | Use case |
|---|---|---|
| `DATA_SOURCE_DOWNLOAD` | `--processType=DATA_SOURCE_DOWNLOAD` | Fetch raw data from APIs/files/BQ; creates LOADING checkpoint, submits the job, and **returns immediately** — no poll loop, no `waitUntilFinish()` (required by this deployment's Dataflow Flex Template launch contract; see `docs/modules/beam-runner.md`). BnC/checkpoint-finalize runs inside the Beam worker (`PostDownloadFinalizeTransform`), entirely independent of the driver JVM, which has already returned. |
| `REPORT_PROCESSING` | `--processType=REPORT_PROCESSING` | Transform downloaded data into reports. Runs entirely in the driver JVM (BQ jobs only) — no Beam pipeline involved. |
| `PIPELINE` | `--processType=PIPELINE` | Same `--reportName`/`--reportSubprocess` as `REPORT_PROCESSING` — no separate config. One call: wires the report step onto the SAME batched Dataflow job as whichever datasources the report's own `datasources[]` declares and aren't already `COMPLETED` (gated on `Wait.on()`, via `ReportFinalizeTransform`), **submits once, and returns immediately**. The report itself, and its completion email, run on a worker once every datasource branch finishes. |
| `STATUS_CHECK` | `--processType=STATUS_CHECK` | Fast, synchronous, DB-only readiness poll — reads `DaRefer` via `DataSourceStatusChecker`, never blocks or sleeps. `--reportName` set → checks a `PIPELINE` run's required datasources; blank → checks a single `DATA_SOURCE_DOWNLOAD` run. Exit `0` = ready, exit `75` = still pending (not an error), any other non-zero = terminal failure (already routed through `FailureNotifier`). **Optional diagnostic only** — `DATA_SOURCE_DOWNLOAD`/`PIPELINE` never poll internally, so this is the only way to check readiness from outside the pipeline. |

```bash
# Download raw trades from an external API
java -jar beam-runner-bundled.jar \
  --processType=DATA_SOURCE_DOWNLOAD \
  --datasourceName=trades \
  --periodId=2024-01-15 \
  --subprocessName=eod \
  --sinkType=GCS \
  --gcsSinkPath=gs://bucket/raw/

# Run the report on the downloaded data
java -jar beam-runner-bundled.jar \
  --processType=REPORT_PROCESSING \
  --sourceType=GCS \
  --gcsSourcePath=gs://bucket/raw/*.json \
  --transformChain=filter-nulls,mask-pii \
  --sinkType=BQ \
  --bqSinkTable=project:dataset.report
```

---

## Key concept: FrameworkOptions

`FrameworkOptions` is the single source of truth for all CLI flags.
Every pipeline config — process type, source, sink, transforms, DB, checkpoints, retry, calendar, email — lives here.

### Process control
```
--processType=DATA_SOURCE_DOWNLOAD
--jobRunId=etl-trades-2024-01-15-run1
```

### Data source selection (DATA_SOURCE_DOWNLOAD only)
```
--datasourceName=trades
--periodId=20240115          # IGNORED — the source needs run_details + a calendar, and its period id is
                             # calculated from the Business Date (--runDate / today in --businessTimeZone)
--subprocessName=eod
--manualOverrun=false       # explicit operator key: bypasses COMPLETED guard in DaRefer and overwrites storage.
                             # NEVER changes eligibility or calculated dates (pass the eligible --runDate).
                            # DaRefer always gets a fresh row (never overwritten); once the new
                            # run reaches COMPLETED, the superseded run's DaRec rows are deleted.
```

### Parameter BigQuery store
```
--paramBqProject=my-gcp-project
--paramBqDataset=dw
--paramStoreTable=parameter_store
```

### Checkpoint storage
```
--checkpointBqProject=my-project
--checkpointBqDataset=pipeline_metadata
--checkpointBqTable=pipeline_checkpoints
```

### Run date (REPORT_PROCESSING)
```
--runDate=2024-01-15
--businessTimeZone=UTC       # default UTC — zone for "today" (Business Date) when --runDate is unset
--businessDayOffset=0
--calendarName=NYSE          # optional, default "DEFAULT" — used by CalendarUtils
```

### Custom query parameters (DATA_SOURCE_DOWNLOAD and REPORT_PROCESSING)
```
--customParamsJson={"exchange":"NASDAQ","threshold":"10000"}
```
The CLI-supplied equivalent of a step's own `query_params_json` in `parameter_store`, for a
value that should come from the invocation itself (Airflow DAG conf, an ad-hoc CLI run) rather
than be hard-coded into stored config. Resolved by `QueryParameterResolver` alongside any
step-level `query_params_json` — on a key collision, `--customParamsJson` wins. Values may
reference `{periodStart}`/`{periodEnd}`/`{periodId}`/`{runDate}`, resolved first. Malformed JSON
or a non-object root fails the run immediately rather than silently resolving to nothing.

### Pipeline selection (PIPELINE only)

No separate flags — `PIPELINE` reuses the exact same `--reportName`/`--reportSubprocess` as
`REPORT_PROCESSING` (see above). There is no separate pipeline config to look up: the report's
own `datasources[]` (with each entry's `is_required`) already declares which datasources feed it
and which are mandatory, so `PipelineSequenceFactory` reads that directly, batches them into one
Dataflow job together with a `Wait.on()`-gated report step (`ReportFinalizeTransform`), and
submits once — the report itself, via the unchanged `ReportPipelineFactory`, runs on a worker
once every required datasource reaches `COMPLETED`, all within the one `--processType=PIPELINE`
call.

> **Source, sink, transform chain, and retry/DLQ settings** are no longer CLI flags.
> They are fetched per-datasource from `parameter_store` via `PipelineRunConfig`.
> Add a row with the appropriate keys (e.g. `source_type`, `sink_type`, `transform_chain`, etc.) to `parameter_store`.
> Per-source failure-notification email (SMTP host/port/secret, recipients) is separate — it lives
> on `SourceConfig.failureEmailConfig` (`SourceFailureEmailConfig`, `failure_email_*` keys), not on
> `PipelineRunConfig`. `--calendarName` is a whole-run CLI flag — see below.

### Global failure notification (all process types)
```
--opsFailureEmail=oncall@example.com,platform-team@example.com   # comma-separated; default empty
--opsFailureFromAddress=pipeline-alerts@example.com               # default empty
```
Last-resort recipient for `FailureNotifier`, called either from `Main`'s top-level catch
(synchronous, driver-JVM failures) or directly from `ReportFinalizeTransform`'s worker DoFn (a
`PIPELINE` failure discovered only after `main()` has already returned) — see
`docs/modules/beam-runner.md`'s `FailureNotifier` section and `CLAUDE.md` §19. Distinct from `SourceFailureEmailConfig`
(per-source) and `ReportEmailConfig` (per-report): those are used at the point of failure, when
that config is already loaded; `--opsFailureEmail` is the one address that works even when it
isn't (e.g. a bad `parameter_store` row that never let config load in the first place). Both
flags default to empty — leave unset to skip email entirely (the failure is still logged).
Requires an `EmailSendUtility` returned by `EmailSendUtilities.create()` (`beam-runner`); a no-op, not an error, if none is configured.

### Adding a new flag

1. Add a getter + setter pair in `FrameworkOptions.java` with `@Description`
2. Read it in your transform via `options.getMyNewFlag()`
3. Pass it from Airflow: `"--myNewFlag": "{{ dag_run.conf['myNewFlag'] }}"`

---

## Key concept: BeamTransform

`BeamTransform` is the interface all transforms implement. The `name()` string is
what you put in `--transformChain`. `toComposite()` returns the Beam `PTransform`
that processes the data.

```java
public final class MyTransform implements BeamTransform {

    @Override
    public String name() { return "my-transform"; }

    @Override
    public PTransform<PCollection<Row>, PCollectionTuple> toComposite(FrameworkOptions options, PipelineRunConfig runConfig) {
        return new MyComposite(runConfig.get("my_config_key", "default"));
    }

    public static final class MyComposite
            extends PTransform<PCollection<Row>, PCollectionTuple> {
        @Override
        public PCollectionTuple expand(PCollection<Row> input) {
            // ... your logic ...
            // Must output to SUCCESS_TAG and DEAD_LETTER_TAG
        }
    }
}
```

Register it by adding `new MyTransform()` to the `TransformRegistry.of(...)` list in `beam-runner`'s `PipelineFactory` (no `ServiceLoader` / `META-INF/services`).

Then use: `--transformChain=filter-nulls,my-transform,mask-pii`

---

## Serialization rules — READ BEFORE WRITING A DoFn

Beam serializes `DoFn` instances and ships them to remote workers. Violations cause
cryptic failures at runtime, not compile time. Follow these rules:

| Rule | Why |
|---|---|
| DoFns must be **named static inner classes** | Anonymous classes capture outer `this`, which may not be serializable |
| All DoFn fields must be `Serializable` | Fields are part of what gets serialized |
| Non-serializable resources (HTTP clients, DB connections) must be `transient` | They cannot be serialized; use `@Setup` to recreate them on workers |
| `TupleTag` instances must be `static final` | Beam uses object identity for tags — recreating them breaks routing |
| Use `SerializableFunction<>`, not `java.util.function.Function<>` | `Function<>` is not `Serializable` |

---

## Key concept: RetryPolicy

`RetryPolicy` controls per-element retry behaviour inside `RetryingDoFn`.
The delay is capped at **200ms** — longer delays block Beam worker threads.
For longer back-off, use a retry-topic pattern (write failed records to Pub/Sub,
re-process on a scheduled interval).

```java
// Used inside transforms that wrap operations in RetryingDoFn:
RetryPolicy policy = new ExponentialRetryPolicy(3, 100); // 3 retries, 100ms base
```

---

## Dependency direction

```
beam-core ← (no internal dependencies)
beam-io   → beam-core
beam-utils → beam-core
beam-transforms → beam-core, beam-utils
beam-runner → beam-core, beam-io, beam-transforms, beam-utils
```

`beam-core` must never depend on any sibling module.


### Request id (`context/RequestContext`)

`--jobRunId` is the one id for a run. `Main` calls `RequestContext.init(options)` first: a supplied id is kept, otherwise a UUID is generated and written back into the options, which Beam serializes to the workers. Worker entry points (`FinalizeDoFn`, `ReportRunDoFn`) call `RequestContext.attach(options)`; any code can read `RequestContext.current()`; logs get the `jobRunId` MDC key (add `%X{jobRunId}` to the log pattern); `RequestContext.labels()` gives the `job_run_id` label (lowercased/sanitised to GCP label rules) put on the Dataflow job and on BigQuery jobs. Flag: `--jobRunId`.


### Worker logging wrapper

Every DoFn `@ProcessElement` in this module calls `WorkerLogging.open(pipelineOptions)` first and `WorkerLogging.close()` in a `finally` (beam-core `context/WorkerLogging`, which attaches/clears the request id and is the single hook for a deployment's own worker-logging setup/teardown). New DoFns must follow the same shape.


### Report validations (`model/report`)

`ReportValidation` (name, one-value query, operator `= != > >= < <= BETWEEN`, `expected` literal/query/[low,high], tolerance `abs`|`pct`, optional `pass_message`/`fail_message` and `severity` `FAIL`|`WARN`), `ReportOutputConfig` gains `skipIfEmpty` (`skip_if_empty`), a `name` and its own `query` (exactly one of `input_alias`/`query`; name letters/digits/`_`, unique per report), `ReportEmailConfig.attachOutputNames` (`attach_outputs` as a list of output names; `attaches(name)`; the config load fails on an unknown name), `DateParamConfig.EMAIL` (`apply_to: ["email"]`), `ValidationCondition` (serializable tree for `email_rules[].when`: ALWAYS, PASS/FAIL, ANY_FAIL/ALL_PASS/ANY_PASS/ALL_FAIL, AND/OR/NOT), `ReportEmailRule` (when → template). `ReportConfig` carries `validations`, `emailRules`, `emailTemplates` and fails the load if a rule names an unknown validation/template, rules exist without validations, or validation names repeat. `ReportEmailConfig` gains `attachOutputs`. `ReportProcessingException.Reason.VALIDATION_FAILURE` added. Operator reference: `docs/OPERATIONS_MANUAL.md` §8.6.
