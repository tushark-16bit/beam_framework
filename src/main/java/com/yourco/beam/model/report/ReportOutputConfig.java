package com.yourco.beam.model.report;

import com.yourco.beam.options.ReportOutputSinkType;

import java.io.Serializable;

/**
 * Configuration for one output produced by a report.
 *
 * <p>Stored in {@code report_output_config}. After all transformation steps have
 * been materialised, each output config drives a sink operation determined by
 * {@link #sinkType}:
 *
 * <ul>
 *   <li>{@code GCS} — BQ extract job writes the result table to GCS as CSV or JSON.
 *       Produces a file eligible for email attachment.</li>
 *   <li>{@code BQ}  — copies the result table to {@link #bqSinkTable}
 *       (e.g. a shared analytics dataset in another project).</li>
 *   <li>{@code API} — queries the result table row-by-row as JSON and POSTs
 *       the array to {@link #apiEndpoint}.</li>
 * </ul>
 *
 * <h2>BQ table schema additions ({@code report_output_config})</h2>
 * <pre>{@code
 *   sink_type          STRING,          -- GCS (default) | BQ | API
 *   -- GCS-specific
 *   output_format      STRING,          -- CSV | JSON
 *   gcs_path           STRING,          -- gs://bucket/reports/
 *   file_prefix        STRING,
 *   file_suffix        STRING,
 *   include_header     BOOL,
 *   -- BQ-specific
 *   bq_sink_table      STRING,          -- project.dataset.table
 *   -- API-specific
 *   api_endpoint       STRING,          -- https://api.example.com/reports
 *   api_method         STRING,          -- POST | PUT (default: POST)
 *   api_auth_secret_id STRING,          -- Secret Manager secret ID for Bearer token
 *   api_headers_json   STRING           -- {"X-Custom-Header": "value"}
 * }</pre>
 */
public final class ReportOutputConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String CSV  = "CSV";
    public static final String JSON = "JSON";

    public final int                 outputOrder;
    /** Alias (datasource alias or transform step output alias) whose table to export. */
    public final String              inputAlias;
    public final ReportOutputSinkType sinkType;

    // ── GCS sink fields ───────────────────────────────────────────────────────
    public final String  outputFormat;
    /** GCS directory path, e.g. {@code gs://bucket/reports/daily/}. */
    public final String  gcsPath;
    public final String  filePrefix;
    public final String  fileSuffix;
    public final boolean includeHeader;

    // ── BQ sink fields ────────────────────────────────────────────────────────
    /** Destination BQ table for BQ sink: {@code project.dataset.table}. */
    public final String  bqSinkTable;

    // ── API sink fields ───────────────────────────────────────────────────────
    /** Target HTTP endpoint for API sink. */
    public final String  apiEndpoint;
    /** HTTP method: POST or PUT. Defaults to POST. */
    public final String  apiMethod;
    /** Secret Manager secret ID for the Bearer token. Never the raw token. */
    public final String  apiAuthSecretId;
    /** Additional headers as a JSON map: {@code {"X-Key":"value"}}. */
    public final String  apiHeadersJson;
    /** Optional {@code name}: what an email template's {@code attach_outputs} list refers to. Unique within a report. */
    public final String  name;
    /** Optional {@code query}: SQL run to produce this output's rows (instead of reading {@link #inputAlias}). */
    public final String  query;
    /** {@code skip_if_empty}: write nothing (no file, no RptOutput row, no attachment) when the input alias has no rows. */
    public final boolean skipIfEmpty;

    public ReportOutputConfig(int outputOrder, String inputAlias, ReportOutputSinkType sinkType,
                              String outputFormat, String gcsPath, String filePrefix,
                              String fileSuffix, boolean includeHeader,
                              String bqSinkTable,
                              String apiEndpoint, String apiMethod,
                              String apiAuthSecretId, String apiHeadersJson) {
        this(outputOrder, inputAlias, sinkType, outputFormat, gcsPath, filePrefix, fileSuffix,
             includeHeader, bqSinkTable, apiEndpoint, apiMethod, apiAuthSecretId, apiHeadersJson, false);
    }

    public ReportOutputConfig(int outputOrder, String inputAlias, ReportOutputSinkType sinkType,
                              String outputFormat, String gcsPath, String filePrefix,
                              String fileSuffix, boolean includeHeader,
                              String bqSinkTable,
                              String apiEndpoint, String apiMethod,
                              String apiAuthSecretId, String apiHeadersJson,
                              boolean skipIfEmpty) {
        this(null, null, outputOrder, inputAlias, sinkType, outputFormat, gcsPath, filePrefix, fileSuffix,
             includeHeader, bqSinkTable, apiEndpoint, apiMethod, apiAuthSecretId, apiHeadersJson, skipIfEmpty);
    }

    /**
     * @param name  optional output name (letters, digits, {@code _}); referenced by an email template's {@code attach_outputs}
     * @param query optional SQL producing the output's rows; give exactly one of {@code query} and {@code inputAlias}
     */
    public ReportOutputConfig(String name, String query,
                              int outputOrder, String inputAlias, ReportOutputSinkType sinkType,
                              String outputFormat, String gcsPath, String filePrefix,
                              String fileSuffix, boolean includeHeader,
                              String bqSinkTable,
                              String apiEndpoint, String apiMethod,
                              String apiAuthSecretId, String apiHeadersJson,
                              boolean skipIfEmpty) {
        boolean hasAlias = inputAlias != null && !inputAlias.isBlank();
        boolean hasQuery = query != null && !query.isBlank();
        String label = name != null ? "'" + name + "'" : "#" + outputOrder;
        if (hasAlias == hasQuery) {
            throw new IllegalArgumentException("output " + label + (hasAlias
                ? " has both input_alias and query — give one" : " needs input_alias or query"));
        }
        if (name != null && !name.matches("[A-Za-z][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException("output name '" + name
                + "' must be letters, digits and underscores, starting with a letter");
        }
        this.name           = name;
        this.query          = hasQuery ? query : null;
        this.skipIfEmpty    = skipIfEmpty;
        this.outputOrder    = outputOrder;
        this.inputAlias     = hasAlias ? inputAlias : null;
        this.sinkType       = sinkType != null ? sinkType : ReportOutputSinkType.GCS;
        this.outputFormat   = outputFormat;
        this.gcsPath        = gcsPath;
        this.filePrefix     = filePrefix != null ? filePrefix : "";
        this.fileSuffix     = fileSuffix != null ? fileSuffix : "";
        this.includeHeader  = includeHeader;
        this.bqSinkTable    = bqSinkTable;
        this.apiEndpoint    = apiEndpoint;
        this.apiMethod      = apiMethod != null ? apiMethod : "POST";
        this.apiAuthSecretId = apiAuthSecretId;
        this.apiHeadersJson  = apiHeadersJson;
    }

    public boolean isCsv()  { return CSV.equalsIgnoreCase(outputFormat); }
    public boolean isJson() { return JSON.equalsIgnoreCase(outputFormat); }
}
