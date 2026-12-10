package com.yourco.beam.model.report;

import com.yourco.beam.model.email.ReportEmailConfig;
import com.yourco.beam.model.query.DateParamConfig;
import com.yourco.beam.model.schedule.RunScheduleConfig;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Complete configuration for one report run, assembled from the six BigQuery
 * config tables by {@code BigQueryReportRepository}.
 *
 * <h2>Execution order inside ReportPipelineFactory</h2>
 * <ol>
 *   <li>Period lookup — resolve {@code PerId} via {@code MSTR_Per}</li>
 *   <li>Create DaRefer row with {@code StaCd=LOADING}</li>
 *   <li>Preprocessing steps ({@link #preprocessingSteps}) — in {@code step_order} order</li>
 *   <li>Datasource availability check ({@link #datasources}) — fail fast if any required
 *       datasource has no {@code StaCd=COMPLETED} DaRefer row for this {@code PerId}</li>
 *   <li>Alias registry built: {@link ReportDatasourceRef#transformAlias} →
 *       {@code SELECT RowDaJsonTx FROM DaRec WHERE DaId = X} subquery</li>
 *   <li>Transformation chain ({@link #transformSteps}) — BQ jobs in {@code step_order} order;
 *       each result materialised to a BQ table and registered under its {@code outputAlias}</li>
 *   <li>Write final result to per-report BQ table ({@link #outputBqTable}) if configured</li>
 *   <li>Output routing ({@link #outputConfigs}) — each config dispatches to GCS, BQ, or API sink;
 *       one RptOutput row written per output step</li>
 *   <li>Email ({@link #emailConfig}) — sent only if configured; GCS outputs attached, others noted in body</li>
 *   <li>DaRefer updated to {@code StaCd=COMPLETED} (or {@code FAILED} on error)</li>
 * </ol>
 *
 * <h2>Source</h2>
 * Assembled from a single {@code parameter_store} row whose {@code parameters_val_json}
 * contains a nested JSON blob with keys: {@code override_key}, {@code datasources},
 * {@code preprocessing}, {@code transforms}, {@code outputs}, {@code email},
 * {@code output_bq_table}, {@code output_bq_input_alias}.
 * Lookup key: (parameter_group_name=parentId, parameter_data_source=reportSubprocess,
 * parameter_name=reportName).
 */
public final class ReportConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    public final String reportName;
    public final String reportSubprocess;
    public final int    periodId;
    /**
     * When true, run even if a {@code COMPLETED} status row already exists for this
     * report + period. Acts like {@code --manualOverrun} but for reports.
     */
    public final boolean overrideKey;

    public final List<ReportDatasourceRef>    datasources;
    public final List<ReportPreprocessingStep> preprocessingSteps;
    public final List<ReportTransformStep>     transformSteps;
    public final List<ReportOutputConfig>      outputConfigs;
    /** Null if no email is configured for this report. */
    public final ReportEmailConfig emailConfig;

    /**
     * Dedicated BQ output table for this report's final result.
     * Replaces the generic {@code COM_CmnRptDtl} common table: each report
     * writes to its own table named here (e.g. {@code project.dataset.daily_trades_report}).
     * Null if no BQ table output is needed.
     */
    public final String outputBqTable;

    /**
     * Alias (from the alias registry after transforms) whose result is written to
     * {@link #outputBqTable}. When null or blank, defaults to the last transform step's
     * {@code outputAlias}, or the first datasource alias if no transforms exist.
     */
    public final String outputBqInputAlias;

    /**
     * Optional run-scheduling config for the report itself, from a nested {@code run_details}
     * object in the report's {@code parameters_val_json} — same fields as a source's
     * {@code run_details_json}, except the run-window start is read from {@code freqDtl} (BAU
     * naming for reports). Never null; {@link RunScheduleConfig#none()} when absent. Evaluated by
     * {@code RunDateCalculator.evaluateReport()}.
     */
    public final RunScheduleConfig runScheduleConfig;

    /**
     * Operator-configured date/period query parameters ({@code date_params} in the report's
     * {@code parameters_val_json}); resolved in the preprocessing and transform queries, each
     * optionally limited to named steps ({@code apply_to}). Never null.
     */
    public final List<DateParamConfig> dateParams;

    /** Post-report checks ({@code validations}); empty when none. Any failure fails the report. */
    public final List<ReportValidation> validations;
    /** Which email template to send for which validation outcome ({@code email_rules}); first match wins. */
    public final List<ReportEmailRule> emailRules;
    /** Named email variants ({@code email_templates}) the rules choose from. */
    public final Map<String, ReportEmailConfig> emailTemplates;

    public ReportConfig(String reportName, String reportSubprocess, int periodId,
                        boolean overrideKey,
                        List<ReportDatasourceRef>    datasources,
                        List<ReportPreprocessingStep> preprocessingSteps,
                        List<ReportTransformStep>    transformSteps,
                        List<ReportOutputConfig>     outputConfigs,
                        ReportEmailConfig            emailConfig,
                        String                       outputBqTable,
                        String                       outputBqInputAlias,
                        RunScheduleConfig            runScheduleConfig) {
        this(reportName, reportSubprocess, periodId, overrideKey, datasources, preprocessingSteps,
             transformSteps, outputConfigs, emailConfig, outputBqTable, outputBqInputAlias,
             runScheduleConfig, null);
    }

    public ReportConfig(String reportName, String reportSubprocess, int periodId,
                        boolean overrideKey,
                        List<ReportDatasourceRef>    datasources,
                        List<ReportPreprocessingStep> preprocessingSteps,
                        List<ReportTransformStep>    transformSteps,
                        List<ReportOutputConfig>     outputConfigs,
                        ReportEmailConfig            emailConfig,
                        String                       outputBqTable,
                        String                       outputBqInputAlias,
                        RunScheduleConfig            runScheduleConfig,
                        List<DateParamConfig>        dateParams) {
        this(reportName, reportSubprocess, periodId, overrideKey, datasources, preprocessingSteps,
             transformSteps, outputConfigs, emailConfig, outputBqTable, outputBqInputAlias,
             runScheduleConfig, dateParams, null, null, null);
    }

    public ReportConfig(String reportName, String reportSubprocess, int periodId,
                        boolean overrideKey,
                        List<ReportDatasourceRef>    datasources,
                        List<ReportPreprocessingStep> preprocessingSteps,
                        List<ReportTransformStep>    transformSteps,
                        List<ReportOutputConfig>     outputConfigs,
                        ReportEmailConfig            emailConfig,
                        String                       outputBqTable,
                        String                       outputBqInputAlias,
                        RunScheduleConfig            runScheduleConfig,
                        List<DateParamConfig>        dateParams,
                        List<ReportValidation>       validations,
                        List<ReportEmailRule>        emailRules,
                        Map<String, ReportEmailConfig> emailTemplates) {
        this.reportName         = reportName;
        this.reportSubprocess   = reportSubprocess;
        this.periodId           = periodId;
        this.overrideKey        = overrideKey;
        this.datasources        = Collections.unmodifiableList(datasources);
        this.preprocessingSteps = Collections.unmodifiableList(preprocessingSteps);
        this.transformSteps     = Collections.unmodifiableList(transformSteps);
        this.outputConfigs      = Collections.unmodifiableList(outputConfigs);
        this.emailConfig        = emailConfig;
        this.outputBqTable      = outputBqTable;
        this.outputBqInputAlias = outputBqInputAlias;
        this.runScheduleConfig  = runScheduleConfig != null ? runScheduleConfig : RunScheduleConfig.none();
        this.dateParams         = dateParams != null
                                  ? Collections.unmodifiableList(new java.util.ArrayList<>(dateParams))
                                  : Collections.emptyList();
        this.validations        = validations != null ? List.copyOf(validations) : List.of();
        this.emailRules         = emailRules != null ? List.copyOf(emailRules) : List.of();
        this.emailTemplates     = emailTemplates != null
                                  ? Collections.unmodifiableMap(new LinkedHashMap<>(emailTemplates)) : Map.of();
        checkValidationWiring();
        checkOutputNames();
    }

    /** Fails the config load if validations, rules and templates do not line up. */
    private void checkValidationWiring() {
        java.util.Set<String> names = new java.util.LinkedHashSet<>();
        for (ReportValidation v : validations) {
            if (!names.add(v.name)) {
                throw new IllegalArgumentException("duplicate validation name '" + v.name + "' in report " + reportName);
            }
        }
        if (!emailRules.isEmpty() && validations.isEmpty()) {
            throw new IllegalArgumentException("email_rules are set but the report has no validations");
        }
        for (ReportEmailRule rule : emailRules) {
            for (String n : rule.when.referencedNames()) {
                if (!names.contains(n)) {
                    throw new IllegalArgumentException("email rule '" + rule.name
                        + "' refers to unknown validation '" + n + "' (defined: " + names + ")");
                }
            }
            if (!emailTemplates.containsKey(rule.template)) {
                throw new IllegalArgumentException("email rule '" + rule.name
                    + "' uses unknown template '" + rule.template + "' (defined: " + emailTemplates.keySet() + ")");
            }
        }
    }

    /** Output names are unique, and every {@code attach_outputs} name list refers to a defined output. */
    private void checkOutputNames() {
        java.util.Set<String> names = new java.util.LinkedHashSet<>();
        for (ReportOutputConfig o : outputConfigs) {
            if (o.name != null && !names.add(o.name)) {
                throw new IllegalArgumentException("duplicate output name '" + o.name + "' in report " + reportName);
            }
        }
        java.util.Map<String, ReportEmailConfig> all = new LinkedHashMap<>();
        if (emailConfig != null) all.put("email", emailConfig);
        emailTemplates.forEach((k, v) -> all.put("email_templates." + k, v));
        all.forEach((where, email) -> {
            if (email.attachOutputNames == null) return;
            for (String n : email.attachOutputNames) {
                if (!names.contains(n)) {
                    throw new IllegalArgumentException(where + ".attach_outputs names unknown output '" + n
                        + "' (named outputs: " + names + ")");
                }
            }
        });
    }

    public boolean hasPreprocessing()   { return !preprocessingSteps.isEmpty(); }
    public boolean hasTransforms()      { return !transformSteps.isEmpty(); }
    public boolean hasEmail()           { return emailConfig != null && !emailConfig.toList.isEmpty(); }
    public boolean hasValidations()     { return !validations.isEmpty(); }
    public boolean hasOutputBqTable()   { return outputBqTable != null && !outputBqTable.isBlank(); }
}
