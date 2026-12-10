package com.yourco.beam.model.email;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;

/**
 * Email delivery settings for a report.
 *
 * <p>Stored in {@code report_email_config}. After all outputs are exported to GCS,
 * the email is sent with each output file as an attachment.
 *
 * <h2>Template tokens</h2>
 * {@code subjectTemplate} and {@code bodyTemplate} support:
 * <ul>
 *   <li>{@code {reportName}} — the report name</li>
 *   <li>{@code {reportSubprocess}} — the subprocess name</li>
 *   <li>{@code {periodId}} — the period identifier</li>
 *   <li>{@code {periodStart}} — period start date</li>
 *   <li>{@code {periodEnd}} — period end date</li>
 *   <li>{@code {runDate}} — the pipeline run date</li>
 * </ul>
 */
public final class ReportEmailConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    public final List<String> toList;
    public final List<String> ccList;
    /** Subject line with optional template tokens. */
    public final String subjectTemplate;
    /** Email body with optional template tokens. */
    public final String bodyTemplate;
    /** Sender address, from {@code from_address} — same key convention as {@link SourceFailureEmailConfig}. */
    public final String fromAddress;
    /** Whether this email should be sent encrypted, from {@code encrypted} (default {@code false}). */
    public final boolean encrypted;
    /** Whether the report's GCS outputs are attached. Default true. With a name list, true when it is non-empty. */
    public final boolean attachOutputs;
    /**
     * {@code attach_outputs} given as a list of output names: only those outputs are attached.
     * Null when {@code attach_outputs} was a plain true/false.
     */
    public final List<String> attachOutputNames;

    public ReportEmailConfig(List<String> toList, List<String> ccList,
                             String subjectTemplate, String bodyTemplate,
                             String fromAddress, boolean encrypted) {
        this(toList, ccList, subjectTemplate, bodyTemplate, fromAddress, encrypted, true);
    }

    public ReportEmailConfig(List<String> toList, List<String> ccList,
                             String subjectTemplate, String bodyTemplate,
                             String fromAddress, boolean encrypted, boolean attachOutputs) {
        this(toList, ccList, subjectTemplate, bodyTemplate, fromAddress, encrypted, attachOutputs, null);
    }

    public ReportEmailConfig(List<String> toList, List<String> ccList,
                             String subjectTemplate, String bodyTemplate,
                             String fromAddress, boolean encrypted, boolean attachOutputs,
                             List<String> attachOutputNames) {
        this.toList          = Collections.unmodifiableList(toList);
        this.ccList          = ccList != null ? Collections.unmodifiableList(ccList)
                                              : Collections.emptyList();
        this.subjectTemplate = subjectTemplate != null ? subjectTemplate : "";
        this.bodyTemplate    = bodyTemplate    != null ? bodyTemplate    : "";
        this.fromAddress     = fromAddress;
        this.encrypted       = encrypted;
        this.attachOutputNames = attachOutputNames != null
                                 ? Collections.unmodifiableList(attachOutputNames) : null;
        this.attachOutputs   = this.attachOutputNames != null ? !this.attachOutputNames.isEmpty() : attachOutputs;
    }

    /** Whether the output with this name (may be null = unnamed) goes in this email. */
    public boolean attaches(String outputName) {
        if (attachOutputNames != null) {
            return outputName != null && attachOutputNames.contains(outputName);
        }
        return attachOutputs;
    }
}
