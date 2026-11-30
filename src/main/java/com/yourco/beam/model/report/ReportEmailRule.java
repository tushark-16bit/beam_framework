package com.yourco.beam.model.report;

import java.io.Serializable;

/**
 * One entry of {@code email_rules}: when {@link #when} matches the validation outcomes, send the
 * email described by {@code email_templates[template]}. Rules are tried in order; the first match wins.
 */
public final class ReportEmailRule implements Serializable {

    private static final long serialVersionUID = 1L;

    public final String name;
    public final ValidationCondition when;
    public final String template;

    public ReportEmailRule(String name, ValidationCondition when, String template) {
        if (when == null) throw new IllegalArgumentException("email rule '" + name + "' has no 'when'");
        if (template == null || template.isBlank()) {
            throw new IllegalArgumentException("email rule '" + name + "' has no 'template'");
        }
        this.name     = name;
        this.when     = when;
        this.template = template;
    }
}
