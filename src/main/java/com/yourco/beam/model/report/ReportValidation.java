package com.yourco.beam.model.report;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * One post-report check from the report config's {@code validations} array: run a query, compare
 * its single value with an expected value (a literal or another query) using an operator.
 *
 * <pre>{@code
 * {"name": "total_matches", "query": "SELECT SUM(total) FROM {summary}",
 *  "operator": ">=", "expected": 1000000, "tolerance": {"abs": 0.01}}
 *
 * {"name": "ties_to_source", "query": "SELECT SUM(total) FROM {summary}",
 *  "operator": "=", "expected": {"query": "SELECT SUM(amt) FROM `p.d.control`"}, "tolerance": {"pct": 0.1}}
 *
 * {"name": "row_count", "query": "SELECT COUNT(*) FROM {summary}",
 *  "operator": "BETWEEN", "expected": [900, {"query": "SELECT MAX_ROWS FROM `p.d.limits`"}]}
 * }</pre>
 *
 * Strict at construction: a bad name/operator/expected shape/tolerance throws
 * {@link IllegalArgumentException}, so the report config fails to load instead of misbehaving at run time.
 */
public final class ReportValidation implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Pattern NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");

    public enum Operator {
        EQ("="), NE("!="), GT(">"), GE(">="), LT("<"), LE("<="), BETWEEN("BETWEEN");

        public final String symbol;
        Operator(String symbol) { this.symbol = symbol; }

        /** Accepts the symbol ({@code >=}) or the name ({@code GE}), case-insensitive. */
        public static Operator parse(String text) {
            if (text == null || text.isBlank()) {
                throw new IllegalArgumentException("validation operator is missing");
            }
            String t = text.trim();
            for (Operator o : values()) {
                if (o.symbol.equals(t) || o.name().equals(t.toUpperCase(Locale.ROOT))) return o;
            }
            if (t.equals("==")) return EQ;
            if (t.equals("<>")) return NE;
            throw new IllegalArgumentException("Unknown validation operator '" + text
                + "' — expected =, !=, >, >=, <, <= or BETWEEN");
        }
    }

    /**
     * What a failed (not errored) check does to the report. {@code FAIL} (default) fails the report
     * after the email is sent; {@code WARN} still counts as failed for the email (table, rule
     * selection) but the report finishes {@code COMPLETED}. A check that cannot be evaluated
     * (ERROR) always fails the report, whatever the severity.
     */
    public enum Severity {
        FAIL, WARN;

        public static Severity parse(String text) {
            if (text == null || text.isBlank()) return FAIL;
            try {
                return valueOf(text.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Unknown validation severity '" + text + "' — expected FAIL or WARN");
            }
        }
    }

    /** An expected value: a literal (tokens allowed) or a query returning one value. */
    public static final class ValueSource implements Serializable {
        private static final long serialVersionUID = 1L;
        public final String literal;
        public final String query;

        private ValueSource(String literal, String query) {
            this.literal = literal;
            this.query   = query;
        }
        public static ValueSource ofLiteral(String literal) { return new ValueSource(literal, null); }
        public static ValueSource ofQuery(String query)     { return new ValueSource(null, query); }
        public boolean isQuery() { return query != null; }
    }

    public final String name;
    public final String query;
    public final Operator operator;
    /** One value, or two ({@code [low, high]}) for {@link Operator#BETWEEN}. */
    public final List<ValueSource> expected;
    /** Absolute tolerance, or null. */
    public final BigDecimal toleranceAbs;
    /** Tolerance as a percentage of the expected value, or null. */
    public final BigDecimal tolerancePct;
    /** Text shown in the email for a PASS / FAIL ({@code {actual}} and {@code {expected}} allowed), or null for the generated text. */
    public final String passMessage;
    public final String failMessage;
    public final Severity severity;

    public ReportValidation(String name, String query, Operator operator, List<ValueSource> expected,
                            BigDecimal toleranceAbs, BigDecimal tolerancePct) {
        this(name, query, operator, expected, toleranceAbs, tolerancePct, null, null, Severity.FAIL);
    }

    public ReportValidation(String name, String query, Operator operator, List<ValueSource> expected,
                            BigDecimal toleranceAbs, BigDecimal tolerancePct,
                            String passMessage, String failMessage, Severity severity) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("validation name '" + name
                + "' must be letters, digits and underscores, starting with a letter");
        }
        if (name.equals("validation")) {
            throw new IllegalArgumentException("validation name 'validation' is reserved (used by email tokens)");
        }
        if (query == null || query.isBlank()) {
            throw new IllegalArgumentException("validation '" + name + "' has no query");
        }
        if (operator == null) {
            throw new IllegalArgumentException("validation '" + name + "' has no operator");
        }
        int want = operator == Operator.BETWEEN ? 2 : 1;
        if (expected == null || expected.size() != want) {
            throw new IllegalArgumentException("validation '" + name + "': operator " + operator.symbol
                + (want == 2 ? " needs expected as [low, high]" : " needs a single expected value"));
        }
        if (toleranceAbs != null && tolerancePct != null) {
            throw new IllegalArgumentException("validation '" + name + "': give tolerance as abs or pct, not both");
        }
        if ((toleranceAbs != null && toleranceAbs.signum() < 0)
            || (tolerancePct != null && tolerancePct.signum() < 0)) {
            throw new IllegalArgumentException("validation '" + name + "': tolerance must not be negative");
        }
        if ((toleranceAbs != null || tolerancePct != null)
            && (operator == Operator.GT || operator == Operator.LT)) {
            throw new IllegalArgumentException("validation '" + name + "': tolerance does not apply to "
                + operator.symbol + " — use >= / <= or BETWEEN");
        }
        this.name         = name;
        this.query        = query;
        this.operator     = operator;
        this.expected     = Collections.unmodifiableList(expected);
        this.toleranceAbs = toleranceAbs;
        this.tolerancePct = tolerancePct;
        this.passMessage  = passMessage == null || passMessage.isBlank() ? null : passMessage;
        this.failMessage  = failMessage == null || failMessage.isBlank() ? null : failMessage;
        this.severity     = severity != null ? severity : Severity.FAIL;
    }

    public boolean isWarnOnly() { return severity == Severity.WARN; }

    public boolean hasTolerance() { return toleranceAbs != null || tolerancePct != null; }
}
