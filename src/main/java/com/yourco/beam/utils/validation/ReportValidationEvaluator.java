package com.yourco.beam.utils.validation;

import com.yourco.beam.model.report.ReportEmailRule;
import com.yourco.beam.model.report.ReportValidation;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Pure rules for a report's post-validation step: compare a validation's actual value with its
 * expected value, pick the email rule for the outcomes, and build the email tokens. No BigQuery
 * and no logging here, so it is unit-tested directly.
 *
 * <p>Comparison: numbers are compared as {@link BigDecimal} (exact). {@code =} / {@code !=} fall
 * back to a trimmed text comparison when either side is not a number; every other operator needs
 * numbers. Tolerance ({@code abs}, or {@code pct} of the expected value) widens the pass region:
 * <pre>
 *   =        |actual − e| ≤ tol          !=   |actual − e| &gt; tol
 *   &gt;=       actual ≥ e − tol            &lt;=   actual ≤ e + tol
 *   BETWEEN  low − tol ≤ actual ≤ high + tol
 * </pre>
 * Anything that cannot be evaluated (NULL, no row, non-numeric where a number is needed) is
 * {@link Status#ERROR} — never a pass.
 */
public final class ReportValidationEvaluator {

    private ReportValidationEvaluator() {}

    public enum Status { PASS, FAIL, ERROR }

    public record ValidationOutcome(String name, Status status, String actual, String expected, String message) {
        public boolean passed() { return status == Status.PASS; }
    }

    // ── comparison ───────────────────────────────────────────────────────────

    /** @param expectedValues one value, or {@code [low, high]} for BETWEEN */
    public static ValidationOutcome evaluate(ReportValidation v, String actual, List<String> expectedValues) {
        String expectedText = expectedValues.size() == 2
            ? expectedValues.get(0) + " .. " + expectedValues.get(1) : expectedValues.get(0);
        if (actual == null || actual.isBlank()) {
            return new ValidationOutcome(v.name, Status.ERROR, actual, expectedText,
                "the validation query returned no value (no rows, or NULL)");
        }
        for (String e : expectedValues) {
            if (e == null || e.isBlank()) {
                return new ValidationOutcome(v.name, Status.ERROR, actual, expectedText,
                    "the expected value is empty (no rows, or NULL)");
            }
        }

        BigDecimal a = number(actual);
        List<BigDecimal> e = expectedValues.stream().map(ReportValidationEvaluator::number).toList();
        boolean numeric = a != null && e.stream().noneMatch(java.util.Objects::isNull);

        boolean pass;
        if (!numeric) {
            if ((v.operator != ReportValidation.Operator.EQ && v.operator != ReportValidation.Operator.NE)
                || v.hasTolerance()) {
                return new ValidationOutcome(v.name, Status.ERROR, actual, expectedText,
                    "not numeric: actual '" + actual + "', expected '" + expectedText + "' — operator "
                    + v.operator.symbol + (v.hasTolerance() ? " with a tolerance" : "") + " needs numbers");
            }
            boolean same = actual.trim().equals(expectedValues.get(0).trim());
            pass = v.operator == ReportValidation.Operator.EQ ? same : !same;
        } else {
            pass = compareNumbers(v, a, e);
        }

        String shown = actual + " " + v.operator.symbol + " " + expectedText
            + (v.hasTolerance() ? " (tolerance " + toleranceText(v) + ")" : "");
        return new ValidationOutcome(v.name, pass ? Status.PASS : Status.FAIL, actual, expectedText,
            shown + (pass ? " holds" : " does not hold"));
    }

    public static ValidationOutcome error(String name, String message) {
        return new ValidationOutcome(name, Status.ERROR, null, null, message);
    }

    private static boolean compareNumbers(ReportValidation v, BigDecimal a, List<BigDecimal> e) {
        return switch (v.operator) {
            case EQ      -> a.subtract(e.get(0)).abs().compareTo(tol(v, e.get(0))) <= 0;
            case NE      -> a.subtract(e.get(0)).abs().compareTo(tol(v, e.get(0))) > 0;
            case GT      -> a.compareTo(e.get(0)) > 0;
            case GE      -> a.compareTo(e.get(0).subtract(tol(v, e.get(0)))) >= 0;
            case LT      -> a.compareTo(e.get(0)) < 0;
            case LE      -> a.compareTo(e.get(0).add(tol(v, e.get(0)))) <= 0;
            case BETWEEN -> a.compareTo(e.get(0).subtract(tol(v, e.get(0)))) >= 0
                         && a.compareTo(e.get(1).add(tol(v, e.get(1)))) <= 0;
        };
    }

    private static BigDecimal tol(ReportValidation v, BigDecimal expected) {
        if (v.toleranceAbs != null) return v.toleranceAbs;
        if (v.tolerancePct != null) {
            return expected.abs().multiply(v.tolerancePct).divide(BigDecimal.valueOf(100));
        }
        return BigDecimal.ZERO;
    }

    private static String toleranceText(ReportValidation v) {
        return v.toleranceAbs != null ? v.toleranceAbs.toPlainString() : v.tolerancePct.toPlainString() + "%";
    }

    private static BigDecimal number(String text) {
        try {
            return new BigDecimal(text.trim());
        } catch (NumberFormatException | NullPointerException ex) {
            return null;
        }
    }

    // ── outcomes → email rule ────────────────────────────────────────────────

    public static Map<String, Boolean> passedMap(List<ValidationOutcome> results) {
        Map<String, Boolean> m = new LinkedHashMap<>();
        for (ValidationOutcome r : results) m.put(r.name(), r.passed());
        return m;
    }

    /** First rule whose condition matches, or null when none does. */
    public static ReportEmailRule selectRule(List<ReportEmailRule> rules, List<ValidationOutcome> results) {
        Map<String, Boolean> passed = passedMap(results);
        for (ReportEmailRule rule : rules) {
            if (rule.when.matches(passed)) return rule;
        }
        return null;
    }

    public static boolean anyFailed(List<ValidationOutcome> results) {
        return results.stream().anyMatch(r -> !r.passed());
    }

    public static List<String> failedNames(List<ValidationOutcome> results) {
        return results.stream().filter(r -> !r.passed()).map(ValidationOutcome::name).toList();
    }

    // ── email tokens ─────────────────────────────────────────────────────────

    /**
     * Tokens for an email template: {@code {name.actual}}, {@code {name.expected}},
     * {@code {name.status}}, {@code {name.message}} per validation, plus {@code {validation.status}}
     * ({@code ALL_PASS} / {@code ANY_FAIL}), {@code {validation.failed}} (comma list) and
     * {@code {validation.summary}} (one line per validation).
     *
     * @param html true for the body (values HTML-escaped, summary lines joined by {@code <br/>});
     *             false for the subject (plain text, lines joined by "; ")
     */
    public static Map<String, String> emailTokens(List<ValidationOutcome> results, boolean html) {
        Map<String, String> t = new LinkedHashMap<>();
        for (ValidationOutcome r : results) {
            t.put(r.name() + ".actual",   esc(r.actual(), html));
            t.put(r.name() + ".expected", esc(r.expected(), html));
            t.put(r.name() + ".status",   r.status().name());
            t.put(r.name() + ".message",  esc(r.message(), html));
        }
        t.put("validation.status", anyFailed(results) ? "ANY_FAIL" : "ALL_PASS");
        t.put("validation.failed", String.join(", ", failedNames(results)));
        t.put("validation.summary", results.stream()
            .map(r -> r.name() + ": " + r.status() + " — " + esc(r.message(), html))
            .collect(Collectors.joining(html ? "<br/>" : "; ")));
        return t;
    }

    /** Replaces every {@code {key}} in {@code template} with its token value. */
    public static String applyTokens(String template, Map<String, String> tokens) {
        if (template == null) return "";
        String out = template;
        for (Map.Entry<String, String> e : tokens.entrySet()) {
            out = out.replace("{" + e.getKey() + "}", e.getValue() == null ? "" : e.getValue());
        }
        return out;
    }

    private static String esc(String s, boolean html) {
        if (s == null) return "";
        if (!html) return s;
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
