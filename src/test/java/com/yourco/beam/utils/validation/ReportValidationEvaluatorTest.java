package com.yourco.beam.utils.validation;

import com.yourco.beam.model.report.ReportEmailRule;
import com.yourco.beam.model.report.ReportValidation;
import com.yourco.beam.model.report.ReportValidation.Operator;
import com.yourco.beam.model.report.ReportValidation.ValueSource;
import com.yourco.beam.model.report.ValidationCondition;
import com.yourco.beam.model.report.ValidationCondition.Kind;
import com.yourco.beam.utils.validation.ReportValidationEvaluator.Status;
import com.yourco.beam.utils.validation.ReportValidationEvaluator.ValidationOutcome;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReportValidationEvaluatorTest {

    private static ReportValidation v(Operator op, int expectedCount, String abs, String pct) {
        List<ValueSource> expected = expectedCount == 2
            ? List.of(ValueSource.ofLiteral("1"), ValueSource.ofLiteral("2"))
            : List.of(ValueSource.ofLiteral("1"));
        return new ReportValidation("v", "SELECT 1", op, expected,
            abs == null ? null : new BigDecimal(abs), pct == null ? null : new BigDecimal(pct));
    }

    private static Status run(Operator op, String actual, String abs, String pct, String... expected) {
        return ReportValidationEvaluator.evaluate(v(op, expected.length, abs, pct), actual, java.util.Arrays.asList(expected)).status();
    }

    // ── operators ────────────────────────────────────────────────────────────

    @Test
    void numericComparisonsAreExact() {
        assertEquals(Status.PASS, run(Operator.EQ, "100.00", null, null, "100"));
        assertEquals(Status.FAIL, run(Operator.EQ, "100.01", null, null, "100"));
        assertEquals(Status.PASS, run(Operator.GE, "5", null, null, "5"));
        assertEquals(Status.FAIL, run(Operator.GT, "5", null, null, "5"));
        assertEquals(Status.PASS, run(Operator.LT, "4.99", null, null, "5"));
        assertEquals(Status.PASS, run(Operator.LE, "5", null, null, "5"));
        assertEquals(Status.PASS, run(Operator.NE, "5", null, null, "6"));
    }

    @Test
    void betweenIsInclusive() {
        assertEquals(Status.PASS, run(Operator.BETWEEN, "900", null, null, "900", "1100"));
        assertEquals(Status.PASS, run(Operator.BETWEEN, "1100", null, null, "900", "1100"));
        assertEquals(Status.FAIL, run(Operator.BETWEEN, "1100.5", null, null, "900", "1100"));
    }

    @Test
    void absoluteToleranceWidensEqualityAndGreaterEqual() {
        assertEquals(Status.PASS, run(Operator.EQ, "100.01", "0.01", null, "100"));
        assertEquals(Status.FAIL, run(Operator.EQ, "100.02", "0.01", null, "100"));
        assertEquals(Status.PASS, run(Operator.GE, "99.99", "0.01", null, "100"));
        assertEquals(Status.FAIL, run(Operator.GE, "99.98", "0.01", null, "100"));
        assertEquals(Status.PASS, run(Operator.LE, "100.01", "0.01", null, "100"));
        assertEquals(Status.FAIL, run(Operator.NE, "100.005", "0.01", null, "100"));   // within tolerance = equal
    }

    @Test
    void percentToleranceIsOfTheExpectedValue() {
        assertEquals(Status.PASS, run(Operator.EQ, "1009", null, "1", "1000"));    // 1% of 1000 = 10
        assertEquals(Status.FAIL, run(Operator.EQ, "1011", null, "1", "1000"));
    }

    // ── text and errors ──────────────────────────────────────────────────────

    @Test
    void textEqualityWorksWithoutTolerance() {
        assertEquals(Status.PASS, run(Operator.EQ, " OK ", null, null, "OK"));
        assertEquals(Status.FAIL, run(Operator.EQ, "BAD", null, null, "OK"));
        assertEquals(Status.PASS, run(Operator.NE, "BAD", null, null, "OK"));
    }

    @Test
    void textWithOrderingOrToleranceIsAnErrorNotAPass() {
        assertEquals(Status.ERROR, run(Operator.GE, "abc", null, null, "5"));
        assertEquals(Status.ERROR, run(Operator.EQ, "abc", "0.1", null, "abc"));
        assertEquals(Status.ERROR, run(Operator.GE, "1,234", null, null, "5"));        // not a plain number
    }

    @Test
    void missingValuesAreErrors() {
        assertEquals(Status.ERROR, run(Operator.GE, null, null, null, "5"));
        assertEquals(Status.ERROR, run(Operator.GE, "  ", null, null, "5"));
        assertEquals(Status.ERROR, run(Operator.GE, "5", null, null, (String) null));
    }

    @Test
    void messageNamesTheComparison() {
        ValidationOutcome r = ReportValidationEvaluator.evaluate(
            v(Operator.GE, 1, "0.01", null), "950", List.of("1000"));
        assertEquals(Status.FAIL, r.status());
        assertTrue(r.message().contains("950 >= 1000"), r.message());
        assertTrue(r.message().contains("tolerance 0.01"), r.message());
        assertEquals("1000", r.expected());
    }

    // ── config strictness ────────────────────────────────────────────────────

    @Test
    void badValidationConfigFailsAtConstruction() {
        assertThrows(IllegalArgumentException.class, () -> v(Operator.GT, 1, "1", null));     // tolerance on >
        assertThrows(IllegalArgumentException.class, () -> v(Operator.GE, 1, "1", "1"));      // abs and pct
        assertThrows(IllegalArgumentException.class, () -> v(Operator.GE, 1, "-1", null));
        assertThrows(IllegalArgumentException.class, () -> new ReportValidation("bad name", "q", Operator.EQ,
            List.of(ValueSource.ofLiteral("1")), null, null));
        assertThrows(IllegalArgumentException.class, () -> new ReportValidation("validation", "q", Operator.EQ,
            List.of(ValueSource.ofLiteral("1")), null, null));
        assertThrows(IllegalArgumentException.class, () -> new ReportValidation("n", "q", Operator.BETWEEN,
            List.of(ValueSource.ofLiteral("1")), null, null));                                // needs two
    }

    // ── conditions and rule selection ────────────────────────────────────────

    private static List<ValidationOutcome> results(boolean a, boolean b, boolean cErrored) {
        return List.of(
            new ValidationOutcome("a", a ? Status.PASS : Status.FAIL, "1", "1", "m"),
            new ValidationOutcome("b", b ? Status.PASS : Status.FAIL, "1", "1", "m"),
            new ValidationOutcome("c", cErrored ? Status.ERROR : Status.PASS, "1", "1", "m"));
    }

    private static ValidationCondition leaf(Kind k, String... names) {
        return ValidationCondition.leaf(k, List.of(names));
    }

    @Test
    void anyFailCanNameTheValidations() {
        var r = ReportValidationEvaluator.passedMap(results(true, false, false));
        assertTrue(leaf(Kind.ANY_FAIL).matches(r));                 // any of all
        assertTrue(leaf(Kind.ANY_FAIL, "b").matches(r));
        assertFalse(leaf(Kind.ANY_FAIL, "a").matches(r));
        assertTrue(leaf(Kind.FAIL, "b").matches(r));
        assertTrue(leaf(Kind.PASS, "a").matches(r));
    }

    @Test
    void anErroredValidationCountsAsFailed() {
        var r = ReportValidationEvaluator.passedMap(results(true, true, true));
        assertTrue(leaf(Kind.FAIL, "c").matches(r));
        assertFalse(leaf(Kind.ALL_PASS).matches(r));
        assertEquals(List.of("c"), ReportValidationEvaluator.failedNames(results(true, true, true)));
    }

    @Test
    void andOrNotCombineConditions() {
        var r = ReportValidationEvaluator.passedMap(results(true, false, false));   // a pass, b fail, c pass
        ValidationCondition aPassBFail = ValidationCondition.and(List.of(leaf(Kind.PASS, "a"), leaf(Kind.FAIL, "b")));
        assertTrue(aPassBFail.matches(r));
        assertFalse(ValidationCondition.and(List.of(leaf(Kind.PASS, "a"), leaf(Kind.PASS, "b"))).matches(r));
        assertTrue(ValidationCondition.or(List.of(leaf(Kind.FAIL, "a"), leaf(Kind.FAIL, "b"))).matches(r));
        assertTrue(ValidationCondition.not(leaf(Kind.FAIL, "a")).matches(r));
        assertTrue(ValidationCondition.always().matches(r));
        assertEquals(java.util.Set.of("a", "b"), aPassBFail.referencedNames());
    }

    @Test
    void conditionNeedsTwoOperandsAndKnownNames() {
        assertThrows(IllegalArgumentException.class, () -> ValidationCondition.and(List.of(leaf(Kind.PASS, "a"))));
        assertThrows(IllegalArgumentException.class, () -> leaf(Kind.PASS));
        assertThrows(IllegalStateException.class,
            () -> leaf(Kind.FAIL, "ghost").matches(Map.of("a", true)));
    }

    @Test
    void firstMatchingRuleWinsAndNullWhenNoneMatches() {
        ReportEmailRule breakRule = new ReportEmailRule("break", leaf(Kind.FAIL, "b"), "recon_break");
        ReportEmailRule okRule    = new ReportEmailRule("ok", leaf(Kind.ALL_PASS), "recon_ok");
        ReportEmailRule fallback  = new ReportEmailRule("any", ValidationCondition.always(), "generic");

        assertSame(breakRule, ReportValidationEvaluator.selectRule(
            List.of(breakRule, okRule, fallback), results(true, false, false)));
        assertSame(okRule, ReportValidationEvaluator.selectRule(
            List.of(breakRule, okRule, fallback), results(true, true, false)));
        assertSame(fallback, ReportValidationEvaluator.selectRule(
            List.of(breakRule, okRule, fallback), results(false, true, false)));
        assertNull(ReportValidationEvaluator.selectRule(List.of(breakRule), results(true, true, false)));
    }

    // ── email tokens ─────────────────────────────────────────────────────────

    @Test
    void emailTokensCarryEachResultAndASummary() {
        List<ValidationOutcome> rs = List.of(
            new ValidationOutcome("total", Status.FAIL, "950", "1000", "950 >= 1000 does not hold"),
            new ValidationOutcome("rows", Status.PASS, "10", "9 .. 11", "ok <b>"));
        Map<String, String> body = ReportValidationEvaluator.emailTokens(rs, true);
        assertEquals("950", body.get("total.actual"));
        assertEquals("FAIL", body.get("total.status"));
        assertEquals("ANY_FAIL", body.get("validation.status"));
        assertEquals("total", body.get("validation.failed"));
        assertTrue(body.get("validation.summary").contains("<br/>"));
        assertTrue(body.get("rows.message").contains("&lt;b&gt;"), "HTML-escaped in the body");
        Map<String, String> subject = ReportValidationEvaluator.emailTokens(rs, false);
        assertTrue(subject.get("validation.summary").contains("; "));
        assertTrue(subject.get("rows.message").contains("<b>"), "plain text in the subject");

        assertEquals("Break: 950 vs 1000 (total)",
            ReportValidationEvaluator.applyTokens("Break: {total.actual} vs {total.expected} ({validation.failed})", subject));
    }

    // ── custom messages, severity, table ─────────────────────────────────────

    private static ReportValidation custom(String name, Operator op, String expected, String pass, String fail,
                                           ReportValidation.Severity sev) {
        return new ReportValidation(name, "SELECT 1", op, List.of(ValueSource.ofLiteral(expected)),
            null, null, pass, fail, sev);
    }

    @Test
    void customMessagesReplaceTheGeneratedText() {
        ReportValidation v = custom("Fx_Unmatched", Operator.EQ, "0",
            "No unmatched Records found, {actual} of {expected}", "Unmatched records found: {actual}",
            ReportValidation.Severity.FAIL);
        assertEquals("No unmatched Records found, 0 of 0",
            ReportValidationEvaluator.evaluate(v, "0", List.of("0")).message());
        assertEquals("Unmatched records found: 3",
            ReportValidationEvaluator.evaluate(v, "3", List.of("0")).message());
        // an ERROR keeps its technical message, never the custom text
        assertTrue(ReportValidationEvaluator.evaluate(v, null, List.of("0")).message().contains("no value"));
        // no custom text → the generated one, as before
        assertEquals("3 = 0 does not hold",
            ReportValidationEvaluator.evaluate(v(Operator.EQ, 1, null, null), "3", List.of("0")).message());
    }

    @Test
    void warnSeverityFailsTheEmailButNotTheReport() {
        ReportValidation warn = custom("w", Operator.EQ, "0", null, null, ReportValidation.Severity.WARN);
        ReportValidation hard = custom("h", Operator.EQ, "0", null, null, ReportValidation.Severity.FAIL);
        ValidationOutcome warnFail = ReportValidationEvaluator.evaluate(warn, "2", List.of("0"));
        ValidationOutcome hardFail = ReportValidationEvaluator.evaluate(hard, "2", List.of("0"));
        ValidationOutcome pass = ReportValidationEvaluator.evaluate(warn, "0", List.of("0"));

        assertEquals(Status.FAIL, warnFail.status());
        assertTrue(ReportValidationEvaluator.anyFailed(List.of(warnFail)));   // email: counts as failed
        assertFalse(ReportValidationEvaluator.anyFatal(List.of(warnFail)));   // report: not fatal
        assertTrue(ReportValidationEvaluator.anyFatal(List.of(pass, hardFail)));
        assertFalse(ReportValidationEvaluator.anyFatal(List.of(pass)));
        // an unevaluable check is fatal even when it is WARN
        assertTrue(ReportValidationEvaluator.anyFatal(List.of(ReportValidationEvaluator.evaluate(warn, null, List.of("0")))));
        // and the email rule still sees the WARN failure
        assertEquals(Boolean.FALSE, ReportValidationEvaluator.passedMap(List.of(warnFail)).get("w"));
    }

    @Test
    void validationTableHasProcessKeyMessageAndStatusEscaped() {
        List<ValidationOutcome> rs = List.of(
            new ValidationOutcome("Fx_Matched", Status.PASS, "5", "0", "Matching Records found", false),
            new ValidationOutcome("Fx_Unmatched", Status.FAIL, "2", "0", "2 <b> unmatched", true));
        String html = ReportValidationEvaluator.emailTokens(rs, true).get("validation.table");
        assertTrue(html.startsWith("<table"));
        assertTrue(html.contains("Process Key") && html.contains("Message") && html.contains("Check Status"));
        assertTrue(html.contains(">Fx_Matched<") && html.contains(">PASS<") && html.contains(">FAIL<"));
        assertTrue(html.contains("2 &lt;b&gt; unmatched"));
        assertEquals("Fx_Matched | Matching Records found | PASS; Fx_Unmatched | 2 <b> unmatched | FAIL",
            ReportValidationEvaluator.emailTokens(rs, false).get("validation.table"));
        assertEquals("<table", ReportValidationEvaluator.applyTokens("{validation.table}",
            ReportValidationEvaluator.emailTokens(List.of(), true)).substring(0, 6));
    }
}
