package com.yourco.beam.io.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yourco.beam.model.email.ReportEmailConfig;
import com.yourco.beam.model.query.DateParamConfig;
import com.yourco.beam.model.report.ReportConfig;
import com.yourco.beam.model.report.ReportEmailRule;
import com.yourco.beam.model.report.ReportValidation;
import com.yourco.beam.model.report.ValidationCondition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Parsing and wiring checks for validations / email_rules / email_templates. */
class ReportValidationParserTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static JsonNode j(String json) {
        try { return JSON.readTree(json); } catch (Exception e) { throw new RuntimeException(e); }
    }

    // ── validations ──────────────────────────────────────────────────────────

    @Test
    void parsesLiteralQueryAndBetweenExpectations() {
        List<ReportValidation> vs = ReportValidationParser.parseValidations(j("""
            [{"name":"a","query":"SELECT 1","operator":">=","expected":1000000,"tolerance":{"abs":0.01}},
             {"name":"b","query":"SELECT 2","operator":"=","expected":{"query":"SELECT 3"},"tolerance":{"pct":0.5}},
             {"name":"c","query":"SELECT 4","operator":"BETWEEN","expected":[900,{"query":"SELECT 5"}]},
             {"name":"d","query":"SELECT 6","operator":"EQ","expected":"{controlTotal}"}]"""));
        assertEquals(4, vs.size());
        assertEquals(ReportValidation.Operator.GE, vs.get(0).operator);
        assertEquals("1000000", vs.get(0).expected.get(0).literal);
        assertTrue(vs.get(1).expected.get(0).isQuery());
        assertEquals("0.5", vs.get(1).tolerancePct.toPlainString());
        assertEquals(2, vs.get(2).expected.size());
        assertTrue(vs.get(2).expected.get(1).isQuery());
        assertEquals("{controlTotal}", vs.get(3).expected.get(0).literal);
    }

    @Test
    void absentBlockMeansNoValidations() {
        assertTrue(ReportValidationParser.parseValidations(j("{}").path("validations")).isEmpty());
    }

    @Test
    void badValidationsFailTheLoadWithAMessage() {
        String[] bad = {
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"~\",\"expected\":1}]",
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\">\",\"expected\":1,\"tolerance\":{\"abs\":1}}]",
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\"}]",
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"BETWEEN\",\"expected\":1}]",
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\",\"expected\":{\"sql\":\"x\"}}]",
            "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\",\"expected\":1,\"tolerance\":{\"abs\":\"x\"}}]",
            "{\"not\":\"an array\"}"
        };
        for (String b : bad) {
            assertThrows(IllegalArgumentException.class,
                () -> ReportValidationParser.parseValidations(j(b)), b);
        }
    }

    // ── conditions ───────────────────────────────────────────────────────────

    @Test
    void parsesStringShortcutsAndObjects() {
        assertEquals(ValidationCondition.Kind.ALWAYS, ReportValidationParser.parseCondition(j("\"DEFAULT\"")).kind);
        assertEquals(ValidationCondition.Kind.ALL_PASS, ReportValidationParser.parseCondition(j("\"all_pass\"")).kind);
        ValidationCondition c = ReportValidationParser.parseCondition(j("{\"any_fail\":[\"a\",\"b\"]}"));
        assertEquals(ValidationCondition.Kind.ANY_FAIL, c.kind);
        assertEquals(List.of("a", "b"), c.names);

        ValidationCondition tree = ReportValidationParser.parseCondition(j(
            "{\"and\":[{\"fail\":\"a\"},{\"or\":[{\"pass\":\"b\"},{\"not\":{\"fail\":\"c\"}}]}]}"));
        assertEquals(ValidationCondition.Kind.AND, tree.kind);
        assertEquals(java.util.Set.of("a", "b", "c"), tree.referencedNames());
        assertTrue(ReportValidationParser.parseCondition(j("{\"any_fail\":[]}")).names.isEmpty());
    }

    @Test
    void badConditionsFailTheLoad() {
        for (String b : new String[] {"\"MAYBE\"", "{\"fail\":\"a\",\"pass\":\"b\"}", "{\"nope\":\"a\"}",
                                      "{\"and\":[{\"fail\":\"a\"}]}", "{\"fail\":[\"a\"]}", "{}"}) {
            assertThrows(IllegalArgumentException.class, () -> ReportValidationParser.parseCondition(j(b)), b);
        }
    }

    // ── templates and rules ──────────────────────────────────────────────────

    @Test
    void parsesTemplatesWithAttachFlagDefaultingToTrue() {
        Map<String, ReportEmailConfig> t = ReportValidationParser.parseEmailTemplates(j("""
            {"ok":{"to_list":["a@x.com"],"subject_template":"OK {periodId}"},
             "bad":{"to_list":"b@x.com, c@x.com","cc_list":["d@x.com"],"attach_outputs":false}}"""));
        assertTrue(t.get("ok").attachOutputs);
        assertFalse(t.get("bad").attachOutputs);
        assertEquals(List.of("b@x.com", "c@x.com"), t.get("bad").toList);
        assertThrows(IllegalArgumentException.class,
            () -> ReportValidationParser.parseEmailTemplates(j("{\"x\":{\"subject_template\":\"s\"}}")));
    }

    @Test
    void rulesGetDefaultNames() {
        List<ReportEmailRule> rules = ReportValidationParser.parseEmailRules(j(
            "[{\"when\":\"ALL_PASS\",\"template\":\"ok\"},{\"name\":\"brk\",\"when\":{\"fail\":\"a\"},\"template\":\"bad\"}]"));
        assertEquals("rule1", rules.get(0).name);
        assertEquals("brk", rules.get(1).name);
        assertThrows(IllegalArgumentException.class,
            () -> ReportValidationParser.parseEmailRules(j("[{\"when\":\"ALL_PASS\"}]")));       // no template
    }

    // ── whole-config wiring ──────────────────────────────────────────────────

    private static ReportConfig config(String validations, String rules, String templates) {
        return new ReportConfig("r", "eod", 1, false, List.of(), List.of(), List.of(), List.of(), null,
            null, null, null, List.<DateParamConfig>of(),
            ReportValidationParser.parseValidations(j(validations)),
            ReportValidationParser.parseEmailRules(j(rules)),
            ReportValidationParser.parseEmailTemplates(j(templates)));
    }

    private static final String ONE_VALIDATION =
        "[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\",\"expected\":1}]";
    private static final String TEMPLATE = "{\"t\":{\"to_list\":[\"x@y.com\"]}}";

    @Test
    void consistentConfigLoads() {
        ReportConfig c = config(ONE_VALIDATION, "[{\"when\":{\"fail\":\"a\"},\"template\":\"t\"}]", TEMPLATE);
        assertTrue(c.hasValidations());
        assertEquals(1, c.emailRules.size());
    }

    @Test
    void ruleThatNamesAnUnknownValidationFailsTheLoad() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> config(ONE_VALIDATION, "[{\"when\":{\"fail\":\"ghost\"},\"template\":\"t\"}]", TEMPLATE));
        assertTrue(e.getMessage().contains("ghost"), e.getMessage());
    }

    @Test
    void ruleThatUsesAnUnknownTemplateFailsTheLoad() {
        assertThrows(IllegalArgumentException.class,
            () -> config(ONE_VALIDATION, "[{\"when\":\"ANY_FAIL\",\"template\":\"missing\"}]", TEMPLATE));
    }

    @Test
    void rulesWithoutValidationsOrDuplicateNamesFailTheLoad() {
        assertThrows(IllegalArgumentException.class,
            () -> config("[]", "[{\"when\":\"DEFAULT\",\"template\":\"t\"}]", TEMPLATE));
        assertThrows(IllegalArgumentException.class,
            () -> config("[{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\",\"expected\":1},"
                       + "{\"name\":\"a\",\"query\":\"q\",\"operator\":\"=\",\"expected\":2}]", "[]", "{}"));
    }

    @Test
    void parsesSeverityAndCustomMessages() {
        List<ReportValidation> vs = ReportValidationParser.parseValidations(j("""
            [{"name":"a","query":"SELECT 1","operator":"=","expected":0,
              "pass_message":"None found","fail_message":"Found {actual}","severity":"warn"},
             {"name":"b","query":"SELECT 1","operator":"=","expected":0}]"""));
        assertEquals("None found", vs.get(0).passMessage);
        assertEquals("Found {actual}", vs.get(0).failMessage);
        assertEquals(ReportValidation.Severity.WARN, vs.get(0).severity);
        assertTrue(vs.get(0).isWarnOnly());
        assertEquals(ReportValidation.Severity.FAIL, vs.get(1).severity);   // default
        assertEquals(null, vs.get(1).passMessage);
        assertThrows(IllegalArgumentException.class, () -> ReportValidationParser.parseValidations(j(
            "[{\"name\":\"a\",\"query\":\"SELECT 1\",\"operator\":\"=\",\"expected\":0,\"severity\":\"MAYBE\"}]")));
    }

    @Test
    void attachOutputsAcceptsBooleanOrANameList() {
        var templates = ReportValidationParser.parseEmailTemplates(j("""
            {"all":  {"to_list":["a@x.com"]},
             "none": {"to_list":["a@x.com"], "attach_outputs": false},
             "some": {"to_list":["a@x.com"], "attach_outputs": ["matched","unmatched_db"]},
             "empty":{"to_list":["a@x.com"], "attach_outputs": []}}"""));
        assertTrue(templates.get("all").attaches("anything"));
        assertTrue(!templates.get("none").attaches("anything"));
        assertTrue(templates.get("some").attaches("matched") && !templates.get("some").attaches("other"));
        assertEquals(java.util.List.of("matched", "unmatched_db"), templates.get("some").attachOutputNames);
        assertTrue(!templates.get("empty").attachOutputs);
        for (String bad : new String[] {"\"yes\"", "7", "{\"a\":1}", "[1]", "[\"\"]"}) {
            assertThrows(IllegalArgumentException.class, () -> ReportValidationParser.parseEmailTemplates(
                j("{\"t\":{\"to_list\":[\"a@x.com\"],\"attach_outputs\":" + bad + "}}")), bad);
        }
    }
}
