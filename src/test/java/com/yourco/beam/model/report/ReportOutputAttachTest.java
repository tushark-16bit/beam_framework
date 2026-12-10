package com.yourco.beam.model.report;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.yourco.beam.model.email.ReportEmailConfig;
import com.yourco.beam.model.schedule.RunScheduleConfig;
import com.yourco.beam.options.ReportOutputSinkType;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Output name / query rules and the per-template attach_outputs list. */
class ReportOutputAttachTest {

    private static ReportOutputConfig out(String name, String alias, String query) {
        return new ReportOutputConfig(name, query, 1, alias, ReportOutputSinkType.GCS, "CSV", "gs://b/", "", "",
            true, null, null, null, null, null, false);
    }

    private static ReportEmailConfig email(boolean all, List<String> names) {
        return new ReportEmailConfig(List.of("a@x.com"), null, "s", "b", null, false, all, names);
    }

    private static ReportConfig config(List<ReportOutputConfig> outputs, ReportEmailConfig defaultEmail,
                                       Map<String, ReportEmailConfig> templates) {
        return new ReportConfig("r", "eod", 1, false, List.of(), List.of(), List.of(), outputs, defaultEmail,
            null, null, RunScheduleConfig.none(), List.of(), List.of(), List.of(), templates);
    }

    // ── output: exactly one of input_alias / query; valid name ───────────────

    @Test
    void anOutputNeedsExactlyOneOfAliasAndQuery() {
        assertEquals("SELECT 1", out("a", null, "SELECT 1").query);
        assertEquals("alias", out("a", "alias", null).inputAlias);
        assertThrows(IllegalArgumentException.class, () -> out("a", "alias", "SELECT 1"));   // both
        assertThrows(IllegalArgumentException.class, () -> out("a", null, null));            // neither
        assertThrows(IllegalArgumentException.class, () -> out("a", " ", "  "));             // blank both
        assertThrows(IllegalArgumentException.class, () -> out("bad name", "alias", null));
        assertThrows(IllegalArgumentException.class, () -> out("1abc", "alias", null));
    }

    // ── template: true / false / names ──────────────────────────────────────

    @Test
    void attachesFollowsTrueFalseOrTheNameList() {
        assertTrue(email(true, null).attaches("x"));
        assertTrue(email(true, null).attaches(null));              // unnamed output, "all"
        assertFalse(email(false, null).attaches("x"));
        ReportEmailConfig some = email(true, List.of("matched"));
        assertTrue(some.attaches("matched"));
        assertFalse(some.attaches("other"));
        assertFalse(some.attaches(null));                          // an unnamed output is never in a name list
        assertFalse(email(true, List.of()).attaches("matched"));   // [] = none
        assertFalse(email(true, List.of()).attachOutputs);
        assertTrue(some.attachOutputs);
    }

    // ── report: unique names, templates name real outputs ───────────────────

    @Test
    void duplicateOutputNamesFailTheLoad() {
        assertThrows(IllegalArgumentException.class, () -> config(
            List.of(out("a", "x", null), out("a", null, "SELECT 1")), null, Map.of()));
    }

    @Test
    void aTemplateNamingAnUnknownOutputFailsTheLoad() {
        List<ReportOutputConfig> outs = List.of(out("matched", "x", null));
        config(outs, null, Map.of("ok", email(true, List.of("matched"))));   // fine
        assertThrows(IllegalArgumentException.class,
            () -> config(outs, null, Map.of("ok", email(true, List.of("nope")))));
        assertThrows(IllegalArgumentException.class,
            () -> config(outs, email(true, List.of("nope")), Map.of()));      // the default email block too
    }
}
